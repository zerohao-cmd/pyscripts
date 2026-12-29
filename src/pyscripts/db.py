from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from sqlalchemy import inspect, select
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from pyscripts.config import Settings
from pyscripts.models import (
    AdminSession,
    Base,
    Revision,
    RevisionRuntimeProfile,
    Service,
    ServiceRelease,
    TaskRequest,
    inflight_index,
    recent_history_index,
    sync_history_index,
)


def create_engine(settings: Settings) -> AsyncEngine:
    return create_async_engine(
        settings.sqlalchemy_url,
        echo=settings.database_echo,
        hide_parameters=True,
        pool_pre_ping=True,
    )


def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)


async def create_schema(engine: AsyncEngine) -> None:
    async with engine.begin() as connection:
        await connection.run_sync(_create_and_upgrade_schema)


def _create_and_upgrade_schema(connection: Connection) -> None:
    Base.metadata.create_all(connection)
    # The unique constraint already provides the same ordered index.
    connection.exec_driver_sql("DROP INDEX IF EXISTS ix_invocation_logs_invocation_sequence")
    # create_all skips indexes on tables that already exist.
    inflight_index.create(connection, checkfirst=True)
    session_columns = {
        column["name"] for column in inspect(connection).get_columns("admin_sessions")
    }
    # Pre-upgrade cookies cannot be revalidated. Do not touch admin_users or
    # business API tokens. Reuse SQLAlchemy's timestamp and binary dialect types.
    for name in ("recheck_at", "oidc_credentials"):
        if name not in session_columns:
            column = AdminSession.__table__.c[name]
            sql_type = column.type.compile(dialect=connection.dialect)
            connection.exec_driver_sql(
                f"ALTER TABLE admin_sessions ADD COLUMN {name} {sql_type}"
            )
            connection.exec_driver_sql(f"DELETE FROM admin_sessions WHERE {name} IS NULL")

    service_columns = {
        column["name"] for column in inspect(connection).get_columns("services")
    }
    if "runtime_profile" not in service_columns:
        connection.exec_driver_sql(
            "ALTER TABLE services ADD COLUMN runtime_profile VARCHAR(256)"
        )
    if "git_branch" not in service_columns:
        connection.exec_driver_sql(
            "ALTER TABLE services ADD COLUMN git_branch VARCHAR(255)"
        )
    if "runtime_tracking_mode" not in service_columns:
        connection.exec_driver_sql(
            "ALTER TABLE services ADD COLUMN runtime_tracking_mode VARCHAR(32)"
        )
    if "webhook_token_hash" not in service_columns:
        connection.exec_driver_sql(
            "ALTER TABLE services ADD COLUMN webhook_token_hash VARCHAR(64)"
        )
    if "webhook_configured_at" not in service_columns:
        timestamp_type = (
            "TIMESTAMP WITH TIME ZONE"
            if connection.dialect.name == "postgresql"
            else "DATETIME"
        )
        connection.exec_driver_sql(
            "ALTER TABLE services ADD COLUMN webhook_configured_at "
            f"{timestamp_type}"
        )
    profile_columns = {
        column["name"]
        for column in inspect(connection).get_columns("runtime_profile_versions")
    }
    if "pip_source" not in profile_columns:
        connection.exec_driver_sql(
            "ALTER TABLE runtime_profile_versions "
            "ADD COLUMN pip_source VARCHAR(24) NOT NULL DEFAULT 'default'"
        )
    if "pip_index_url" not in profile_columns:
        connection.exec_driver_sql(
            "ALTER TABLE runtime_profile_versions ADD COLUMN pip_index_url TEXT"
        )
    contract_columns = {
        column["name"] for column in inspect(connection).get_columns("api_contracts")
    }
    if "proto_bundle_digest" not in contract_columns:
        connection.exec_driver_sql(
            "ALTER TABLE api_contracts "
            "ADD COLUMN proto_bundle_digest VARCHAR(128)"
        )
    execution_columns = {
        column["name"]
        for column in inspect(connection).get_columns("invocation_executions")
    }
    uuid_type = "UUID" if connection.dialect.name == "postgresql" else "CHAR(32)"
    for table, columns, field in (
        ("services", service_columns, "active_config_version_id"),
        ("invocation_executions", execution_columns, "config_version_id"),
    ):
        if field not in columns:
            connection.exec_driver_sql(
                f"ALTER TABLE {table} ADD COLUMN {field} {uuid_type} "
                "REFERENCES service_config_versions(id) ON DELETE RESTRICT"
            )
        connection.exec_driver_sql(
            f"CREATE INDEX IF NOT EXISTS ix_{table}_{field} ON {table} ({field})"
        )

    # Preserve the currently selected release on upgrade, including stopped services.
    existing = select(ServiceRelease.id).where(ServiceRelease.service_id == Service.id)
    bindings = connection.execute(
        select(
            Service.id,
            Revision.id,
            Revision.runtime_profile,
            RevisionRuntimeProfile.runtime_profile_version_id,
            Service.active_config_version_id,
        )
        .join_from(Service, Revision, Service.active_revision_id == Revision.id)
        .outerjoin(
            RevisionRuntimeProfile, Revision.id == RevisionRuntimeProfile.revision_id
        )
        .where(~existing.exists())
    ).all()
    for service, revision, profile, runtime_id, config_id in bindings:
        connection.execute(
            ServiceRelease.__table__.insert().values(
                service_id=service,
                revision_id=revision,
                version=1,
                runtime_profile=profile,
                runtime_profile_version_id=runtime_id,
                config_version_id=config_id,
                created_by="system",
                source="MIGRATION",
            )
        )

    if "service_calls" not in execution_columns:
        column_type = "JSONB" if connection.dialect.name == "postgresql" else "JSON"
        connection.exec_driver_sql(
            f"ALTER TABLE invocation_executions ADD COLUMN service_calls {column_type}"
        )
    if "log_bytes" not in execution_columns:
        connection.exec_driver_sql(
            "ALTER TABLE invocation_executions "
            "ADD COLUMN log_bytes INTEGER NOT NULL DEFAULT 0"
        )
    if "logs_truncated" not in execution_columns:
        connection.exec_driver_sql(
            "ALTER TABLE invocation_executions "
            "ADD COLUMN logs_truncated BOOLEAN NOT NULL DEFAULT FALSE"
        )
    invocation_columns = {
        column["name"] for column in inspect(connection).get_columns("invocations")
    }
    if "async_task" not in invocation_columns:
        connection.exec_driver_sql(
            "ALTER TABLE invocations ADD COLUMN async_task BOOLEAN NOT NULL DEFAULT FALSE"
        )
    sync_history_index.create(connection, checkfirst=True)
    recent_history_index.create(connection, checkfirst=True)
    _upgrade_tasks(connection)
    if "transport" not in invocation_columns:
        connection.exec_driver_sql(
            "ALTER TABLE invocations ADD COLUMN transport VARCHAR(16)"
        )
    log_columns = {
        column["name"]
        for column in inspect(connection).get_columns("invocation_logs")
    }
    if "emitted_at" not in log_columns:
        timestamp_type = (
            "TIMESTAMP WITH TIME ZONE"
            if connection.dialect.name == "postgresql"
            else "DATETIME"
        )
        connection.exec_driver_sql(
            "ALTER TABLE invocation_logs "
            f"ADD COLUMN emitted_at {timestamp_type} "
            "NOT NULL DEFAULT CURRENT_TIMESTAMP"
        )


TASK_SCHEMA_VERSION = 2


def _upgrade_tasks(connection: Connection) -> None:
    pg = connection.dialect.name == "postgresql"
    run = connection.exec_driver_sql
    timestamp = "TIMESTAMP WITH TIME ZONE" if pg else "DATETIME"
    for table, name, kind in (
        ("task_requests", "reconciled_at", timestamp),
        ("task_requests", "check_after", timestamp),
        ("task_requests", "dispatch_id", "UUID" if pg else "CHAR(32)"),
        ("task_payloads", "size_bytes", "INTEGER"),
        ("task_objects", "retry_at", timestamp),
    ):
        if name not in {c["name"] for c in inspect(connection).get_columns(table)}:
            run(f"ALTER TABLE {table} ADD COLUMN {name} {kind}")
    version = run("SELECT version FROM task_schema WHERE id=1").scalar()
    if version not in (None, TASK_SCHEMA_VERSION):
        raise RuntimeError("Unsupported task database schema")
    if version is None:
        columns = {c["name"] for c in inspect(connection).get_columns("task_requests")}
        if "queue_until" in columns:
            # Offline upgrade of the experimental queue. Preserve its scheduling
            # data and all payloads. Never hand a historic input to a new worker.
            if inspect(connection).has_table("task_queue"):
                if run("SELECT schema_version FROM task_queue WHERE id=1").scalar() not in (None, 1):
                    raise RuntimeError("Unsupported legacy task database schema")
                run("UPDATE task_queue SET schema_version=2 WHERE id=1")
            run("""CREATE TABLE legacy_task_schedule AS
                   SELECT task_id,queue_until,next_run_at,lease_until,lease_epoch,lease_owner
                   FROM task_requests""")
            run("""UPDATE task_requests SET check_after=CURRENT_TIMESTAMP
                   WHERE task_id IN (SELECT id FROM invocations
                                      WHERE async_task AND finished_at IS NULL)""")
            for name in ("next_run_at", "lease_until"):
                run(f"DROP INDEX IF EXISTS ix_task_requests_{name}")
            for name in ("queue_until", "next_run_at", "lease_until", "lease_epoch", "lease_owner"):
                run(f"ALTER TABLE task_requests DROP COLUMN {name}")
        run(f"INSERT INTO task_schema (id,version) VALUES (1,{TASK_SCHEMA_VERSION}) ON CONFLICT (id) DO NOTHING")
    for index in TaskRequest.__table__.indexes:
        index.create(connection, checkfirst=True)
    # A legacy gateway prunes *all* terminal invocations by row count. Protect
    # the row (and its cascading execution/logs) until a new gateway explicitly
    # tombstones the registration or removes it at the end of retention.
    if pg:
        run("""CREATE OR REPLACE FUNCTION pyscripts_guard_task_history()
               RETURNS trigger LANGUAGE plpgsql AS $$
               BEGIN
                 IF EXISTS (SELECT 1 FROM task_requests
                            WHERE task_id = OLD.id AND NOT deleted) THEN
                   RETURN NULL;
                 END IF;
                 RETURN OLD;
               END; $$""")
        run("DROP TRIGGER IF EXISTS protect_task_history ON invocations")
        run("""CREATE TRIGGER protect_task_history BEFORE DELETE ON invocations
               FOR EACH ROW WHEN (OLD.async_task)
               EXECUTE FUNCTION pyscripts_guard_task_history()""")
    else:
        run("""CREATE TRIGGER IF NOT EXISTS protect_task_history
               BEFORE DELETE ON invocations FOR EACH ROW
               WHEN OLD.async_task AND EXISTS (SELECT 1 FROM task_requests
                                               WHERE task_id = OLD.id AND NOT deleted)
               BEGIN SELECT RAISE(IGNORE); END""")


@asynccontextmanager
async def session_scope(
    factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[AsyncSession]:
    async with factory() as session, session.begin():
        yield session
