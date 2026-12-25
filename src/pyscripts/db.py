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
    inflight_index,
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


@asynccontextmanager
async def session_scope(
    factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[AsyncSession]:
    async with factory() as session, session.begin():
        yield session
