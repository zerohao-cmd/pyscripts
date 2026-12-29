"""Private wire bytes, separate from the public artifact distribution API."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import uuid
from datetime import UTC, datetime, timedelta

from botocore.exceptions import BotoCoreError, ClientError
from sqlalchemy import delete, select, update

from pyscripts.db import session_scope
from pyscripts.models import TaskObject, TaskPayload
from pyscripts.storage import S3ArtifactStore

logger = logging.getLogger(__name__)


class PayloadUnavailable(Exception):
    pass


async def discard(session, condition) -> None:
    # Keep the key set on the server even for service-wide removal. This
    # also avoids asyncpg's 32767 positional parameter limit.
    keys = select(TaskPayload.object_key).where(
        condition, TaskPayload.object_key.is_not(None)
    )
    await session.execute(
        update(TaskObject)
        .where(TaskObject.key.in_(keys))
        .values(collect_after=datetime.now(UTC))
        .execution_options(synchronize_session=False)
    )
    await session.execute(
        delete(TaskPayload)
        .where(condition)
        .execution_options(synchronize_session=False)
    )


class PayloadStore:
    def __init__(self, factory, store, settings):
        self.factory = factory
        self.store = store if isinstance(store, S3ArtifactStore) else None
        self.limit = settings.task_max_bytes

    @property
    def enabled(self):
        return self.store is not None

    async def prepare(self, task_id, kind, data):
        if len(data) > self.limit:
            raise ValueError("payload exceeds storage limit")
        digest = hashlib.sha256(data).hexdigest()
        if kind not in {"REST", "GRPC"}:
            raise ValueError("only encoded results can be stored")
        if not self.store:
            raise PayloadUnavailable
        store = self.store
        key = f"{store.prefix}/private-tasks/{task_id}/{uuid.uuid4().hex}/{digest}".lstrip(
            "/"
        )
        async with session_scope(self.factory) as session:
            session.add(
                TaskObject(
                    key=key, collect_after=datetime.now(UTC) + timedelta(hours=1)
                )
            )
        try:
            await asyncio.to_thread(
                store.client.put_object,
                Bucket=store.bucket,
                Key=key,
                Body=data,
                ContentType="application/octet-stream",
            )
        except (BotoCoreError, ClientError, OSError) as exc:
            raise PayloadUnavailable from exc
        return TaskPayload(
            task_id=task_id,
            kind=kind,
            object_key=key,
            digest=digest,
            size_bytes=len(data),
        )

    @staticmethod
    async def attach(session, payload):
        if payload.object_key:
            result = await session.execute(
                update(TaskObject)
                .where(
                    TaskObject.key == payload.object_key,
                    TaskObject.collect_after > datetime.now(UTC),
                )
                .values(collect_after=None)
            )
            if not result.rowcount:
                raise PayloadUnavailable
        session.add(payload)

    def _download(self, key, size):
        store = self.store
        if not store or not key.startswith(
            f"{store.prefix}/private-tasks/".lstrip("/")
        ):
            raise PayloadUnavailable
        response = store.client.get_object(Bucket=store.bucket, Key=key)
        body = response["Body"]
        try:
            # Older rows predate size_bytes. Their immutable S3 object
            # length is independent of today's admission limit.
            if size is None:
                size = response.get("ContentLength")
            if size is None:
                return body.read()
            data = body.read(size + 1)
            if len(data) != size:
                raise PayloadUnavailable
            return data
        finally:
            body.close()

    async def read(self, payload):
        data = payload.data
        if data is None:
            try:
                data = await asyncio.to_thread(
                    self._download, payload.object_key, payload.size_bytes
                )
            except (BotoCoreError, ClientError, OSError) as exc:
                raise PayloadUnavailable from exc
        if hashlib.sha256(data).hexdigest() != payload.digest:
            raise PayloadUnavailable
        return data

    async def collect(self):
        if not self.store:
            return
        prefix = f"{self.store.prefix}/private-tasks/".lstrip("/")
        async with session_scope(self.factory) as session:
            # Serialize with attach(), then make these keys permanently ineligible
            # for attachment before releasing the transaction to perform S3 I/O.
            now = datetime.now(UTC)
            keys = list(
                await session.scalars(
                    select(TaskObject.key)
                    .where(
                        TaskObject.collect_after <= now,
                        TaskObject.retry_at.is_(None) | (TaskObject.retry_at <= now),
                        TaskObject.key.startswith(prefix, autoescape=True),
                    )
                    .order_by(TaskObject.collect_after)
                    .limit(500)
                    .with_for_update(skip_locked=True)
                )
            )
            if not keys:
                return False
            await session.execute(
                update(TaskObject)
                .where(TaskObject.key.in_(keys))
                .values(collect_after=datetime(1970, 1, 1, tzinfo=UTC))
            )
        try:
            removed = await asyncio.to_thread(self._delete_batch, keys)
        except (BotoCoreError, ClientError, OSError):
            removed = []
        failed = set(keys).difference(removed)
        async with session_scope(self.factory) as session:
            if removed:
                await session.execute(
                    delete(TaskObject).where(TaskObject.key.in_(removed))
                )
            if failed:
                # Do not let a permanently inaccessible key starve later batches.
                await session.execute(
                    update(TaskObject)
                    .where(TaskObject.key.in_(failed))
                    .values(retry_at=datetime.now(UTC) + timedelta(minutes=5))
                )
        if failed:
            logger.warning("Task object cleanup deferred for %d objects", len(failed))
            raise PayloadUnavailable
        return len(keys) == 500

    def _delete_batch(self, keys):
        client = self.store.client
        if hasattr(client, "delete_objects"):
            response = client.delete_objects(
                Bucket=self.store.bucket,
                Delete={"Objects": [{"Key": key} for key in keys], "Quiet": True},
            )
            failed = {item["Key"] for item in response.get("Errors", [])}
            return [key for key in keys if key not in failed]
        # Minimal S3-compatible clients without a multi-delete API.
        removed = []
        for key in keys:
            try:
                client.delete_object(Bucket=self.store.bucket, Key=key)
                removed.append(key)
            except (BotoCoreError, ClientError, OSError):
                continue
        return removed
