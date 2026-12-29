"""Compatibility entry point for draining task-enabled deployments."""

from pyscripts.api import create_app
from pyscripts.config import get_settings

# Preserve all legacy RPCs, status, results and idempotent retries of known IDs.
app = create_app(
    get_settings().model_copy(
        update={"task_submission_enabled": False, "sync_rest_task_id": False}
    )
)
