from __future__ import annotations

import io
import re
import sys
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, TextIO

LogStream = Literal["STDOUT", "STDERR"]


@dataclass(frozen=True, slots=True)
class CapturedLogChunk:
    sequence: int
    stream: LogStream
    content: str
    emitted_at: datetime = field(default_factory=lambda: datetime.now(UTC))


@dataclass(frozen=True, slots=True)
class ExecutionOutcome:
    succeeded: bool
    value: Any = None
    logs: tuple[CapturedLogChunk, ...] = ()
    log_bytes: int = 0
    logs_truncated: bool = False
    error_type: str | None = None
    error_message: str | None = None
    traceback: str | None = None
    service_calls: list[dict[str, Any]] | None = field(default=None, repr=False)

    @classmethod
    def success(cls, value: Any, capture: CaptureBuffer) -> ExecutionOutcome:
        logs, log_bytes, truncated = capture.snapshot()
        return cls(
            succeeded=True,
            value=value,
            logs=logs,
            log_bytes=log_bytes,
            logs_truncated=truncated,
        )

    @classmethod
    def failure(
        cls,
        error: BaseException,
        capture: CaptureBuffer,
    ) -> ExecutionOutcome:
        logs, log_bytes, truncated = capture.snapshot()
        return cls(
            succeeded=False,
            logs=logs,
            log_bytes=log_bytes,
            logs_truncated=truncated,
            error_type=type(error).__name__,
            error_message=str(error)[:16384],
            traceback=_error_detail(error),
        )

    def with_value(self, value: Any) -> ExecutionOutcome:
        return replace(self, value=value)


@dataclass(slots=True)
class CaptureBuffer:
    max_bytes: int
    chunk_bytes: int
    capture_stderr: bool = True
    _chunks: list[tuple[LogStream, str, datetime]] = field(default_factory=list)
    _pending_stream: LogStream | None = None
    _pending_content: str = ""
    _pending_at: datetime | None = None
    _bytes: int = 0
    _truncated: bool = False
    _closed: bool = False
    _lock: threading.RLock = field(default_factory=threading.RLock)

    def write(self, stream: LogStream, value: str) -> int:
        return self.write_at(stream, value, datetime.now(UTC))

    def write_at(
        self,
        stream: LogStream,
        value: str,
        emitted_at: datetime,
    ) -> int:
        if not value:
            return 0
        original_length = len(value)
        if not self.max_bytes:
            return original_length
        if stream == "STDERR" and not self.capture_stderr:
            return original_length
        with self._lock:
            if self._closed:
                return original_length
            remaining = self.max_bytes - self._bytes
            if remaining <= 0 or self._truncated or len(self._chunks) >= 1024:
                self._truncated = True
                return len(value)
            # Never duplicate an unbounded print in memory to measure its size.
            encoded = value[:remaining].encode("utf-8", errors="replace")
            if len(encoded) > remaining or original_length > remaining:
                self._truncated = True
            value = encoded[:remaining].decode("utf-8", errors="ignore")
            self._append(stream, value, emitted_at)
            self._bytes += len(value.encode("utf-8"))
            return original_length

    def _append(self, stream: LogStream, value: str, emitted_at: datetime) -> None:
        if self._pending_stream is not None and self._pending_stream != stream:
            self._flush_pending()
        if self._pending_stream is None:
            self._pending_stream = stream
        self._pending_content += value
        self._pending_at = emitted_at

        while len(self._pending_content.encode("utf-8")) >= self.chunk_bytes:
            part, remainder = _split_utf8(self._pending_content, self.chunk_bytes)
            self._pending_content = part
            self._flush_pending()
            self._pending_stream = stream
            self._pending_content = remainder
            self._pending_at = emitted_at if remainder else None
        if self._pending_content.endswith("\n") and len(self._chunks) < 128:
            self._flush_pending()

    def _flush_pending(self) -> None:
        if not self._pending_content or self._pending_stream is None:
            self._pending_stream = None
            self._pending_content = ""
            self._pending_at = None
            return
        self._chunks.append(
            (
                self._pending_stream,
                self._pending_content,
                self._pending_at or datetime.now(UTC),
            )
        )
        self._pending_stream = None
        self._pending_content = ""
        self._pending_at = None

    def mark_truncated(self) -> None:
        with self._lock:
            self._truncated = True

    def close(self) -> None:
        with self._lock:
            self._flush_pending()
            self._closed = True

    def snapshot(self) -> tuple[tuple[CapturedLogChunk, ...], int, bool]:
        with self._lock:
            self._flush_pending()
            chunks = tuple(
                CapturedLogChunk(index, stream, content, emitted_at)
                for index, (stream, content, emitted_at) in enumerate(self._chunks)
            )
            return chunks, self._bytes, self._truncated


def _split_utf8(value: str, max_bytes: int) -> tuple[str, str]:
    if max_bytes <= 0:
        return "", value
    encoded = value.encode("utf-8")
    if len(encoded) <= max_bytes:
        return value, ""
    part = encoded[:max_bytes].decode("utf-8", errors="ignore")
    if not part:
        first = value[0]
        return first, value[1:]
    return part, value[len(part) :]


_active_capture: ContextVar[CaptureBuffer | None] = ContextVar(
    "pyscripts_active_output_capture",
    default=None,
)
_install_lock = threading.Lock()


class ContextAwareStream(io.TextIOBase):
    def __init__(self, original: TextIO, stream: LogStream):
        self.original = original
        self.stream = stream

    def write(self, value: str) -> int:
        capture = _active_capture.get()
        if capture is not None and not (
            self.stream == "STDERR" and not capture.capture_stderr
        ):
            return capture.write(self.stream, value)
        return self.original.write(value)

    def flush(self) -> None:
        capture = _active_capture.get()
        if capture is None or (self.stream == "STDERR" and not capture.capture_stderr):
            self.original.flush()

    @property
    def encoding(self) -> str | None:
        return self.original.encoding

    @property
    def errors(self) -> str | None:
        return self.original.errors

    def isatty(self) -> bool:
        return self.original.isatty()

    def fileno(self) -> int:
        return self.original.fileno()

    def __getattr__(self, name: str) -> Any:
        return getattr(self.original, name)


def install_output_router() -> None:
    with _install_lock:
        if not isinstance(sys.stdout, ContextAwareStream):
            sys.stdout = ContextAwareStream(sys.stdout, "STDOUT")
        if not isinstance(sys.stderr, ContextAwareStream):
            sys.stderr = ContextAwareStream(sys.stderr, "STDERR")


@contextmanager
def capture_output(
    *,
    max_bytes: int,
    chunk_bytes: int,
    capture_stderr: bool,
) -> Iterator[CaptureBuffer]:
    install_output_router()
    capture = CaptureBuffer(max_bytes, chunk_bytes, capture_stderr)
    token = _active_capture.set(capture)
    try:
        yield capture
    finally:
        capture.close()
        _active_capture.reset(token)


def replay_captured_output(
    chunks: tuple[CapturedLogChunk, ...], *, truncated: bool = False
) -> None:
    """Merge child-task output into the active parent invocation capture."""

    capture = _active_capture.get()
    if capture is None:
        return
    for chunk in chunks:
        capture.write_at(chunk.stream, chunk.content, chunk.emitted_at)
    if truncated:
        capture.mark_truncated()


# Diagnostics contain frame names, line numbers and exception text only.
# Never include absolute worker paths, locals or source lines.
def _error_detail(error):
    tb = error.__traceback__
    frames = []
    while tb and len(frames) < 32:
        code = tb.tb_frame.f_code
        frames.append(f"{Path(code.co_filename).name}:{tb.tb_lineno} in {code.co_name}")
        tb = tb.tb_next
    return "\n".join([*frames, f"{type(error).__name__}: {str(error)[:16384]}"])


_CREDENTIAL = re.compile(
    r"(?i)\b(?:bearer\s+|(?:password|token|secret|api[_-]?key|authorization)\b['\"]?\s*[:=]\s*['\"]?(?:bearer\s+)?)[^\s,;\"']+"
    r"|\b(?:pst|cfg|ai)_[\w-]{6,}|://[^/\s:@]+:[^@\s/]+@"
)


def redact(text: str, snapshot=None) -> str:
    if not text:
        return text
    if snapshot:
        values = {
            str(value)
            for name, value in snapshot.entries
            if (isinstance(value, str) and len(value) >= 4)
            or re.search(r"(?i)token|password|secret|key", name)
        }
        for value in sorted(values, key=len, reverse=True):
            if value:
                text = text.replace(value, "*" * len(value))
    return _CREDENTIAL.sub(lambda m: "*" * len(m[0]), text)


def sanitize(outcome: ExecutionOutcome, snapshot=None) -> ExecutionOutcome:
    # Mask across chunk boundaries without changing sequence or stream.
    logs = outcome.logs
    if logs:
        content = "".join(c.content for c in logs)
        cleaned = redact(content, snapshot)
        if cleaned != content:
            offset = 0
            chunks = []
            for chunk in logs:
                end = offset + len(chunk.content)
                chunks.append(replace(chunk, content=cleaned[offset:end]))
                offset = end
            logs = tuple(chunks)
    detail = redact(outcome.traceback or "", snapshot)
    return replace(
        outcome,
        logs=logs,
        log_bytes=sum(len(c.content.encode("utf-8", "replace")) for c in logs),
        error_message=error_summary(redact(outcome.error_message or "", snapshot)),
        traceback=detail.encode("utf-8", "replace")[:16384].decode("utf-8", "ignore")
        or None,
    )


def error_summary(message: str | None) -> str | None:
    if not message:
        return None
    lines = redact(message.replace("\x00", "")).splitlines()
    return lines[0][:512].encode("utf-8", "replace").decode() if lines else None


def trace_metadata(calls: list[dict] | None) -> list[dict] | None:
    if not calls:
        return None
    return [
        {
            k: v
            for k, v in call.items()
            if k not in ("logs", "logs_truncated", "log_bytes")
        }
        for call in calls
    ]
