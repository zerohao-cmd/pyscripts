# pyscripts-hook

中文教程见 [Hook SDK 开发教程与完整项目](../docs/README.md)。部署后可从网关的
`/api-docs/hook` 阅读，并在 `/api-docs/hook/examples` 下载带本地测试的项目。

`pyscripts-hook` marks Python functions as pyscripts endpoints. An `async def`
function is classified as an IO endpoint; a normal `def` function is classified
as a Compute endpoint.

```python
from sc_hook import Int32, IOType, hook


@hook(io_types=[IOType.Inner])
def add(a: Int32, b: Int32) -> Int32:
    return a + b


@hook(io_types=[IOType.Rest])
async def calculate(a: Int32, b: Int32) -> Int32:
    return await add.remote_call(a, b)
```

## Request timeout

With `pyscripts-hook>=0.2.2`, set `time_out` to a finite positive number of
seconds on an IO or Compute endpoint. Fractional seconds are supported.

```python
from sc_hook import Int64, IOType, hook


@hook(io_types=[IOType.Rest, IOType.Grpc], time_out=30)
async def echo(value: Int64) -> Int64:
    return value
```

Omit `time_out` or use `None` to inherit `PYSCRIPTS_INVOCATION_TIMEOUT_SECONDS`
from CodeConfig (default 300 seconds). An explicit value can be shorter or
longer than the global setting. Publish and activate the revision to apply it.
The platform enforces the deadline during dispatch and execution. Scheduled
`remote_call` children are also limited by the remaining parent budget.
Direct Python calls keep their usual local behavior.

## Service configuration

Declare `str` or `int` fields on plain module-level classes decorated with
`@config`. Create instances at import time and read fields only
while a Hook runs. Read-only instances follow the invocation across nested calls.

```python
from sc_hook import Int32, IOType, String, config, hook


@config
class Settings:
    prefix: str = "TEST-"
    width: int = 4


settings = Settings()


@hook(io_types=[IOType.Rest, IOType.Grpc])
def label(number: Int32) -> String:
    return settings.prefix + str(number).zfill(settings.width)
```

In a separate local test, explicitly enable defaults or supply overrides.

```python
from sc_hook.testing import use_test_config
from service import Settings, label

with use_test_config(Settings):
    assert label(42) == "TEST-0042"

with use_test_config(Settings, prefix="", width=3):
    assert label(42) == "042"
```

Without a bound invocation or test scope, a field read raises `ConfigContextError`.
Test scopes are disabled during platform discovery, module loading and execution.
Production values are required in the service console. Keep secrets out of both
the defaults and the console. If configuration lives in a separate module,
import it at module scope or include it in `[tool.pyscript].modules`.

### Multiple configuration classes

With `pyscripts-hook>=0.2.3,<0.3`, declare multiple classes in one service.
The console groups fields by module and class. A single save or rollback covers
all groups. Every invocation reads one immutable version across all classes.

```python
from sc_hook import Bool, Int32, IOType, config, hook


@config
class DatabaseConfig:
    host: str = "localhost"
    port: int = 5432


@config
class CacheConfig:
    host: str = "localhost"
    port: int = 6379


db = DatabaseConfig()
cache = CacheConfig()


@hook(io_types=[IOType.Rest])
def uses_port(port: Int32) -> Bool:
    return port in (db.port, cache.port)
```

Combine test scopes to supply independent local values.

```python
from sc_hook.testing import use_test_config

with use_test_config(DatabaseConfig, host="db"), use_test_config(CacheConfig, host="cache"):
    assert db.host == "db" and cache.host == "cache"
    assert uses_port(5432) and uses_port(6379)
```

All classes together may declare up to 100 fields and store 64 KiB of JSON.
When adding a second class, keep the first class's module, class name and field
types to reuse its current production values. Fill in the new fields before
activating the revision. Existing single-class services keep their flat keys.
Removing a whole class or changing its module or class name pauses activation
for confirmation. If a class disappears unexpectedly, check top-level imports
and `[tool.pyscript].modules`. Configuration-only rollback requires matching
module names, classes, fields and types.

## `remote_call`

`RemoteFunc.remote_call()` is asynchronous and may only be used while a
decorated IO endpoint is executing.

When no runtime backend is installed, it provides a local-development fallback:

- Compute functions run synchronously in the current thread, and the caller
  waits for their result.
- IO functions are awaited.

The pyscripts Ray runtime installs a backend for the duration of an IO
invocation. The backend is responsible for revision pinning, scheduling a
Compute task or nested IO call, and returning an awaitable result:

```python
from sc_hook import use_remote_call_backend

with use_remote_call_backend(ray_backend):
    result = await calculate(1, 2)
```

The Hook package does not import Ray directly.

### Cross-service calls

Starting with `pyscripts-hook 0.2.1`, export a function with
`@hook(io_types=[IOType.Service])` and grant access in the target service's
**跨服务调用** panel. Only an IO Hook can call the target. The target can be IO
or Compute.

```python
from sc_hook import IOType, Int64, hook, service

math = service("math-core")

@hook(io_types=[IOType.Rest])
async def total(a: Int64, b: Int64) -> Int64:
    return await math.add.remote_call(a, b=b)
```

The proxy is lazy. Use `math["add-one"]` for IDs containing hyphens.
A service call requires a runtime backend, including in local tests. A test
adapter can implement the existing `remote_call` method plus an async
`call_service(name, endpoint, args, kwargs)` method. Catch `ServiceCallError`
at the call site and inspect its `code`. Each downstream service uses its own
pinned release and configuration. Administrators can inspect child call
metadata on the root invocation. Child output and exception details stay
private to the downstream service. See the [example](../USER_GUIDE.md#跨服务调用).

## Date, time, and Arrow Table values

`Date` is backed by `datetime.date`; `Datetime` and `DatetimeTz` are backed by
`datetime.datetime`. `ArrowTable` marks a value whose runtime representation is
a `pyarrow.Table`:

```python
from sc_hook import ArrowTable, Date, Datetime, IOType, hook


@hook(io_types=[IOType.Inner])
def normalize(table: ArrowTable, day: Date, created_at: Datetime) -> ArrowTable:
    return table
```

The Hook package deliberately does not require PyArrow. On import it uses
`pyarrow.Table` when PyArrow is available and falls back to `object` otherwise,
so endpoint modules remain importable in a lightweight environment. A runtime
profile that executes an `ArrowTable` endpoint must provide `pyarrow`; Ray
internal calls carry the Table value directly, while generated gRPC contracts
carry it as an Arrow IPC stream in a `bytes` field.
