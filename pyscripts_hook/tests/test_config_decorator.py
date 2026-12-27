from __future__ import annotations

import asyncio

import pytest
from sc_hook import ConfigContextError, config
from sc_hook._config import ConfigSnapshot, check_values, execution_config
from sc_hook.testing import use_test_config


@config
class Settings:
    prefix: str = "local"
    count: int = 0


def test_defaults_are_explicit_and_readonly():
    instance = Settings()
    with pytest.raises(ConfigContextError):
        _ = instance.prefix
    with pytest.raises(ConfigContextError):
        _ = Settings.prefix
    with use_test_config(Settings):
        assert instance.prefix == "local" and instance.count == 0
        with use_test_config(Settings, prefix="", count=-1):
            assert instance.prefix == "" and instance.count == -1
        assert instance.prefix == "local"
        with pytest.raises(AttributeError):
            instance.count = 2
        with pytest.raises(AttributeError):
            del instance.count
    with pytest.raises(ConfigContextError):
        _ = instance.count
    with (
        execution_config(None, ""),
        pytest.raises(ConfigContextError),
        use_test_config(Settings),
    ):
        pass


@pytest.mark.parametrize("invalid", [True, "1", None, 1.0, 2**53, -(2**53)])
def test_invalid_integer(invalid):
    with pytest.raises(ValueError), use_test_config(Settings, count=invalid):
        pass


def test_boundaries_and_declarations():
    check_values({"n": "int"}, {"n": -(2**53 - 1)})
    check_values({"s": "str"}, {"s": "中" * 4096})
    with pytest.raises(ValueError):
        check_values({"s": "str"}, {"s": "x" * 4097})
    with pytest.raises(ValueError):
        check_values(
            {str(i): "str" for i in range(10)}, {str(i): "中" * 4096 for i in range(10)}
        )
    with pytest.raises(TypeError):

        @config
        class Wrong:
            invalid: bool

    with pytest.raises(ValueError):

        @config
        class BadDefault:
            n: int = False

    with pytest.raises(ValueError):
        config(
            type("Many", (), {"__annotations__": {f"k{i}": str for i in range(101)}})
        )

    @config
    class NoDefault:
        x: int

    with pytest.raises(ValueError), use_test_config(NoDefault):
        pass


@pytest.mark.asyncio
async def test_concurrent_and_detached_contexts():
    instance = Settings()

    async def read():
        await asyncio.sleep(0)
        return instance.count

    async def run(n):
        with use_test_config(Settings, count=n):
            return await read()

    assert await asyncio.gather(run(1), run(2)) == [1, 2]
    with use_test_config(Settings):
        detached = asyncio.create_task(read())
    with pytest.raises(ConfigContextError):
        await detached
    assert "private-value" not in repr(
        ConfigSnapshot("id", "module:Settings", (("key", "private-value"),))
    )


def test_distinct_classes_can_share_a_field_and_test_scope():
    @config
    class Cache:
        count: int = 2

    settings, cache = Settings(), Cache()
    with use_test_config(Settings, count=1):
        with use_test_config(Cache):
            assert (settings.count, cache.count) == (1, 2)
            with use_test_config(Settings, count=3):
                assert (settings.count, cache.count) == (3, 2)
        assert settings.count == 1
        with pytest.raises(ConfigContextError):
            _ = cache.count


@pytest.mark.asyncio
async def test_multi_snapshot_isolation():
    from sc_hook._config import CONFIG_PROTOCOL

    left = config(type("Settings", (), {"__module__": "rev.db", "__annotations__": {"n": int}}))()
    right = config(type("Settings", (), {"__module__": "rev.cache", "__annotations__": {"n": int}}))()

    async def read():
        await asyncio.sleep(0)
        return left.n, right.n

    async def run(n):
        snapshot = ConfigSnapshot(
            str(n), None, (("db:Settings.n", n), ("cache:Settings.n", -n)), CONFIG_PROTOCOL
        )
        with execution_config(snapshot, "rev"):
            with pytest.raises(ConfigContextError), use_test_config(Settings):
                pass
            return await read()

    assert await asyncio.gather(run(4), run(8)) == [(4, -4), (8, -8)]
    with pytest.raises(ConfigContextError):
        await read()
