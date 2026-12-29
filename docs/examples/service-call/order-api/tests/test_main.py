import asyncio

import pytest
from sc_hook import ServiceCallError, use_remote_call_backend

from main import total


class LocalRouter:
    def __init__(self, allowed):
        self.allowed = allowed

    async def remote_call(self, endpoint, args, kwargs):
        raise AssertionError("unexpected same-service call")

    async def call_service(self, name, endpoint, args, kwargs):
        assert (name, endpoint, args) == ("math-core", "add", ())
        if not self.allowed:
            raise ServiceCallError("PERMISSION_DENIED", "access denied")
        return kwargs["a"] + kwargs["b"]


def test_total():
    with use_remote_call_backend(LocalRouter(True)):
        assert asyncio.run(total(1, 2)) == 3
    with use_remote_call_backend(LocalRouter(False)):
        with pytest.raises(ServiceCallError) as error:
            asyncio.run(total(1, 2))
        assert error.value.code == "PERMISSION_DENIED"
