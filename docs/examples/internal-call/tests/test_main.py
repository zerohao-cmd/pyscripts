import asyncio

import pytest
from compute import square
from sc_hook import RemoteCallContextError

from main import sum_squares


def test_composition():
    assert square(3) == 9
    assert asyncio.run(sum_squares(3, 4)) == 25
    with pytest.raises(RemoteCallContextError):
        asyncio.run(square.remote_call(3))
