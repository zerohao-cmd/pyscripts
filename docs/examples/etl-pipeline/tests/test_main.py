import asyncio

from sc_hook.testing import use_test_config

from main import Rules, run


def test_clean():
    rows = [
        {"sku": "tea", "units": 3},
        {"sku": " ", "units": 2},
        {"sku": "cup", "units": 1},
    ]
    with use_test_config(Rules, minimum=2):
        assert asyncio.run(run(rows)) == {"accepted": 1, "rejected": 2, "units": 3}
        assert asyncio.run(run([])) == {"accepted": 0, "rejected": 0, "units": 0}
