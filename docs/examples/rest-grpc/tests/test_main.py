import asyncio

from main import summarize_items


def test_summary():
    items = [{"sku": "tea", "quantity": 2}, {"sku": "cup", "quantity": 1}]
    assert asyncio.run(summarize_items(items)) == {"skus": ["tea", "cup"], "units": 3}
    assert asyncio.run(summarize_items([])) == {"skus": [], "units": 0}
