from typing import TypedDict

from sc_hook import Int64, IOType, String, hook


class Item(TypedDict):
    sku: String
    quantity: Int64


class Summary(TypedDict):
    skus: list[String]
    units: Int64


@hook(io_types=[IOType.Rest, IOType.Grpc], endpoint_id="summarize")
async def summarize_items(items: list[Item]) -> Summary:
    return {
        "skus": [item["sku"] for item in items],
        "units": sum(item["quantity"] for item in items),
    }
