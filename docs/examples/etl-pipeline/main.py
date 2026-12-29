from typing import TypedDict

from sc_hook import Int64, IOType, String, config, hook


class Row(TypedDict):
    sku: String
    units: Int64


class Report(TypedDict):
    accepted: Int64
    rejected: Int64
    units: Int64


@config
class Rules:
    minimum: int = 1


rules = Rules()


@hook(io_types=[IOType.Inner], num_cpus=1, time_out=20)
def transform(rows: list[Row]) -> Report:
    accepted = [
        row["units"]
        for row in rows
        if row["sku"].strip() and row["units"] >= rules.minimum
    ]
    return {
        "accepted": len(accepted),
        "rejected": len(rows) - len(accepted),
        "units": sum(accepted),
    }


@hook(io_types=[IOType.Rest, IOType.Grpc], time_out=60)
async def run(rows: list[Row]) -> Report:
    result = await transform.remote_call(rows)
    print("accepted", result["accepted"])
    return result
