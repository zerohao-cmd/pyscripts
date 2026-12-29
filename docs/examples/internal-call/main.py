import asyncio

from compute import square
from sc_hook import Int64, IOType, hook


@hook(io_types=[IOType.Rest, IOType.Grpc], time_out=30)
async def sum_squares(a: Int64, b: Int64) -> Int64:
    left, right = await asyncio.gather(square.remote_call(a), square.remote_call(b))
    return left + right
