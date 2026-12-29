from sc_hook import Int64, IOType, hook, service

math = service("math-core")


@hook(io_types=[IOType.Rest, IOType.Grpc])
async def total(a: Int64, b: Int64) -> Int64:
    return await math.add.remote_call(a=a, b=b)
