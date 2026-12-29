from sc_hook import Int64, IOType, hook


@hook(io_types=[IOType.Service])
def add(a: Int64, b: Int64) -> Int64:
    return a + b
