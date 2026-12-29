from sc_hook import Int64, IOType, hook


@hook(io_types=[IOType.Inner], num_cpus=1, time_out=10)
def square(value: Int64) -> Int64:
    return value * value
