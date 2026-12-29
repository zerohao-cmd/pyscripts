import pyarrow.compute as pc
from sc_hook import ArrowTable, IOType, hook


@hook(io_types=[IOType.Rest, IOType.Grpc], num_cpus=1)
def positive(rows: ArrowTable) -> ArrowTable:
    return rows.filter(pc.greater(rows["value"], 0))
