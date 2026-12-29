import pyarrow as pa
from client import decode, encode

from main import positive


def test_table():
    table = pa.table({"value": [1, None, -2, 3]})
    assert decode(encode(table)).equals(table)
    assert positive(table).to_pydict() == {"value": [1, 3]}
    empty = table.slice(0, 0)
    assert positive(decode(encode(empty))).equals(empty)
