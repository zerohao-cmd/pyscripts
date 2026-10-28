from __future__ import annotations

import base64
from datetime import date, datetime, timedelta, timezone
import uuid

from google.protobuf import descriptor_pb2, descriptor_pool, json_format, message_factory
from grpc_tools import protoc
import pyarrow as pa
import pytest

from pyscripts.contracts.generator import generate_contract
from pyscripts.contracts.validation import ContractValidationError, decode_value, encode_value
from pyscripts.runtime.protobuf import (
    GrpcCodec, generated_request_arguments, generated_response_value,
)
from pyscripts.schemas import EndpointSpec


def arrow_wire(table):
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return base64.b64encode(sink.getvalue().to_pybytes()).decode("ascii")


def extended_cases():
    table = pa.table({"id": [1, None, 3], "label": ["中文", "", None]})
    table = table.replace_schema_metadata({b"source": b"codec-test"})
    return [
        ("Bytes", "AP9oZWxsbw==", b"\x00\xffhello"),
        ("Date", {"year": 2024, "month": 2, "day": 29}, date(2024, 2, 29)),
        ("Datetime", 1720000000123, datetime.fromtimestamp(1720000000.123)),
        ("DatetimeTz", {"timestamp": 1720000000123, "offset_minutes": 330},
         datetime.fromtimestamp(1720000000.123, timezone(timedelta(minutes=330)))),
        ("Datetime", -1001, datetime.fromtimestamp(-1.001)),
        ("DatetimeTz", {"timestamp": -1001, "offset_minutes": 0},
         datetime(1969, 12, 31, 23, 59, 58, 999000, tzinfo=timezone.utc)),
        ("DatetimeTz", {"timestamp": 253402300799999, "offset_minutes": 0},
         datetime(9999, 12, 31, 23, 59, 59, 999000, tzinfo=timezone.utc)),
        ("ArrowTable", arrow_wire(table), table),
    ]


def assert_objects_equal(actual, expected):
    assert type(actual) is type(expected)
    if isinstance(expected, pa.Table):
        assert actual.equals(expected, check_metadata=True)
    elif isinstance(expected, dict):
        assert actual.keys() == expected.keys()
        for name in expected:
            assert_objects_equal(actual[name], expected[name])
    elif isinstance(expected, list):
        assert len(actual) == len(expected)
        for left, right in zip(actual, expected):
            assert_objects_equal(left, right)
    else:
        assert actual == expected
        if isinstance(expected, datetime):
            assert actual.utcoffset() == expected.utcoffset()


@pytest.mark.parametrize("kind,wire,expected", extended_cases())
def test_extended_json_and_grpc_round_trip_match(tmp_path, kind, wire, expected):
    schema = {"type": kind}
    decoded = decode_value(wire, schema)
    assert_objects_equal(decoded, expected)
    assert encode_value(decoded, schema) == wire

    endpoint = EndpointSpec(
        id="echo", task_type="io", entrypoint="service:echo",
        io_type=["rest", "grpc"], parameters={"value": schema}, response_schema=schema,
    )
    contract = generate_contract("codec", [endpoint], service_id=uuid.UUID(int=1))
    proto = tmp_path / "service.proto"
    proto.write_text(contract.proto_source)
    descriptor = tmp_path / "descriptor.pb"
    assert protoc.main([
        "grpc_tools.protoc", f"-I{tmp_path}", f"--descriptor_set_out={descriptor}", str(proto),
    ]) == 0
    pool = descriptor_pool.DescriptorPool()
    for file in descriptor_pb2.FileDescriptorSet.FromString(descriptor.read_bytes()).file:
        pool.Add(file)
    request_type = message_factory.GetMessageClass(
        pool.FindMessageTypeByName(f"{contract.package}.EchoRequest")
    )
    response_type = message_factory.GetMessageClass(
        pool.FindMessageTypeByName(f"{contract.package}.EchoResponse")
    )
    codec = GrpcCodec("/echo", request_type, response_type)
    request = json_format.ParseDict({"value": wire}, request_type())
    grpc_value = generated_request_arguments(
        codec.parse_request(request.SerializeToString()), endpoint.parameters,
    )["value"]
    assert_objects_equal(decoded, grpc_value)
    response = response_type.FromString(codec.serialize_response(
        generated_response_value(expected, schema, wrapped=True)
    ))
    returned = generated_request_arguments(response, {"result": schema})["result"]
    assert_objects_equal(returned, decoded)


def test_nested_extended_values_and_empty_collections():
    cases = extended_cases()
    properties = {kind: {"type": "List", "items": {"type": kind}} for kind, _, _ in cases}
    schema = {"type": "List", "items": {"type": "Struct", "properties": properties}}
    wire = [{kind: [value] for kind, value, _ in cases}]
    expected = [{kind: [value] for kind, _, value in cases}]
    decoded = decode_value(wire, schema)
    assert_objects_equal(decoded, expected)
    assert encode_value(decoded, schema) == wire
    assert decode_value([], schema) == []
    assert encode_value([], schema) == []
    assert decode_value("", {"type": "Bytes"}) == b""
    assert encode_value(b"", {"type": "Bytes"}) == ""
    empty_table = pa.table({"id": pa.array([], type=pa.int64())})
    assert_objects_equal(decode_value(arrow_wire(empty_table), {"type": "ArrowTable"}), empty_table)


@pytest.mark.parametrize("kind,value,suffix", [
    ("Bytes", "secret!", ()), ("Bytes", "中文", ()), ("Bytes", 42, ()),
    ("Bytes", "YQ", ()), ("Bytes", "YQ==\n", ()),
    ("ArrowTable", "c2VjcmV0", ()), ("ArrowTable", "", ()),
    ("Date", "2024-02-29", ()),
    ("Date", {"year": 2023, "month": 2, "day": 29}, ()),
    ("Date", {"year": 0, "month": 1, "day": 1}, ()),
    ("Date", {"year": 2024, "month": 1}, ("day",)),
    ("Date", {"year": 2024, "month": True, "day": 1}, ("month",)),
    ("Date", {"year": 2024, "month": 1, "day": 1, "extra": 0}, ("extra",)),
    ("Datetime", True, ()), ("Datetime", "1720000000123", ()),
    ("Datetime", 1.5, ()), ("Datetime", 2**63, ()),
    ("Datetime", 2**63 - 1, ()), ("Datetime", -(2**63), ()),
    ("DatetimeTz", {"timestamp": 0, "offset_minutes": 1440}, ("offset_minutes",)),
    ("DatetimeTz", {"timestamp": 0, "offset_minutes": -1440}, ("offset_minutes",)),
    ("DatetimeTz", {"timestamp": 0}, ("offset_minutes",)),
    ("DatetimeTz", {"timestamp": "secret", "offset_minutes": 0}, ("timestamp",)),
])
def test_invalid_extended_json_has_safe_nested_error(kind, value, suffix):
    schema = {"type": "Struct", "properties": {
        "rows": {"type": "List", "items": {"type": kind}},
    }}
    with pytest.raises(ContractValidationError) as caught:
        decode_value({"rows": [value]}, schema)
    assert caught.value.location == ("body", "rows", 0, *suffix)
    assert "secret" not in str(caught.value)
    assert "input" not in caught.value.detail()[0]


@pytest.mark.parametrize("kind,value", [
    ("Bytes", "not bytes"), ("Date", datetime(2024, 1, 1)),
    ("Date", {"year": 2024, "month": 1, "day": 1}),
    ("Datetime", 0), ("Datetime", datetime(2024, 1, 1, tzinfo=timezone.utc)),
    ("DatetimeTz", datetime(2024, 1, 1)), ("ArrowTable", b"not a table"),
])
def test_invalid_python_results_are_contract_errors(kind, value):
    with pytest.raises(ContractValidationError) as caught:
        encode_value([value], {"type": "List", "items": {"type": kind}})
    assert caught.value.location == ("result", 0)


@pytest.mark.parametrize("timestamp", [-1001, -1, 0, 1, 1720000000123])
@pytest.mark.parametrize("offset", [-1439, -480, 0, 345, 1439])
def test_timestamp_and_offset_round_trip(timestamp, offset):
    schema = {"type": "DatetimeTz"}
    wire = {"timestamp": timestamp, "offset_minutes": offset}
    assert encode_value(decode_value(wire, schema), schema) == wire
