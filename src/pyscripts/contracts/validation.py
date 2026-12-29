"""Strict validation and schema-driven conversion for the JSON transport.

Scalar validation never coerces values; extended types have explicit wire forms.
Errors deliberately exclude input values:
request payloads may contain credentials or other private business data.
"""

from __future__ import annotations

import base64
import binascii
import math
from datetime import date, datetime, timedelta, timezone
from typing import Any, Mapping

from pyscripts.contracts.temporal import datetime_from_milliseconds, datetime_to_milliseconds

_INTEGER_TYPES = {
    **dict.fromkeys(("Int32", "Sint32", "Sfixed32", "Int"), ("int32", -(2**31), 2**31 - 1)),
    **dict.fromkeys(("Int64", "Sint64", "Sfixed64", "Bigint"), ("int64", -(2**63), 2**63 - 1)),
    **dict.fromkeys(("Uint32", "Fixed32"), ("uint32", 0, 2**32 - 1)),
    **dict.fromkeys(("Uint64", "Fixed64"), ("uint64", 0, 2**64 - 1)),
}


class ContractValidationError(ValueError):
    def __init__(self, location: tuple[str | int, ...], message: str):
        self.location = location
        self.message = message
        super().__init__(f"{'.'.join(map(str, location))}: {message}")

    def detail(self) -> list[dict[str, Any]]:
        return [{"type": "contract_validation", "loc": list(self.location), "msg": self.message}]


def validate_value(
    value: Any,
    schema: Mapping[str, Any],
    location: tuple[str | int, ...] = ("body",),
) -> None:
    """Validate a JSON wire value, including nested fields and encoded payloads."""
    decode_value(value, schema, location)


def decode_value(
    value: Any,
    schema: Mapping[str, Any],
    location: tuple[str | int, ...] = ("body",),
) -> Any:
    """Convert JSON wire values into the Python objects expected by Hook functions."""
    return _convert_value(value, schema, location, encode=False)


def encode_value(
    value: Any,
    schema: Mapping[str, Any],
    location: tuple[str | int, ...] = ("result",),
) -> Any:
    """Validate a Hook result and convert it to JSON-compatible wire values."""
    return _convert_value(value, schema, location, encode=True)


def validate_native(
    value: Any, schema: Mapping[str, Any], location: tuple[str | int, ...]
) -> None:
    """Validate a Ray-native payload without base64 or JSON transport conversion."""
    _convert_value(value, schema, location, encode=True, native=True)


def _convert_value(
    value: Any,
    schema: Mapping[str, Any],
    location: tuple[str | int, ...],
    *,
    encode: bool,
    native: bool = False,
) -> Any:
    kind = schema.get("type")

    def reject(message: str) -> None:
        raise ContractValidationError(location, message)

    if kind == "Struct":
        if not isinstance(value, dict):
            reject("expected an object")
        properties = schema.get("properties", {})
        for name in schema.get("required", list(properties)):
            if name not in value:
                raise ContractValidationError((*location, name), "field is required")
        converted = {}
        for name, child in value.items():
            if name not in properties:
                if not schema.get("additionalProperties", False):
                    raise ContractValidationError((*location, name), "unknown field")
                converted[name] = child
            else:
                converted[name] = _convert_value(
                    child, properties[name], (*location, name), encode=encode, native=native
                )
        return converted
    if kind == "List":
        if not isinstance(value, list):
            reject("expected an array")
        return [
            _convert_value(child, schema["items"], (*location, index), encode=encode, native=native)
            for index, child in enumerate(value)
        ]
    if kind in _INTEGER_TYPES:
        if type(value) is not int:
            reject(f"expected {kind} integer")
        _, lower, upper = _INTEGER_TYPES[kind]
        if not lower <= value <= upper:
            reject(f"integer outside {kind} range")
        return value
    if kind in {"Float", "Double"}:
        if type(value) not in {int, float}:
            reject(f"expected {kind} number")
        try:
            finite = math.isfinite(value)
        except OverflowError:
            finite = False
        if not finite or (kind == "Float" and abs(value) > 3.4028234663852886e38):
            reject(f"number outside finite {kind} range")
        return value
    if kind == "Bool":
        if type(value) is not bool:
            reject("expected a boolean")
        return value
    if kind == "String":
        if not isinstance(value, str):
            reject("expected a string")
        return value

    if kind in {"Bytes", "ArrowTable"}:
        if encode:
            if kind == "Bytes":
                if not isinstance(value, bytes):
                    reject("expected bytes")
                if native:
                    return value
                payload = value
            else:
                import pyarrow

                if not isinstance(value, pyarrow.Table):
                    reject("expected a pyarrow.Table")
                if native:
                    return value
                try:
                    sink = pyarrow.BufferOutputStream()
                    with pyarrow.ipc.new_stream(sink, value.schema) as writer:
                        writer.write_table(value)
                    payload = sink.getvalue().to_pybytes()
                except Exception:
                    raise ContractValidationError(location, "cannot encode Arrow IPC stream") from None
            return base64.b64encode(payload).decode("ascii")

        if not isinstance(value, str):
            reject("expected a base64 string")
        try:
            payload = base64.b64decode(value, validate=True)
        except (ValueError, binascii.Error):
            raise ContractValidationError(location, "invalid base64 string") from None
        if kind == "Bytes":
            return payload
        import pyarrow

        try:
            with pyarrow.ipc.open_stream(pyarrow.BufferReader(payload)) as reader:
                return reader.read_all()
        except Exception:
            raise ContractValidationError(location, "invalid Arrow IPC stream") from None

    if kind == "Date":
        if encode:
            if type(value) is not date:
                reject("expected a datetime.date")
            if native:
                return value
            return {"year": value.year, "month": value.month, "day": value.day}
        fields = decode_value(value, _DATE_SCHEMA, location)
        try:
            return date(fields["year"], fields["month"], fields["day"])
        except ValueError:
            raise ContractValidationError(location, "invalid calendar date") from None

    if kind in {"Datetime", "DatetimeTz"}:
        if encode:
            if not isinstance(value, datetime):
                reject("expected a datetime.datetime")
            offset = value.utcoffset()
            if kind == "Datetime" and offset is not None:
                reject("expected a datetime without timezone")
            if kind == "DatetimeTz" and offset is None:
                reject("expected a datetime with timezone")
            if native:
                return value
            try:
                timestamp = datetime_to_milliseconds(value)
            except (ValueError, OverflowError, OSError):
                raise ContractValidationError(location, "datetime outside supported timestamp range") from None
            if kind == "Datetime":
                return timestamp
            return {
                "timestamp": timestamp,
                "offset_minutes": int(offset.total_seconds() // 60),
            }

        if kind == "Datetime":
            timestamp = decode_value(value, {"type": "Sint64"}, location)
            tz = None
        else:
            fields = decode_value(value, _DATETIME_TZ_SCHEMA, location)
            timestamp = fields["timestamp"]
            offset = fields["offset_minutes"]
            if not -1440 < offset < 1440:
                raise ContractValidationError(
                    (*location, "offset_minutes"), "timezone offset must be between -1439 and 1439 minutes"
                )
            tz = timezone(timedelta(minutes=offset))
        try:
            # Match the gRPC decoder, including local-time semantics for Datetime.
            return datetime_from_milliseconds(timestamp, tz)
        except (ValueError, OverflowError, OSError):
            raise ContractValidationError(location, "timestamp outside supported datetime range") from None

    reject(f"unsupported JSON contract type {kind}")


_DATE_SCHEMA = {
    "type": "Struct",
    "properties": {name: {"type": "Sint32"} for name in ("year", "month", "day")},
}
_DATETIME_TZ_SCHEMA = {
    "type": "Struct",
    "properties": {
        "timestamp": {"type": "Sint64"},
        "offset_minutes": {"type": "Sint32"},
    },
}


def wire_schema(schema: Mapping[str, Any]) -> dict[str, Any]:
    """Describe the JSON wire types, including the non-native Hook types."""
    # Early manifests did not always declare a return schema.
    if not schema:
        return {}
    kind = schema["type"]
    if kind == "Struct":
        fields = {k: wire_schema(v) for k, v in schema.get("properties", {}).items()}
        return {
            "type": "object",
            "properties": fields,
            "required": schema.get("required", list(fields)),
            "additionalProperties": schema.get("additionalProperties", False),
        }
    if kind == "List":
        return {"type": "array", "items": wire_schema(schema["items"])}
    if kind == "Date":
        return {
            **wire_schema(_DATE_SCHEMA),
            "description": "Valid calendar date",
        }
    if kind == "DatetimeTz":
        result = wire_schema(_DATETIME_TZ_SCHEMA)
        result["properties"]["offset_minutes"].update(minimum=-1439, maximum=1439)
        result["properties"]["timestamp"]["description"] = "Unix milliseconds"
        return result
    if kind == "Datetime":
        return {**wire_schema({"type": "Sint64"}), "description": "Unix milliseconds"}
    if kind in {"Bytes", "ArrowTable"}:
        return {
            "type": "string",
            "format": "byte",
            "contentEncoding": "base64",
            "description": "Arrow IPC stream" if kind == "ArrowTable" else "Bytes",
        }
    if kind in {"Float", "Double"}:
        return {"type": "number", "format": kind.lower()}
    if kind in {"Bool", "String"}:
        return {"type": "boolean" if kind == "Bool" else "string"}
    if kind in _INTEGER_TYPES:
        format_name, lower, upper = _INTEGER_TYPES[kind]
        return {
            "type": "integer",
            "format": format_name,
            "minimum": lower,
            "maximum": upper,
        }
    raise ValueError(f"Unsupported REST type {kind}")
