"""Convert prediction requests into row and Arrow column formats."""

from typing import Any
import math
import re

import pyarrow as pa
from pyarrow import Array


def columnar_to_row(data: dict[str, list[Any]]) -> list[dict[str, Any]]:
    if not data:
        return []
    row_count = max(map(len, data.values()))
    if row_count > 4096:
        raise ValueError("Batch size exceeds 4096")
    if any(len(values) not in (1, row_count) for values in data.values()):
        raise ValueError("Column lengths must match or be 1 for broadcasting")
    return [
        {key: values[0] if len(values) == 1 else values[i]
         for key, values in data.items()}
        for i in range(row_count)
    ]


def parse_request_data(request_data: Any) -> list[dict[str, Any]]:
    if isinstance(request_data, list):
        if not all(isinstance(row, dict) for row in request_data):
            raise ValueError("Every input row must be a JSON object")
        return request_data
    if isinstance(request_data, dict):
        if not all(isinstance(value, list) for value in request_data.values()):
            raise ValueError("Map values must be lists")
        return columnar_to_row(request_data)
    raise ValueError("Input data must be a list of JSON objects or a map with string keys and list values")


def warmup_row(input_specs: dict[str, dict]) -> dict[str, Any]:
    # A string "0" would be split when the configured separator is "0".
    return {key: None if spec["feature_type"] == "raw_feature" else 0 for key, spec in input_specs.items()}


def _id_array(key: str, values: list[Any], spec: dict) -> Array:
    # Keep integer columns numeric, as in Parquet. FG splits string inputs.
    if "num_buckets" in spec and all(
        value is None or (type(value) is int and -(2**63) <= value < 2**63)
        for value in values
    ):
        return pa.array(values, type=pa.int64())

    separator = spec.get("separator", "\x1d")
    if all(value is None or (isinstance(value, str) and separator not in value) for value in values):
        return pa.array(values, type=pa.string())

    # In mixed batches only string scalars are delimited. List elements are already tokens.
    ids = []
    for value in values:
        if value is None or value == "" or value == []:
            ids.append(None if value is None else [])
            continue
        if type(value) is int:
            if not -(2**63) <= value < 2**64:
                raise ValueError(f"{key}: ID is outside the JSON integer range")
            tokens = [str(value)]
        elif isinstance(value, str):
            tokens = value.split(separator)
        elif isinstance(value, list):
            tokens = value
        else:
            raise ValueError(f"{key}: expected an integer, string or string list")
        if any(not isinstance(token, str) or not token for token in tokens):
            raise ValueError(f"{key}: IDs must be nonempty strings")
        ids.append(tokens)
    return pa.array(ids, type=pa.list_(pa.string()))


def json_to_array_map(
    data: list[dict[str, Any]], input_specs: dict[str, dict],
) -> dict[str, Array]:
    columns = {key: [] for row in data for key in row}
    required = set(input_specs)
    missing = required - columns.keys()
    if missing:
        raise ValueError(f"Missing input columns: {', '.join(sorted(missing))}")
    columns = {key: columns[key] for key in columns if key in required}
    for row in data:
        for key, values in columns.items():
            values.append(row.get(key))
    result = {}
    for key, values in columns.items():
        spec = input_specs[key]
        raw = spec["feature_type"] == "raw_feature"
        if raw:
            dim = spec.get("value_dim", 1)
            separator = spec.get("separator", "\x1d")
            normalized = []
            for value in values:
                if value is None or value == "" or value == []:
                    normalized.append(None)
                    continue
                tokens = value.split(separator) if isinstance(value, str) else value if isinstance(value, list) else [value]
                if len(tokens) != dim:
                    raise ValueError(f"{key}: value count must match value_dim={dim}")
                converted = []
                for token in tokens:
                    if isinstance(token, bool) or not isinstance(token, (str, int, float)):
                        raise ValueError(f"{key}: expected a number or numeric string")
                    if isinstance(token, str) and not re.fullmatch(r"\s*[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?\s*", token):
                        raise ValueError(f"{key}: expected a complete decimal number")
                    try:
                        number = float(token)
                    except (ValueError, OverflowError) as error:
                        raise ValueError(f"{key}: number must be finite float32") from error
                    if not math.isfinite(number) or abs(number) > float.fromhex("0x1.fffffep+127"):
                        raise ValueError(f"{key}: number must be finite float32")
                    converted.append(number)
                normalized.append(converted[0] if dim == 1 else converted)
            result[key] = pa.array(normalized, type=pa.float32() if dim == 1 else pa.list_(pa.float32()))
            continue
        result[key] = _id_array(key, values, spec)
    return result
