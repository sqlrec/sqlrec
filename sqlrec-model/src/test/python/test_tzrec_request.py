"""Request formats accepted by the TZRec prediction service."""

import runpy
import unittest
import pyarrow as pa
from pathlib import Path


REQUEST_DATA = runpy.run_path(
    str(Path(__file__).resolve().parents[2] / "main/python/tzrec/request_data.py")
)
parse_request_data = REQUEST_DATA["parse_request_data"]
json_to_array_map = REQUEST_DATA["json_to_array_map"]


class TzrecRequestTest(unittest.TestCase):
    def test_row_and_column_formats_produce_the_same_arrow_data(self):
        rows = [{"user": 10, "item": "a"}, {"user": 10, "item": "b"}]
        columnar = {"user": [10], "item": ["a", "b"]}

        self.assertEqual(parse_request_data(rows), parse_request_data(columnar))
        arrays = json_to_array_map(parse_request_data(columnar), {"user": {"feature_type": "raw_feature"},
                                                                 "item": {"feature_type": "id_feature"}})
        self.assertEqual(arrays["user"].to_pylist(), [10, 10])
        self.assertEqual(arrays["item"].to_pylist(), ["a", "b"])

    def test_empty_and_single_row_inputs(self):
        self.assertEqual(parse_request_data([]), [])
        self.assertEqual(parse_request_data({}), [])
        self.assertEqual(parse_request_data({"feature": []}), [])
        self.assertEqual(parse_request_data({"feature": [1], "group": ["a"]}),
                         [{"feature": 1, "group": "a"}])

    def test_invalid_request_shapes_are_rejected(self):
        invalid = (
            None,
            "text",
            [1],
            [{"feature": 1}, None],
            {"feature": 1},
            {"feature": [1, 2], "group": ["a", "b", "c"]},
            {"feature": [], "group": ["a"]},
        )
        for request in invalid:
            with self.subTest(request=request):
                with self.assertRaises(ValueError):
                    parse_request_data(request)

    def test_missing_fields_become_null(self):
        rows = [{"user": 1}, {"user": 2, "item": "a"}, {"item": "b"}]
        arrays = json_to_array_map(parse_request_data(rows), {"user": {"feature_type": "raw_feature"},
                                                             "item": {"feature_type": "id_feature"}})

        self.assertEqual(list(arrays), ["user", "item"])
        self.assertEqual(arrays["user"].to_pylist(), [1, 2, None])
        self.assertEqual(arrays["item"].to_pylist(), [None, "a", "b"])

    def test_fields_can_first_appear_after_an_empty_row(self):
        arrays = json_to_array_map([{}, {"item": "a"}], {"item": {"feature_type": "id_feature"}})
        self.assertEqual(arrays["item"].to_pylist(), [None, "a"])

    def test_id_columns_have_types_when_the_entire_batch_is_empty(self):
        arrays = json_to_array_map(
            [{"id": None, "genres": []}, {"id": None, "genres": None}],
            {"id": {"feature_type": "id_feature"}, "genres": {"feature_type": "id_feature"}},
        )
        self.assertEqual(arrays["id"].type, pa.string())
        self.assertEqual(arrays["genres"].type, pa.list_(pa.string()))
        self.assertEqual(arrays["genres"].to_pylist(), [[], None])

    def test_missing_required_id_column_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "Missing input columns: id"):
            json_to_array_map([{"other": 1}], {"id": {"feature_type": "id_feature"}})

    def test_model_schema_filters_extra_columns_and_normalizes_float_inputs(self):
        specs = {"id": {"feature_type": "id_feature"}, "price": {"feature_type": "raw_feature"}}
        arrays = json_to_array_map([{"id": 1, "price": 1.25, "metadata": {}},
                                   {"id": "2", "price": None, "metadata": "text"}], input_specs=specs)
        self.assertEqual(set(arrays), {"id", "price"})
        self.assertEqual(arrays["id"].to_pylist(), [["1"], ["2"]])
        self.assertEqual(arrays["price"].type, pa.float32())
        self.assertEqual(arrays["price"].to_pylist(), [1.25, None])

    def test_raw_vectors_and_all_null_columns_keep_declared_types(self):
        specs = {"vector": {"feature_type": "raw_feature", "value_dim": 2}}
        for rows, expected in [([{"vector": [1.25, 2.5]}, {"vector": None}], [[1.25, 2.5], None]),
                               ([{"vector": None}], [None])]:
            arrays = json_to_array_map(rows, input_specs=specs)
            self.assertEqual(arrays["vector"].type, pa.list_(pa.float32()))
            self.assertEqual(arrays["vector"].to_pylist(), expected)

    def test_raw_invalid_values_and_dimensions_are_rejected(self):
        specs = {"price": {"feature_type": "raw_feature"}}
        for value in [True, "bad", "12oops", float("nan"), float("inf"), 1e39, 10**400, [1, 2], {}, "0x1"]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                json_to_array_map([{"price": value}], input_specs=specs)

    def test_mixed_scalar_and_multivalue_ids_have_one_arrow_type(self):
        specs = {"tags": {"feature_type": "id_feature"}}
        arrays = json_to_array_map([{"tags": ["a", "b"]}, {"tags": "c\x1dd"}, {"tags": None}], input_specs=specs)
        self.assertEqual(arrays["tags"].to_pylist(), [["a", "b"], ["c", "d"], None])

    def test_digit_separator_only_splits_strings(self):
        specs = {"tags": {"feature_type": "id_feature", "separator": "1"}}
        rows = [{"tags": value} for value in (213, "213", ["213", "a"], None)]
        self.assertEqual(json_to_array_map(rows, specs)["tags"].to_pylist(),
                         [["213"], ["2", "3"], ["213", "a"], None])

    def test_integer_ids_keep_the_training_column_type(self):
        specs = {"id": {"feature_type": "id_feature", "num_buckets": 1000, "separator": "1"}}
        values = [213, -1, 1000, 2**63 - 1, None]
        column = json_to_array_map([{"id": value} for value in values], specs)["id"]
        self.assertEqual(column.type, pa.int64())
        self.assertEqual(column.to_pylist(), values)

    def test_warmup_id_is_one_token_even_when_zero_is_the_separator(self):
        specs = {"id": {"feature_type": "id_feature", "num_buckets": 100, "separator": "0"},
                 "tags": {"feature_type": "id_feature", "hash_bucket_size": 100, "separator": "0"}}
        columns = json_to_array_map([REQUEST_DATA["warmup_row"](specs)], specs)
        self.assertEqual(columns["id"].to_pylist(), [0])
        self.assertEqual(columns["tags"].to_pylist(), [["0"]])

    def test_invalid_id_tokens_are_rejected_before_fg(self):
        specs = {"id": {"feature_type": "id_feature", "num_buckets": 100, "separator": "|"}}
        for value in (True, 1.5, 2**64, "|1", "1||2", "1|", ["1", ""], [1]):
            with self.subTest(value=value), self.assertRaises(ValueError):
                json_to_array_map([{"id": value}], specs)


if __name__ == "__main__":
    unittest.main()
