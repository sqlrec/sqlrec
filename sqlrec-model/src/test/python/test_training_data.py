"""GBDT training data loading and feature validation tests."""

from pathlib import Path
import logging
import runpy
import sys
import tempfile
import types
import unittest
from unittest.mock import Mock, patch

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from common import filesystem
from common.training_data import load_float_training_data, validate_float_features

from gbdt_test_params import training_params


class TrainingInputsCaptured(Exception):
    pass


class ParquetTrainingDataTest(unittest.TestCase):
    def test_missing_or_empty_feature_config_is_rejected_before_reading_data(self):
        for feature_config in ({}, {"feature_columns": []}, {"feature_columns": None}):
            with self.subTest(feature_config=feature_config), patch.object(filesystem, "read_parquet_table") as read:
                config = {"train_input_path": "/data", **feature_config}
                with self.assertRaisesRegex(ValueError, "feature_columns must be a non-empty list"):
                    load_float_training_data(config, "label", "LightGBM", logging.getLogger(__name__))
                read.assert_not_called()

    def test_all_trainers_ignore_unused_columns_that_differ_between_files(self):
        old = pa.table({"ctr": [0.25], "trace_id": ["r1"], "price": [10.0], "label": [0]})
        new = pa.table({"label": [1], "price": [20.0], "ctr": [0.5], "trace_id": [2], "source": ["feed"]})
        with tempfile.TemporaryDirectory() as directory:
            old_path = Path(directory) / "old.parquet"
            new_path = Path(directory) / "new.parquet"
            pq.write_table(old, old_path)
            pq.write_table(new, new_path)
            config = {"train_input_path": f"{old_path},{new_path}", "model_dir": directory,
                      "label_columns": "label", "feature_columns": ["price", "ctr"]}

            for framework, constructor in (("lightgbm", "Dataset"), ("xgboost", "DMatrix"),
                                           ("catboost", "Pool")):
                with self.subTest(framework=framework):
                    library = types.ModuleType(framework)
                    capture = Mock(side_effect=TrainingInputsCaptured)
                    setattr(library, constructor, capture)
                    path = Path(__file__).resolve().parents[2] / f"main/python/gbdt/train_{framework}.py"
                    with patch.dict(sys.modules, {framework: library}), patch("logging.basicConfig"):
                        module = runpy.run_path(str(path))
                    with self.assertRaises(TrainingInputsCaptured):
                        module["train"]({**config, "params": training_params(framework)})
                    features = capture.call_args.args[0]
                    self.assertEqual(features.values.tolist(), [[10.0, 0.25], [20.0, 0.5]])
                    self.assertEqual(capture.call_args.kwargs["label"].tolist(), [0, 1])


class FloatFeatureValidationTest(unittest.TestCase):
    def test_float_features_and_missing_values_are_accepted_without_conversion(self):
        features = pd.DataFrame({
            "single": pd.Series([1.0, float("nan")], dtype="float32"),
            "double": pd.Series([1.0, float("nan")], dtype="float64"),
            "nullable": pd.Series([1.0, None], dtype="Float32"),
        })
        original = features.copy()
        for name in ("LightGBM", "XGBoost"):
            validate_float_features(features, list(features.columns), name)
        pd.testing.assert_frame_equal(features, original)

    def test_both_trainers_reject_non_float_features_before_training(self):
        features = pd.DataFrame({"id": [1, 2], "price": [1.0, 2.0],
                                 "flag": [True, False], "label": [0, 1]})
        config = {"train_input_path": "/data", "model_dir": "/model",
                  "label_columns": "label", "feature_columns": ["flag", "price", "id"]}
        for framework, name, constructor in (("lightgbm", "LightGBM", "Dataset"),
                                              ("xgboost", "XGBoost", "DMatrix")):
            with self.subTest(framework=framework):
                library = types.ModuleType(framework)
                build_inputs = Mock()
                setattr(library, constructor, build_inputs)
                path = Path(__file__).resolve().parents[2] / f"main/python/gbdt/train_{framework}.py"
                with patch.dict(sys.modules, {framework: library}), patch("logging.basicConfig"):
                    module = runpy.run_path(str(path))
                with (patch.object(filesystem, "read_parquet_table"),
                      patch.object(filesystem, "to_pandas", return_value=features)):
                    with self.assertRaises(ValueError) as raised:
                        module["train"]({**config, "params": training_params(framework)})
                self.assertEqual(str(raised.exception),
                                 f"{name} only supports float/double features, but columns ['flag', 'id'] "
                                 "have non-float dtypes: flag=bool, id=int64. "
                                 "Consider using CatBoost for categorical/integer features.")
                build_inputs.assert_not_called()


if __name__ == "__main__":
    unittest.main()
