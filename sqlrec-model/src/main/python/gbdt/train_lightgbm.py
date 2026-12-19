"""LightGBM training entry point.

Reads the JSON pipeline.config, loads parquet training data, trains a LightGBM
model and persists the native model file to ``{model_dir}/model.txt``. The
trained model is later picked up by ``export_lightgbm`` to produce an ONNX
artifact for serving.
"""
from __future__ import annotations

import json
import logging

import lightgbm as lgb
import numpy as np

from common import filesystem as common
from common.cli import load_pipeline_config_from_args
from common.training_data import load_float_training_data

logger = logging.getLogger("gbdt.train_lightgbm")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def _build_lgb_params(p: dict) -> dict:
    """Translate the JSON params block into a LightGBM params dict."""
    objective = p["objective"]
    metric = p["metric"]
    # LightGBM uses different metric names than our generic config:
    #   "logloss" → "binary_logloss" (binary)
    #   "auc" is binary-only; regression uses "rmse"
    if objective not in ("binary", "regression"):
        raise ValueError(f"Unsupported objective: {objective}")
    if objective == "regression" and metric in ("auc", "binary_logloss", "logloss"):
        metric = "rmse"
    elif objective == "binary" and metric == "logloss":
        metric = "binary_logloss"
    params = {
        "objective": objective,
        "metric": metric,
        "num_leaves": int(p["num_leaves"]),
        "max_depth": int(p["max_depth"]),
        "learning_rate": float(p["learning_rate"]),
        "feature_fraction": float(p["feature_fraction"]),
        "bagging_fraction": float(p["bagging_fraction"]),
        "bagging_freq": int(p["bagging_freq"]),
        "min_data_in_leaf": int(p["min_data_in_leaf"]),
        "lambda_l2": float(p["l2_regularization"]),
        "verbose": -1,
        "seed": int(p["random_seed"]),
    }
    return params


def train(config: dict) -> None:
    model_dir = config["model_dir"]
    base_model_dir = config.get("base_model_dir", "")
    label_col = config["label_columns"]
    params_block = config["params"]

    X, y, feature_cols = load_float_training_data(config, label_col, "LightGBM", logger)

    # ONNX and the serving engine consume float32; train on the same values.
    with np.errstate(over="ignore", invalid="ignore"):
        X = X.astype("float32")
    if np.isinf(X.to_numpy()).any():
        raise ValueError("LightGBM features must fit finite float32 values (NaN missing values are allowed)")

    # Load base model for incremental training (FROM 'checkpoint' syntax).
    init_model = None
    if base_model_dir:
        base_path = f"{base_model_dir}/model.txt"
        logger.info("Loading base model from %s for incremental training", base_path)
        base_text = common.read_text(base_path)
        init_model = lgb.Booster(model_str=base_text)

    params = _build_lgb_params(params_block)
    num_iterations = int(params_block["num_iterations"])
    logger.info("Training LightGBM with params=%s, num_iterations=%d", params, num_iterations)

    train_set = lgb.Dataset(X, label=y)
    booster = lgb.train(params, train_set, num_boost_round=num_iterations, init_model=init_model)

    native_model_path = f"{model_dir}/model.txt"
    logger.info("Saving LightGBM model to %s", native_model_path)
    model_text = booster.model_to_string()
    common.write_text(native_model_path, model_text)

    schema = {
        "feature_columns": feature_cols,
        "label_columns": label_col,
        "objective": params_block["objective"],
    }
    common.write_text(f"{model_dir}/schema.json", json.dumps(schema, indent=2))
    logger.info("Training complete")


def main() -> None:
    train(load_pipeline_config_from_args())


if __name__ == "__main__":
    main()
