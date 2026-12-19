"""XGBoost training entry point.

Reads the JSON pipeline.config, loads parquet training data, trains an XGBoost
model and persists the native model file (``model.ubj``) to ``{model_dir}/``.
XGBoost only accepts float/double features; categorical/integer columns are
rejected at validation time (use CatBoost for those).
"""
from __future__ import annotations

import json
import logging

import xgboost as xgb

from common import filesystem as common
from common.cli import load_pipeline_config_from_args
from common.training_data import load_float_training_data

logger = logging.getLogger("gbdt.train_xgboost")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def _build_xgb_params(p: dict) -> dict:
    """Translate the JSON params block into an XGBoost params dict."""
    objective = p["objective"]
    metric = p["metric"]

    # Map generic objective names to XGBoost-native names.
    xgb_objective = {
        "binary": "binary:logistic",
        "regression": "reg:squarederror",
    }[objective]

    # Map generic metric names to XGBoost-native names.
    if objective == "regression" and metric in ("auc", "logloss"):
        xgb_eval_metric = "rmse"
    else:
        xgb_eval_metric = metric

    return {
        "objective": xgb_objective,
        "eval_metric": xgb_eval_metric,
        "max_depth": int(p["max_depth"]),
        "learning_rate": float(p["learning_rate"]),
        "subsample": float(p["bagging_fraction"]),
        "colsample_bytree": float(p["feature_fraction"]),
        "min_child_weight": int(p["min_child_weight"]),
        "reg_lambda": float(p["l2_regularization"]),
        "verbosity": 0,
        "seed": int(p["random_seed"]),
    }


def train(config: dict) -> None:
    model_dir = config["model_dir"]
    base_model_dir = config.get("base_model_dir", "")
    label_col = config["label_columns"]
    params_block = config["params"]

    X, y, feature_cols = load_float_training_data(config, label_col, "XGBoost", logger)

    params = _build_xgb_params(params_block)
    num_iterations = int(params_block["num_iterations"])

    # Load base model for incremental training (FROM 'checkpoint' syntax).
    init_model = None
    if base_model_dir:
        base_path = f"{base_model_dir}/model.ubj"
        logger.info("Loading base model from %s for incremental training", base_path)
        with common.temporary_file(".ubj") as tmp_base:
            common.copy_file(base_path, tmp_base)
            init_model = xgb.Booster()
            init_model.load_model(tmp_base)

    logger.info("Training XGBoost with params=%s, num_iterations=%d", params, num_iterations)

    # onnxmltools's XGBoost converter requires feature names in 'f0, f1, ...'
    # format. Rename the DataFrame columns before creating DMatrix; the original
    # column names are preserved in schema.json for the serving side.
    xgb_feature_names = [f"f{i}" for i in range(len(feature_cols))]
    X = X.copy()
    X.columns = xgb_feature_names

    dtrain = xgb.DMatrix(X, label=y)
    booster = xgb.train(params, dtrain, num_boost_round=num_iterations, xgb_model=init_model)

    # Save model in UBJ (Universal Binary JSON) format — XGBoost's recommended
    # cross-platform binary format, directly loadable by onnxmltools for export.
    native_model_path = f"{model_dir}/model.ubj"
    logger.info("Saving XGBoost model to %s", native_model_path)
    with common.temporary_file(".ubj") as tmp_path:
        booster.save_model(tmp_path)
        common.copy_file(tmp_path, native_model_path)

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
