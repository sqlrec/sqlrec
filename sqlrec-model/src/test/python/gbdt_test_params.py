"""Complete training parameters matching the Java pipeline contract."""


def training_params(framework, seed=0):
    params = {"objective": "binary", "metric": "auc", "random_seed": seed,
              "learning_rate": 0.1}
    if framework == "catboost":
        params.update(iterations=1000, depth=6, l2_leaf_reg=3.0)
    else:
        params.update(num_iterations=300, max_depth=6, bagging_fraction=0.8,
                      feature_fraction=0.8, l2_regularization=1.0)
        if framework == "lightgbm":
            params.update(num_leaves=63, bagging_freq=5, min_data_in_leaf=20)
        else:
            params.update(min_child_weight=1)
    return params
