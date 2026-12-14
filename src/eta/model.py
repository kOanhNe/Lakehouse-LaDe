"""Small LightGBM adapter used by the registered experiment script."""
from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

import numpy as np
import pandas as pd

from .dataset import TARGET
from .metrics import regression_metrics

SPARK_GBT_BASELINE = (40, 0.10)

if TYPE_CHECKING:
    from lightgbm import LGBMRegressor


def fit_lightgbm(train: pd.DataFrame, validation: pd.DataFrame, features: list[str],
                 objective: str = "regression_l1", seed: int = 42, params: dict | None = None, *,
                 early_stopping_rounds: int = 100):
    try:
        from lightgbm import LGBMRegressor, early_stopping
    except ImportError as exc:
        raise RuntimeError("Install lightgbm to run the registered ETA experiment") from exc
    defaults = dict(n_estimators=2000, learning_rate=.03, num_leaves=31, max_depth=-1,
                    subsample=.8, colsample_bytree=.9, reg_lambda=1.0, n_jobs=1,
                    objective=objective, random_state=seed, deterministic=True,
                    force_row_wise=True, bagging_seed=seed, feature_fraction_seed=seed,
                    data_random_seed=seed, verbosity=-1)
    defaults.update(params or {})
    model = LGBMRegressor(**defaults)
    model.fit(train[features], train["target_remaining_minutes"],
              eval_X=validation[features], eval_y=validation["target_remaining_minutes"],
              callbacks=[early_stopping(early_stopping_rounds, verbose=False)])
    return model


def _accept_inputs(frame: pd.DataFrame, medians: pd.Series) -> pd.DataFrame:
    return frame.loc[:, medians.index].fillna(medians)


@dataclass(frozen=True)
class AcceptEtaModel:
    estimator: LGBMRegressor
    medians: pd.Series

    def inputs(self, frame: pd.DataFrame) -> pd.DataFrame:
        return _accept_inputs(frame, self.medians)

    def predict(self, frame: pd.DataFrame) -> np.ndarray:
        return np.maximum(self.estimator.predict(self.inputs(frame)), 0)


def fit_accept_eta(train: pd.DataFrame, calibration: pd.DataFrame,
                   features: list[str], seed: int = 42, **fit_options) -> AcceptEtaModel:
    medians = train[features].median()
    fit_rows = _accept_inputs(train, medians).assign(**{TARGET: train[TARGET]})
    calibration_rows = _accept_inputs(calibration, medians).assign(**{TARGET: calibration[TARGET]})
    estimator = fit_lightgbm(fit_rows, calibration_rows, features, seed=seed, **fit_options)
    return AcceptEtaModel(estimator, medians)


def evaluate(model, frame: pd.DataFrame, features: list[str]) -> dict:
    prediction = np.maximum(model.predict(frame[features]), 0)
    result = regression_metrics(frame.target_remaining_minutes, prediction)
    result["predictions"] = prediction
    return result
