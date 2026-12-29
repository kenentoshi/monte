"""Helpers for building and fitting notebook research signals."""

from .sample_table import (
    read_labeled_sample_table,
    read_sample_table,
    short_family_label,
    signal_sampling_timestamp,
)
from .regression import (
    RegressionFeatureData,
    RegressionFeatureSpec,
    TargetColumns,
    add_price_change_targets,
    build_regression_features,
    build_target_columns,
    fit_feature_summary_frame,
    fit_results_summary_frame,
    fit_target_horizon,
    fit_target_horizons,
    fitted_delta_signal,
)
from .valuation import (
    load_signal,
    save_signal,
    signal_from_dict,
    signal_to_dict,
)
from .xgboost import xgboost_to_signal

__all__ = [
    "RegressionFeatureData",
    "RegressionFeatureSpec",
    "TargetColumns",
    "add_price_change_targets",
    "build_regression_features",
    "build_target_columns",
    "fit_feature_summary_frame",
    "fit_results_summary_frame",
    "fit_target_horizon",
    "fit_target_horizons",
    "fitted_delta_signal",
    "load_signal",
    "read_labeled_sample_table",
    "read_sample_table",
    "save_signal",
    "short_family_label",
    "signal_sampling_timestamp",
    "signal_from_dict",
    "signal_to_dict",
    "xgboost_to_signal",
]
