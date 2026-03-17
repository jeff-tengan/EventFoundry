"""Evaluation metrics for forecasting models."""

import numpy as np
from typing import Dict, Union
import polars as pl


def calculate_mae(y_true: Union[np.ndarray, pl.Series], 
                  y_pred: Union[np.ndarray, pl.Series]) -> float:
    """
    Calculate Mean Absolute Error.
    
    Args:
        y_true: True values
        y_pred: Predicted values
        
    Returns:
        MAE score
    """
    if isinstance(y_true, pl.Series):
        y_true = y_true.to_numpy()
    if isinstance(y_pred, pl.Series):
        y_pred = y_pred.to_numpy()
    
    return np.mean(np.abs(y_true - y_pred))


def calculate_smape(y_true: Union[np.ndarray, pl.Series], 
                    y_pred: Union[np.ndarray, pl.Series]) -> float:
    """
    Calculate Symmetric Mean Absolute Percentage Error.
    
    Args:
        y_true: True values
        y_pred: Predicted values
        
    Returns:
        sMAPE score (0-100%)
    """
    if isinstance(y_true, pl.Series):
        y_true = y_true.to_numpy()
    if isinstance(y_pred, pl.Series):
        y_pred = y_pred.to_numpy()
    
    numerator = np.abs(y_true - y_pred)
    denominator = (np.abs(y_true) + np.abs(y_pred)) / 2
    
    # Handle division by zero
    mask = denominator != 0
    smape = np.where(mask, numerator / denominator, 0)
    
    return np.mean(smape) * 100


def calculate_wape(y_true: Union[np.ndarray, pl.Series], 
                   y_pred: Union[np.ndarray, pl.Series]) -> float:
    """
    Calculate Weighted Absolute Percentage Error (PRIMARY METRIC).
    
    Args:
        y_true: True values
        y_pred: Predicted values
        
    Returns:
        WAPE score (0-100%)
    """
    if isinstance(y_true, pl.Series):
        y_true = y_true.to_numpy()
    if isinstance(y_pred, pl.Series):
        y_pred = y_pred.to_numpy()
    
    numerator = np.sum(np.abs(y_true - y_pred))
    denominator = np.sum(np.abs(y_true))
    
    if denominator == 0:
        return 0.0
    
    return (numerator / denominator) * 100


def calculate_rmse(y_true: Union[np.ndarray, pl.Series], 
                   y_pred: Union[np.ndarray, pl.Series]) -> float:
    """
    Calculate Root Mean Squared Error.
    
    Args:
        y_true: True values
        y_pred: Predicted values
        
    Returns:
        RMSE score
    """
    if isinstance(y_true, pl.Series):
        y_true = y_true.to_numpy()
    if isinstance(y_pred, pl.Series):
        y_pred = y_pred.to_numpy()
    
    return np.sqrt(np.mean((y_true - y_pred) ** 2))


def calculate_metrics(y_true: Union[np.ndarray, pl.Series], 
                     y_pred: Union[np.ndarray, pl.Series]) -> Dict[str, float]:
    """
    Calculate all forecasting metrics.
    
    Args:
        y_true: True values
        y_pred: Predicted values
        
    Returns:
        Dictionary with all metrics
    """
    return {
        'mae': calculate_mae(y_true, y_pred),
        'smape': calculate_smape(y_true, y_pred),
        'wape': calculate_wape(y_true, y_pred),
        'rmse': calculate_rmse(y_true, y_pred)
    }


def calculate_metrics_by_group(df: pl.DataFrame, 
                              group_col: str,
                              y_true_col: str,
                              y_pred_col: str) -> pl.DataFrame:
    """
    Calculate metrics grouped by a column (e.g., by zone).
    
    Args:
        df: DataFrame with predictions and actuals
        group_col: Column to group by
        y_true_col: Name of true values column
        y_pred_col: Name of predicted values column
        
    Returns:
        DataFrame with metrics per group
    """
    results = []
    
    for group_value in df[group_col].unique():
        group_df = df.filter(pl.col(group_col) == group_value)
        
        y_true = group_df[y_true_col]
        y_pred = group_df[y_pred_col]
        
        metrics = calculate_metrics(y_true, y_pred)
        metrics[group_col] = group_value
        metrics['n_samples'] = len(group_df)
        
        results.append(metrics)
    
    return pl.DataFrame(results)


if __name__ == "__main__":
    # Test metrics
    y_true = np.array([10, 20, 30, 40, 50])
    y_pred = np.array([12, 18, 32, 38, 52])
    
    metrics = calculate_metrics(y_true, y_pred)
    
    print("Test Metrics:")
    for metric_name, value in metrics.items():
        print(f"  {metric_name.upper()}: {value:.4f}")
