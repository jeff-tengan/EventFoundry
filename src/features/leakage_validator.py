"""Anti-leakage validation for time series features."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List

from loguru import logger
import numpy as np
import polars as pl


class LeakageValidator:
    """Validate that features do not leak future information."""

    def __init__(
        self,
        target_col: str = "event_count",
        entity_col: str = "entity_id",
        time_col: str = "event_time",
    ):
        """Initialize validator."""
        self.target_col = target_col
        self.entity_col = entity_col
        self.time_col = time_col
        self.validation_results = {}

    def validate_lag_features(self, df: pl.DataFrame, lag_cols: List[str]) -> Dict[str, bool]:
        """Validate that lag features only use past data."""
        logger.info("Validating lag features for temporal leakage...")
        results = {}

        for lag_col in lag_cols:
            try:
                lag_value = int(lag_col.split("_")[1].replace("h", ""))
            except Exception:
                logger.warning(f"Could not extract lag value from {lag_col}")
                continue

            sample_entities = df[self.entity_col].unique().head(5)
            is_valid = True

            for entity_id in sample_entities:
                entity_data = df.filter(pl.col(self.entity_col) == entity_id).sort(self.time_col)
                if len(entity_data) <= lag_value:
                    continue

                for index in range(lag_value, min(lag_value + 10, len(entity_data))):
                    lagged_value = entity_data[lag_col][index]
                    expected_value = entity_data[self.target_col][index - lag_value]

                    if lagged_value is not None and expected_value is not None:
                        if abs(lagged_value - expected_value) > 1e-6:
                            is_valid = False
                            logger.error(
                                f"Leakage detected in {lag_col} for entity {entity_id} at index {index}: "
                                f"lagged={lagged_value}, expected={expected_value}"
                            )
                            break

                if not is_valid:
                    break

            results[lag_col] = is_valid

        if all(results.values()):
            logger.success(f"All {len(lag_cols)} lag features passed validation")
        else:
            failed = [k for k, v in results.items() if not v]
            logger.error(f"Lag feature validation failed for: {failed}")

        self.validation_results["lag_features"] = results
        return results

    def validate_rolling_features(self, df: pl.DataFrame, rolling_cols: List[str]) -> Dict[str, bool]:
        """Validate that rolling features only use past data."""
        logger.info("Validating rolling features for temporal leakage...")
        results = {}

        for rolling_col in rolling_cols:
            try:
                _, raw_window, stat = rolling_col.split("_", 2)
                window_size = int(raw_window.replace("h", ""))
            except Exception:
                logger.warning(f"Could not extract window size from {rolling_col}")
                results[rolling_col] = False
                continue

            sample_entities = df[self.entity_col].unique().head(5)
            is_valid = True

            for entity_id in sample_entities:
                entity_data = df.filter(pl.col(self.entity_col) == entity_id).sort(self.time_col)
                if len(entity_data) <= window_size:
                    continue

                target_values = entity_data[self.target_col].to_list()
                rolling_values = entity_data[rolling_col].to_list()
                first_valid_index = window_size

                for index in range(first_valid_index, min(first_valid_index + 10, len(entity_data))):
                    history = target_values[index - window_size:index]
                    if len(history) < window_size:
                        continue

                    if stat == "mean":
                        expected = float(np.mean(history))
                    elif stat == "std":
                        expected = float(np.std(history, ddof=1))
                    elif stat == "max":
                        expected = float(np.max(history))
                    elif stat == "min":
                        expected = float(np.min(history))
                    else:
                        logger.warning(f"Unsupported rolling statistic in {rolling_col}")
                        is_valid = False
                        break

                    actual = rolling_values[index]
                    if actual is None:
                        is_valid = False
                        logger.error(f"Rolling feature {rolling_col} is null at index {index}")
                        break

                    if abs(float(actual) - expected) > 1e-6:
                        is_valid = False
                        logger.error(
                            f"Leakage or incorrect rolling value in {rolling_col} for entity {entity_id} "
                            f"at index {index}: actual={actual}, expected={expected}"
                        )
                        break

                if not is_valid:
                    break

            results[rolling_col] = is_valid

        if all(results.values()):
            logger.success(f"All {len(rolling_cols)} rolling features passed basic validation")
        else:
            failed = [k for k, v in results.items() if not v]
            logger.warning(f"Rolling feature validation issues: {failed}")

        self.validation_results["rolling_features"] = results
        return results

    def validate_temporal_ordering(self, df: pl.DataFrame) -> bool:
        """Validate that the dataframe is sorted by entity and time."""
        logger.info("Validating temporal ordering...")

        is_sorted = df.select([
            pl.col(self.entity_col),
            pl.col(self.time_col),
        ]).equals(
            df.select([
                pl.col(self.entity_col),
                pl.col(self.time_col),
            ]).sort([self.entity_col, self.time_col])
        )

        if is_sorted:
            logger.success(f"Data is properly sorted by {self.entity_col} and {self.time_col}")
        else:
            logger.error("Data is NOT properly sorted - potential for temporal leakage!")

        self.validation_results["temporal_ordering"] = is_sorted
        return is_sorted

    def validate_train_test_split(self, train_df: pl.DataFrame, test_df: pl.DataFrame) -> bool:
        """Validate that test data comes after train data."""
        logger.info("Validating train/test temporal split...")
        train_max = train_df[self.time_col].max()
        test_min = test_df[self.time_col].min()
        is_valid = test_min > train_max

        if is_valid:
            logger.success(f"Valid split: train ends at {train_max}, test starts at {test_min}")
        else:
            logger.error(f"TEMPORAL LEAKAGE: train ends at {train_max}, test starts at {test_min}")

        self.validation_results["train_test_split"] = is_valid
        return is_valid

    def run_all_validations(
        self,
        df: pl.DataFrame,
        lag_cols: List[str] = None,
        rolling_cols: List[str] = None,
    ) -> Dict[str, Any]:
        """Run all leakage validation tests."""
        logger.info("Running comprehensive leakage validation...")

        self.validate_temporal_ordering(df)

        if lag_cols:
            self.validate_lag_features(df, lag_cols)
        if rolling_cols:
            self.validate_rolling_features(df, rolling_cols)

        all_passed = all(
            value if isinstance(value, bool) else all(value.values())
            for value in self.validation_results.values()
        )
        summary = {
            "all_validations_passed": all_passed,
            "detailed_results": self.validation_results,
        }

        if all_passed:
            logger.success("All leakage validation tests passed")
        else:
            logger.error("Some leakage validation tests failed")

        return summary

    def generate_report(self, output_path: Path = None) -> str:
        """Generate a markdown report of validation results."""
        report_lines = [
            "# Anti-Leakage Validation Report",
            "",
            "## Summary",
            "",
        ]

        all_passed = all(
            value if isinstance(value, bool) else all(value.values())
            for value in self.validation_results.values()
        )

        if all_passed:
            report_lines.append("PASS: all validation tests passed.")
        else:
            report_lines.append("FAIL: at least one validation test failed.")

        report_lines.extend([
            "",
            "## Detailed Results",
            "",
        ])

        for test_name, results in self.validation_results.items():
            report_lines.append(f"### {test_name.replace('_', ' ').title()}")
            report_lines.append("")

            if isinstance(results, bool):
                status = "PASS" if results else "FAIL"
                report_lines.append(f"Status: {status}")
            elif isinstance(results, dict):
                passed = sum(1 for value in results.values() if value)
                total = len(results)
                report_lines.append(f"Passed: {passed}/{total}")
                report_lines.append("")

                for feature, passed in results.items():
                    status = "PASS" if passed else "FAIL"
                    report_lines.append(f"- {status}: `{feature}`")

            report_lines.append("")

        report = "\n".join(report_lines)

        if output_path:
            output_path.parent.mkdir(parents=True, exist_ok=True)
            with open(output_path, "w", encoding="utf-8") as f:
                f.write(report)
            logger.info(f"Validation report saved to: {output_path}")

        return report


if __name__ == "__main__":
    from src.utils.logger import setup_logging

    setup_logging()
    print("LeakageValidator module loaded successfully")
