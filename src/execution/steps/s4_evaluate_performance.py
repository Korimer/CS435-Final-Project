from typing import override, Callable

import pyspark.sql.functions as F

from ..skeleton.spark_step import SparkStep
from ..skeleton.step_definition import StepDefinition

from .s3_train_random_forest import TrainForestStep


class EvaluatePerformanceStep(SparkStep):
    def __init__(self) -> None:
        self.signs: dict[str, str]

    @staticmethod
    @override
    def run(log: Callable[[str], None], prevStep: TrainForestStep):

        predictions = prevStep.predictions

        # Calculate prediction errors
        results = predictions.withColumn(
            "ERROR", F.col("PREDICTED_CRASHES") - F.col("CRASHES")
        )

        results = results.withColumn(
            "ABS_ERROR", F.abs(F.col("ERROR"))
        )

        # Compare Random Forest against the baseline
        forest_mae = prevStep.metrics["forest"]["mae"]
        baseline_mae = prevStep.metrics["baseline"]["mae"]

        if baseline_mae > 0:
            improvement = (
                (baseline_mae - forest_mae) / baseline_mae
            ) * 100

            log(f"MAE improvement over baseline: {improvement:.2f}%")

        # Evaluate performance by month
        monthly = results.groupBy("MONTH").agg(
            F.count("*").alias("ROWS"),
            F.sum("CRASHES").alias("ACTUAL"),
            F.sum("PREDICTED_CRASHES").alias("PREDICTED"),
            F.avg("ABS_ERROR").alias("MAE")
        ).orderBy("MONTH")

        log("Monthly performance:")

        for row in monthly.collect():
            log(
                f"Month {row.MONTH}: "
                f"Rows={row.ROWS}, "
                f"Actual={row.ACTUAL}, "
                f"Predicted={row.PREDICTED:.2f}, "
                f"MAE={row.MAE:.4f}"
            )

        # Separate predictions by season
        seasonal = results.withColumn(
            "SEASON",
            F.when(F.col("MONTH").isin(12, 1, 2), "Winter")
            .when(F.col("MONTH").isin(3, 4, 5), "Spring")
            .when(F.col("MONTH").isin(6, 7, 8), "Summer")
            .otherwise("Fall")
        )

        seasonal = seasonal.groupBy("SEASON").agg(
            F.count("*").alias("ROWS"),
            F.sum("CRASHES").alias("ACTUAL"),
            F.sum("PREDICTED_CRASHES").alias("PREDICTED"),
            F.avg("ABS_ERROR").alias("MAE"),
            F.avg("ERROR").alias("BIAS")
        ).orderBy("SEASON")

        log("Seasonal performance:")

        for row in seasonal.collect():
            log(
                f"{row.SEASON}: "
                f"Rows={row.ROWS}, "
                f"Actual={row.ACTUAL}, "
                f"Predicted={row.PREDICTED:.2f}, "
                f"MAE={row.MAE:.4f}, "
                f"Bias={row.BIAS:.4f}"
            )

        return EvaluatePerformanceStep()


definition = StepDefinition(
    name="Step 4",
    desc="Evaluate Performance of Random Forest",
    coreClass=EvaluatePerformanceStep
)