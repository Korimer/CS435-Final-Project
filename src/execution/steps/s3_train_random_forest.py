from datetime import date, timedelta
from typing import override, Callable

import pyspark.sql.functions as F
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.sql import DataFrame

from ..skeleton.spark_step import SparkStep
from ..skeleton.step_definition import StepDefinition
from ..utils import consts

from .s2_split_map_to_grid import SplitMapStep

# Important Properties:
#   model:       fitted PipelineModel (VectorAssembler + RandomForestRegressor)
#   train:       rows from the earlier periods
#   validation:  rows from the most recent periods, never seen in training
#   predictions: validation rows plus PREDICTED_<target>
#   metrics:     {"rmse","mae","r2"} of the forest, and the same for a predict-the-train-mean baseline

EPOCH = "1970-01-01"

TARGET_COL = "CRASHES"
FEATURE_COLS = ["CENTER_LAT", "CENTER_LON", "OSM_POINTS", "OSM_SIGNALS", "MONTH", "DAY_OF_YEAR"]
VALIDATION_FRACTION = 0.2
DROP_LAST_PERIOD = True
RF_NUM_TREES = 100
RF_MAX_DEPTH = 12
RF_MAX_BINS = 64

class TrainForestStep(SparkStep):
    def __init__(self, model: PipelineModel, train: DataFrame, validation: DataFrame,
                 predictions: DataFrame, metrics: dict[str, dict[str, float]]) -> None:
        self.model = model
        self.train = train
        self.validation = validation
        self.predictions = predictions
        self.metrics = metrics

    @staticmethod
    def add_time_features(df: DataFrame) -> DataFrame:
        return (df.withColumn("MONTH", F.month("PERIOD"))
                  .withColumn("DAY_OF_YEAR", F.dayofyear("PERIOD")))

    @staticmethod
    def split_by_time(df: DataFrame, validation_fraction: float) -> tuple[DataFrame, DataFrame, date]:
        day = F.datediff(F.col("PERIOD"), F.lit(EPOCH))
        periods = df.select(day.alias("D")).distinct()
        cutoff_day = int(periods.approxQuantile("D", [1.0 - validation_fraction], 0.0)[0])
        train = df.where(day < cutoff_day)
        validation = df.where(day >= cutoff_day)
        return train, validation, date.fromisoformat(EPOCH) + timedelta(days=cutoff_day)

    @staticmethod
    def evaluate(df: DataFrame, label: str, prediction: str) -> dict[str, float]:
        return {
            m: RegressionEvaluator(labelCol=label, predictionCol=prediction, metricName=m).evaluate(df)
            for m in ("rmse", "mae", "r2")
        }

    @staticmethod
    @override
    def run(log: Callable[[str], None], prevStep: SplitMapStep):
        target = TARGET_COL
        prediction = f"PREDICTED_{target}"

        counts = prevStep.counts
        if DROP_LAST_PERIOD:
            last = counts.agg(F.max("PERIOD")).first()[0]
            counts = counts.where(F.col("PERIOD") < F.lit(last))
            log(f"Dropped the newest period ({last}), which is likely partial")

        data = TrainForestStep.add_time_features(counts)
        train, validation, cutoff = TrainForestStep.split_by_time(data, VALIDATION_FRACTION)
        train, validation = train.cache(), validation.cache()
        log(f"Time split at {cutoff}: {train.count()} train rows, {validation.count()} validation rows")

        assembler = VectorAssembler(inputCols=FEATURE_COLS, outputCol="features")
        forest = RandomForestRegressor(
            featuresCol="features", labelCol=target, predictionCol=prediction,
            numTrees=RF_NUM_TREES, maxDepth=RF_MAX_DEPTH,
            maxBins=RF_MAX_BINS, seed=consts.SEED,
        )
        model = Pipeline(stages=[assembler, forest]).fit(train)

        importances = model.stages[-1].featureImportances.toArray()
        ranked = sorted(zip(FEATURE_COLS, importances), key=lambda p: -p[1])
        log("Feature importances: " + ", ".join(f"{n}={v:.3f}" for n, v in ranked))

        predictions = model.transform(validation).cache()
        forest_metrics = TrainForestStep.evaluate(predictions, target, prediction)

        mean = train.agg(F.avg(target)).first()[0]
        baseline = TrainForestStep.evaluate(
            predictions.withColumn("BASELINE", F.lit(float(mean))), target, "BASELINE")

        log(f"Forest   (target={target}): " + ", ".join(f"{k}={v:.4f}" for k, v in forest_metrics.items()))
        log(f"Baseline (train mean {mean:.4f}): " + ", ".join(f"{k}={v:.4f}" for k, v in baseline.items()))

        return TrainForestStep(model, train, validation, predictions,
                               {"forest": forest_metrics, "baseline": baseline})


definition = StepDefinition(
    name="Step 3",
    desc="Train random forest",
    coreClass=TrainForestStep
)
