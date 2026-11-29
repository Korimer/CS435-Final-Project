from typing import override, Callable

from pyspark import SparkContext
from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F

from ..skeleton.spark_step import SparkStep
from ..skeleton.step_definition import StepDefinition

from ..utils import consts

class SparkInitStep(SparkStep):
    def __init__(self, spark: SparkSession, rawData: DataFrame) -> None:
        self.signs: dict[str,str]
        self.spark: SparkSession = spark
        self.rawData: DataFrame = rawData

    @staticmethod
    @override
    def run(log: Callable[[str],None],):
        spark = SparkSession.builder.getOrCreate()
        rawData = (spark.read
            .text(f"{consts.DATA_SOURCE}/*/*", wholetext=True)
        .withColumn("path", F.input_file_name())
               )
        log("Beginning spark init")
        return SparkInitStep(spark, rawData)

definition = StepDefinition(
    name="Step 0",
    desc="Spark init",
    coreClass=SparkInitStep
)

