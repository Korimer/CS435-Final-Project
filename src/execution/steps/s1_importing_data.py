# Important Properties:
#   crashes: Dataframe with columns: 
#

import re
from functools import reduce
from typing import override, Callable
from pyspark.errors import AnalysisException

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import MapType, StringType, StructField, StructType

from ..skeleton.spark_step import SparkStep
from ..skeleton.step_definition import StepDefinition
from ..utils import consts

from .s0_spark_init import SparkInitStep

# Every csv has slightly differing column headers/formats, annoyingly enough.
# Need to compile a list of what is what so we can standardize each.
DATE_FORMATS = [
    "d MMM yyyy HH:mm:ss Z",
    "M/d/yyyy h:mm:ss a",
    "M/d/yyyy H:mm",
    "M/d/yyyy",
    "yyyy-MM-dd HH:mm:ss",
    "yyyy-MM-dd",
]

RENAMES = {
"SYSTEM_CODE": "SYSTEM", "RD_NUMBER": "RTE", "RD_SECTION": "SEC",
"CRASH_DATE": "DATE", "CRASH_TIME": "TIME",
"LOCATION_1": "LOC_01", "LOCATION_2": "LOC_02",
"ROAD_DESCRIPTION": "ROAD_DESC",
"FIRST_HE": "EVENT_1", "SECOND_HE": "EVENT_2", "THIRD_HE": "EVENT_3",
"CRASH_TYPE": "ACCTYPE", "TOTAL_VEHICLES": "VEHICLES",
"ROAD_CONDITION": "CONDITION", "LIGHTING_CONDITIONS": "LIGHTING",
"WEATHER_CONDITION": "WEATHER",
"TU_1_SPEED_LIMIT": "LIMIT1", "TU_2_SPEED_LIMIT": "LIMIT2",
**{
    f"TU_{n}_{new}": f"{old}_{n}"
    for n in (1, 2)
    for new, old in {
        "DIRECTION": "DIR", "TYPE": "VEHICLE",
        "HUMAN_CONTRIBUTING_FACTOR": "FACTOR",
        "ESTIMATED_SPEED": "SPEED", "MOVEMENT": "VEH_MOVE",
        "AGE": "AGE", "SEX": "SEX",
        "SAFETY_RESTRAINT_USE": "BELT",
    }.items()
},
}

FEATURE_SCHEMA = StructType([
    StructField("geometry", StructType([StructField("type", StringType())])),
    StructField("properties", MapType(StringType(), StringType())),
])

class ImportDataStep(SparkStep):
    INT_COLS = [
        "INJURY_00", "INJURY_01", "INJURY_02", "INJURY_03",
        "INJURY_04", "VEHICLES", "AGE_1", "AGE_2",
    ]
    DOUBLE_COLS = ["LATITUDE", "LONGITUDE"]

    def __init__(self, crashes: DataFrame, osm: DataFrame) -> None:
        self.crashes: DataFrame = crashes
        self.osm: DataFrame = osm

    @staticmethod
    def _parse(spark: SparkSession, log: Callable[[str], None]) -> list[DataFrame]:
        frames = []
        for path in consts.ALL_CRASH_CSVS:
            name = path.rsplit("/", 1)[-1]
            try:
                df = (
                    spark.read
                    .options(header=True, quote='"', escape='"')
                    .csv(path)
                )
            except AnalysisException:  # file doesn't exist (e.g. 2026 not published yet)
                log(f"Skipping missing file: {name}")
                continue

            df = (
                df.withColumn("SOURCE_FILE", F.lit(name))
                  .withColumn("FILE_YEAR", F.lit(int(re.search(r"\d{4}", name).group())))
            )
            log(f"{name} headers: {', '.join(df.columns)}")
            frames.append(df)

        if not frames:
            raise FileNotFoundError(f"No crash CSVs found in {consts.CRASH_CSV_DIR}")
        return frames

    @staticmethod
    def _normalize(frames: list[DataFrame]) -> DataFrame:
        def rename(df: DataFrame) -> DataFrame:
            cols = [re.sub(r"[^0-9A-Za-z]+", "_", c.strip()).strip("_").upper() for c in df.columns]
            return df.toDF(*[RENAMES.get(c, c) for c in cols])

        df = reduce(
            lambda a, b: a.unionByName(b, allowMissingColumns=True),
            [rename(f) for f in frames],
        )
        return df.select(
            *[F.when(F.trim(F.col(c)) == "", None).otherwise(F.col(c)).alias(c)
              for c in df.columns]
        )

    @staticmethod
    def _format(df: DataFrame) -> DataFrame:
        cleaned = F.regexp_replace(F.trim(F.col("DATE")), r"\s*\(.*\)$", "")
        df = df.withColumn(
            "DATE",
            F.coalesce(*[F.try_to_timestamp(cleaned, F.lit(f)) for f in DATE_FORMATS]),
        )
        for c in ImportDataStep.INT_COLS:
            df = df.withColumn(c, F.col(c).try_cast("double").try_cast("int"))
        for c in ImportDataStep.DOUBLE_COLS:
            df = df.withColumn(c, F.col(c).try_cast("double"))
        for c in ("LATITUDE", "LONGITUDE"):
            df = df.withColumn(c, F.when(F.col(c) == 0.0, None).otherwise(F.col(c)))
        return df

    @staticmethod
    def _load_osm(spark: SparkSession) -> DataFrame:
        features = (
            spark.read.text(consts.OPENSTREETMAP_FILE)
            .select(F.trim("value").alias("json"))
            .where(F.col("json").startswith('{"type":"Feature"'))
            .withColumn("json", F.regexp_replace("json", r",\s*$", ""))
            .withColumn("f", F.from_json("json", FEATURE_SCHEMA))
        )
        return (
            features
            .where(F.col("f.geometry.type") == "Point")
            .select(
                F.get_json_object("json", "$.geometry.coordinates[0]").cast("double").alias("LON"),
                F.get_json_object("json", "$.geometry.coordinates[1]").cast("double").alias("LAT"),
                F.col("f.properties").alias("PROPS"),
                F.col("f.properties")["highway"].alias("HIGHWAY"),
                F.col("f.properties")["traffic_signals"].alias("TRAFFIC_SIGNALS"),
                F.col("f.properties")["amenity"].alias("AMENITY"),
                F.col("f.properties")["name"].alias("NAME"),
            )
        )

    @staticmethod
    @override
    def run(log: Callable[[str], None], prevStep: SparkInitStep):
        spark = prevStep.spark

        log(f"Importing crash CSVs from {consts.CRASH_CSV_DIR}")
        frames = ImportDataStep._parse(spark, log)
        crashes = ImportDataStep._format(ImportDataStep._normalize(frames)).cache()
        log(f"Crash rows: {crashes.count()}")
        log(f"Crash headers (normalized): {', '.join(crashes.columns)}")

        null_dates = (
            crashes.groupBy("FILE_YEAR")
            .agg(F.count("*").alias("n"), F.sum(F.col("DATE").isNull().cast("int")).alias("null_dates"))
            .orderBy("FILE_YEAR")
            .collect()
        )
        for r in null_dates:
            log(f"{r.FILE_YEAR}: rows={r.n}, null DATE={r.null_dates}")

        log(f"Importing OSM features from {consts.OPENSTREETMAP_FILE}")
        osm = ImportDataStep._load_osm(spark).cache()
        log(f"OSM rows: {osm.count()}")
        log(f"OSM headers: {', '.join(osm.columns)}")

        return ImportDataStep(crashes, osm)


definition = StepDefinition(
    name="Step 1",
    desc="Import data",
    coreClass=ImportDataStep
)
