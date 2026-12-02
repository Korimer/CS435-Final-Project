# Important Properties:
#   osm: Dataframe with columns: LON, LAT, PROPS, HIGHWAY, TRAFFIC_SIGNALS, AMENITY, NAME
#   crashes: Dataframe with columns: SYSTEM, RTE, SEC, MP, DATE, TIME, SEVERITY, INJURY_00, INJURY_01, INJURY_02, INJURY_03, INJURY_04, AGENCYNAME, LOCATION, ROAD_DESC, VEHICLES, CONTOUR, CONDITION, LIGHTING, WEATHER, LIMIT1, LIMIT2, LIMIT3, RAMP, REGION, RUCODE, EVENT_1, EVENT_2, EVENT_3, MHE, ACCTYPE, DIR_1, VEHICLE_1, DRIVER_1, FACTOR_1, SPEED_1, VEH_MOVE_1, AGE_1, SEX_1, STATE_1, BELT_1, DIR_2, VEHICLE_2, DRIVER_2, FACTOR_2, SPEED_2, VEH_MOVE_2, AGE_2, SEX_2, STATE_2, BELT_2, DIR_3, VEHICLE_3, DRIVER_3, FACTOR_3, SPEED_3, VEH_MOVE_3, AGE_3, SEX_3, STATE_3, BELT_3, WAN_TYPE, LOC_01, LINK, LOC_02, HAZMAT_1, HAZMAT_2, HAZMAT_3, VIOLCODE_1, VIOLCODE_2, VIOLCODE_3, CYCPROT_1, CYCPROT_2, CYCPROT_3, DRVINJ_1, DRVINJ_2, DRVINJ_3, DUI_1, DUI_2, DUI_3, CITY, COUNTY, LATITUDE, LONGITUDE, SOURCE_FILE, FILE_YEAR, CUID, CITY_STREET, AGENCY_ID, FOURTH_HE, APPROACH_OVERTAKING_TURN, WILD_ANIMAL, NUMBER_KILLED, NUMBER_INJURED, SECONDARY_CRASH, CONSTRUCTION_ZONE, SCHOOL_ZONE, ROAD_CONTOUR_CURVES, ROAD_CONTOUR_GRADE, WEATHER_CONDITION_2, LANE_POSITION, TU_1_SPECIAL_FUNCTION, TU_2_SPECIAL_FUNCTION, TU_1_AUTONOMOUS_VEHICLE, TU_2_AUTONOMOUS_VEHICLE, TU_1_HIT_AND_RUN, TU_2_HIT_AND_RUN, TU_1_SPEED, TU_2_SPEED, TU_1_DRIVER_ACTION, TU_2_DRIVER_ACTION, TU_1_SAFETY_SYSTEM_AVAILABLE, TU_2_SAFETY_SYSTEM_AVAILABLE, TU_1_SAFETY_HELMET, TU_2_SAFETY_HELMET, TU_1_ALCOHOL_SUSPECTED, TU_2_ALCOHOL_SUSPECTED, TU_1_MARIJUANA_SUSPECTED, TU_2_MARIJUANA_SUSPECTED, TU_1_OTHER_DRUGS_SUSPECTED, TU_2_OTHER_DRUGS_SUSPECTED, TU_1_NM_DIRECTION, TU_2_NM_DIRECTION, TU_1_NM_MOVEMENT, TU_2_NM_MOVEMENT, TU_1_NM_FACILITY_AVAILABLE, TU_2_NM_FACILITY_AVAILABLE, TU_1_NM_LOCATION, TU_2_NM_LOCATION, TU_1_NM_TYPE, TU_2_NM_TYPE, TU_1_NM_AGE, TU_2_NM_AGE, TU_1_NM_SEX, TU_2_NM_SEX, TU_1_NM_ACTION, TU_2_NM_ACTION, TU_1_NM_HUMAN_CONTRIBUTING_FACTOR, TU_2_NM_HUMAN_CONTRIBUTING_FACTOR, TU_1_NM_SAFETY_HELMET, TU_2_NM_SAFETY_HELMET, TU_1_NM_ALCOHOL_SUSPECTED, TU_2_NM_ALCOHOL_SUSPECTED, TU_1_NM_MARIJUANA_SUSPECTED, TU_2_NM_MARIJUANA_SUSPECTED, TU_1_NM_OTHER_DRUGS_SUSPECTED, TU_2_NM_OTHER_DRUGS_SUSPECTED, RECORD_STATUS, PROCESSING_STATUS, LAST_UPDATED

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
