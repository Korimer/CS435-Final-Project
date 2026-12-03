from functools import reduce
from typing import override, Callable

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame, SparkSession

from ..skeleton.spark_step import SparkStep
from ..skeleton.step_definition import StepDefinition
from ..utils import consts, storage
from ..utils.grid import GridSpec

from .s1_importing_data import ImportDataStep

# Important Properties:
#   grid:    the GridSpec used
#   crashes: crash rows inside Colorado, with CELL_ROW/CELL_COL/CELL_ID, PERIOD, IS_HIGH_SEVERITY
#   osm:     OSM points inside Colorado, with CELL_ROW/CELL_COL/CELL_ID
#   counts:  one row per (CELL_ID, PERIOD): CRASHES, HIGH_SEVERITY_CRASHES (0 if none),
#            OSM_POINTS, OSM_SIGNALS, cell center lat/lon


class SplitMapStep(SparkStep):
    def __init__(self, grid: GridSpec, period: str,
                 crashes: DataFrame, osm: DataFrame, counts: DataFrame) -> None:
        self.grid = grid
        self.period = period
        self.crashes = crashes
        self.osm = osm
        self.counts = counts

    @staticmethod
    def period_start(date: Column, period: str) -> Column:
        """Map a timestamp/date to the first day of its week / half-month / month."""
        d = F.to_date(date)
        if period == "month":
            return F.trunc(d, "month")
        if period == "half_month":  # days 1-15 -> the 1st, days 16+ -> the 16th
            first = F.trunc(d, "month")
            return F.when(F.dayofmonth(d) <= 15, first).otherwise(F.date_add(first, 15))
        if period == "week":        # Monday-start weeks
            return F.date_trunc("week", d).cast("date")
        raise ValueError(f"Unknown period '{period}' (use week, half_month, or month)")

    @staticmethod
    def _assign_cells(df: DataFrame, grid: GridSpec, lat: str, lon: str) -> DataFrame:
        return (
            df.where(grid.in_bounds(lat, lon))  # drops NULL and out-of-state coordinates
              .withColumn("CELL_ROW", grid.row(lat))
              .withColumn("CELL_COL", grid.col(lon))
              .withColumn("CELL_ID", grid.cell_id("CELL_ROW", "CELL_COL"))
        )

    @staticmethod
    @override
    def run(log: Callable[[str], None], prevStep: ImportDataStep, spark: SparkSession | None = None):
        spark = spark or SparkSession.builder.getOrCreate()
        grid = GridSpec()
        period = consts.TIME_PERIOD
        log(f"Grid: {grid.cell_km:g} km cells, {grid.n_rows} rows x {grid.n_cols} cols "
            f"({grid.n_rows * grid.n_cols} cells total), period={period}")

        # ---- 1. Assign every crash / OSM point to a cell ----
        high = reduce(lambda a, b: a + b,
                      [F.coalesce(F.col(c), F.lit(0)) for c in consts.HIGH_SEVERITY_COLS])
        crashes = (
            SplitMapStep._assign_cells(prevStep.crashes, grid, "LATITUDE", "LONGITUDE")
            .withColumn("IS_HIGH_SEVERITY", (high > 0).cast("int"))
            .withColumn("PERIOD", SplitMapStep.period_start(F.col("DATE"), period))
            .cache()
        )
        osm = SplitMapStep._assign_cells(prevStep.osm, grid, "LAT", "LON").cache()

        n_all, n_cell = prevStep.crashes.count(), crashes.count()
        n_dated = crashes.where(F.col("PERIOD").isNotNull()).count()
        log(f"Crashes: {n_all} total, {n_all - n_cell} dropped (missing/out-of-state coords), "
            f"{n_cell - n_dated} more dropped (no DATE), {n_dated} kept")

        # ---- 2. Count crashes per (cell, period) ----
        sparse = (
            crashes.where(F.col("PERIOD").isNotNull())
            .groupBy("CELL_ID", "PERIOD")
            .agg(F.count("*").alias("CRASHES"),
                 F.sum("IS_HIGH_SEVERITY").alias("HIGH_SEVERITY_CRASHES"))
        )

        # ---- 3. Densify: one row for every (cell, period), zeros included ----
        # Only "active" cells (any crash or any OSM point) are kept; empty wilderness is skipped.
        cell_cols = ["CELL_ID", "CELL_ROW", "CELL_COL"]
        cells = crashes.select(*cell_cols).union(osm.select(*cell_cols)).distinct()

        periods = (
            prevStep.crashes.where(F.col("DATE").isNotNull())
            .agg(F.min(F.to_date("DATE")).alias("lo"), F.max(F.to_date("DATE")).alias("hi"))
            .select(F.explode(F.sequence("lo", "hi", F.expr("interval 1 day"))).alias("D"))
            .select(SplitMapStep.period_start(F.col("D"), period).alias("PERIOD"))
            .distinct()
        )

        osm_by_cell = osm.groupBy("CELL_ID").agg(
            F.count("*").alias("OSM_POINTS"),
            F.sum(F.when(F.col("HIGHWAY") == "traffic_signals", 1).otherwise(0)).alias("OSM_SIGNALS"),
        )

        dense = (
            cells.crossJoin(periods)
            .join(sparse, ["CELL_ID", "PERIOD"], "left")
            .join(osm_by_cell, "CELL_ID", "left")
            .fillna(0, subset=["CRASHES", "HIGH_SEVERITY_CRASHES", "OSM_POINTS", "OSM_SIGNALS"])
            .withColumn("CENTER_LAT", grid.center_lat("CELL_ROW"))
            .withColumn("CENTER_LON", grid.center_lon("CELL_COL"))
            .repartition(consts.PARTITIONCOUNT, "CELL_ID")
        )
        counts = storage.get_or_save_df(dense, f"cell_counts_{grid.label}_{period}").cache()

        # ---- 4. Sanity checks ----
        n_rows = counts.count()
        n_keys = counts.select("CELL_ID", "PERIOD").distinct().count()
        totals = counts.agg(F.sum("CRASHES").alias("c"), F.sum("HIGH_SEVERITY_CRASHES").alias("h")).first()
        log(f"Cell-period rows: {n_rows} ({cells.count()} active cells x {periods.count()} periods); "
            f"unique keys: {n_keys}")
        log(f"Crashes counted: {totals.c} (expected {n_dated}); high severity: {totals.h}")
        span = counts.agg(F.min("PERIOD").alias("lo"), F.max("PERIOD").alias("hi")).first()
        log(f"Period range: {span.lo} to {span.hi} (first/last period may be partial)")

        return SplitMapStep(grid, period, crashes, osm, counts)


definition = StepDefinition(
    name="Step 2",
    desc="Split map to grid",
    coreClass=SplitMapStep
)
