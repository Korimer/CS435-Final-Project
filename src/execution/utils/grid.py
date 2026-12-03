from __future__ import annotations

import math
from dataclasses import dataclass

import pyspark.sql.functions as F
from pyspark.sql import Column

from . import consts

KM_PER_DEG_LAT = 111.32


@dataclass(frozen=True)
class GridSpec:
    """A regular lat/lon grid over Colorado with roughly square `cell_km` x `cell_km` cells.

    Cell (row, col) covers latitudes  [lat_min + row*lat_step, lat_min + (row+1)*lat_step)
    and longitudes                    [lon_min + col*lon_step, lon_min + (col+1)*lon_step).
    Longitude degrees shrink with latitude, so lon_step is sized at the box's mid-latitude;
    cells end up within a few percent of square anywhere in Colorado.
    """
    cell_km: float = consts.GRID_CELL_KM
    lat_min: float = consts.CO_LAT_MIN
    lat_max: float = consts.CO_LAT_MAX
    lon_min: float = consts.CO_LON_MIN
    lon_max: float = consts.CO_LON_MAX

    @property
    def lat_step(self) -> float:
        return self.cell_km / KM_PER_DEG_LAT

    @property
    def lon_step(self) -> float:
        mid = (self.lat_min + self.lat_max) / 2
        return self.cell_km / (KM_PER_DEG_LAT * math.cos(math.radians(mid)))

    @property
    def n_rows(self) -> int:
        return math.ceil((self.lat_max - self.lat_min) / self.lat_step)

    @property
    def n_cols(self) -> int:
        return math.ceil((self.lon_max - self.lon_min) / self.lon_step)

    @property
    def label(self) -> str:
        return f"{self.cell_km:g}km"

    # ---- Spark column expressions (take column names) ----
    def in_bounds(self, lat: str, lon: str) -> Column:
        """False/NULL for missing or out-of-state coordinates."""
        la, lo = F.col(lat), F.col(lon)
        return (la >= self.lat_min) & (la < self.lat_max) & (lo >= self.lon_min) & (lo < self.lon_max)

    def row(self, lat: str) -> Column:
        return F.floor((F.col(lat) - F.lit(self.lat_min)) / F.lit(self.lat_step)).cast("int")

    def col(self, lon: str) -> Column:
        return F.floor((F.col(lon) - F.lit(self.lon_min)) / F.lit(self.lon_step)).cast("int")

    def cell_id(self, row: str, col: str) -> Column:
        return F.col(row).cast("long") * F.lit(self.n_cols) + F.col(col)

    def center_lat(self, row: str) -> Column:
        return F.lit(self.lat_min) + (F.col(row) + F.lit(0.5)) * F.lit(self.lat_step)

    def center_lon(self, col: str) -> Column:
        return F.lit(self.lon_min) + (F.col(col) + F.lit(0.5)) * F.lit(self.lon_step)
