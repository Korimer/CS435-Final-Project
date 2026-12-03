from __future__ import annotations

import math
from dataclasses import dataclass

import pyspark.sql.functions as F
from pyspark.sql import Column

from . import consts

KM_PER_DEG_LAT = 111.32


CO_LAT_MIN, CO_LAT_MAX = 36.99, 41.01
CO_LON_MIN, CO_LON_MAX = -109.06, -102.03

GRID_CELL_KM = 5.0

@dataclass(frozen=True)
class GridSpec:
    """Regular lat/lon grid of roughly square cells; lon_step is sized at the box's mid-latitude."""
    cell_km: float = GRID_CELL_KM
    lat_min: float = CO_LAT_MIN
    lat_max: float = CO_LAT_MAX
    lon_min: float = CO_LON_MIN
    lon_max: float = CO_LON_MAX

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

    def in_bounds(self, lat: str, lon: str) -> Column:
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
