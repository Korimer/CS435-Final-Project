PARTITIONCOUNT = 16
SEED=42

PROJECTFOLDER = "/finalProj"
CHECKPOINT_SOURCE = f"{PROJECTFOLDER}/checkpoint"
DATA_SOURCE = f"{PROJECTFOLDER}/in"

OPENSTREETMAP_FILE = f"{DATA_SOURCE}/osm/osm.geojson"
CRASH_CSV_DIR = f"{DATA_SOURCE}/crashes"
ALL_CRASH_CSVS = [
        f"{CRASH_CSV_DIR}/crashes{year}.csv"
        for year in range(2016,2027)
        ]

# ---- Step 2: grid ----
GRID_CELL_KM = 5.0            # side length of each grid cell, in km (tune this in week 15)
TIME_PERIOD = "month"         # "week" | "half_month" | "month"

# Colorado bounding box (slightly padded). Crashes outside it are treated as bad coordinates.
CO_LAT_MIN, CO_LAT_MAX = 36.99, 41.01
CO_LON_MIN, CO_LON_MAX = -109.06, -102.03

# Injury columns that make a crash "high severity". Verify against CDOT's data dictionary.
HIGH_SEVERITY_COLS = ["INJURY_03", "INJURY_04"]
