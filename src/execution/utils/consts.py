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
