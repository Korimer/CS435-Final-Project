from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.utils import AnalysisException

from . import consts


def _path(name: str) -> str:
    return f"{consts.CHECKPOINT_SOURCE.rstrip('/')}/{name}"


def df_exists_in_hdfs(name: str) -> bool:
    """True if a completed parquet save named `name` exists (checks for the _SUCCESS marker)."""
    spark = SparkSession.builder.getOrCreate()
    try:
        _ = spark.read.text(f"{_path(name)}/_SUCCESS")
        return True
    except AnalysisException:
        return False


def get_or_save_df(df: DataFrame, name: str) -> DataFrame:
    """Load the DataFrame saved as `name` if it exists; otherwise save `df` under that name, then load and return it."""
    spark = SparkSession.builder.getOrCreate()
    if not df_exists_in_hdfs(name):
        df.write.mode("overwrite").parquet(_path(name))
    return spark.read.parquet(_path(name))
