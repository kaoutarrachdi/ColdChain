"""Fonctions de suivi d'état par véhicule compatibles Spark 3.5.1.

L'état est calculé dans `foreachBatch` à partir du batch courant + des états
persistés dans le Gold Hudi, évitant ainsi une ancienne API `mapGroupsWithState`
peu compatible avec le stockage Hudi.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, lit
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common.config import INCIDENT_STATE_PATH
from pyspark.errors import AnalysisException


SILVER_PATH = "s3a://silver/silver_mesures/"
INCIDENT_STATE_PATH = "s3a://gold/incident_state/"


def load_last_states(spark: SparkSession) -> DataFrame:
    empty = spark.createDataFrame([], "id_vehicule string, temp_start timestamp, temp_count long, door_start timestamp, door_count long, grp_start timestamp, grp_count long, last_ts timestamp, updated_ts timestamp")
    try:
        path = spark._jvm.org.apache.hadoop.fs.Path(INCIDENT_STATE_PATH)
        fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
        if not fs.exists(path):
            print("[state] INFO: incident_state table absent, starting with empty state")
            return empty
        if not fs.exists(spark._jvm.org.apache.hadoop.fs.Path(INCIDENT_STATE_PATH + "/.hoodie")):
            print("[state] INFO: incident_state path exists but Hudi metadata absent, starting with empty state")
            return empty
        return spark.read.format("hudi").load(INCIDENT_STATE_PATH)
    except AnalysisException:
        print("[state] INFO: incident_state table cannot be opened at first load, starting with empty state")
        return empty
    except Exception:
        import traceback
        traceback.print_exc()
        print("[state] ERROR: real Hudi state read failure", file=sys.stderr)
        raise


def merge_vehicle_states(spark: SparkSession, valid_batch: DataFrame) -> DataFrame:
    """Combine les mesures du batch avec leur dernier état connu.

    Cette fonction constitue l'interface avec `foreachBatch` et peut être
    remplacée par un état Spark natif si le volume le requiert.
    """
    previous = load_last_states(spark)
    batch = valid_batch.dropDuplicates(["msg_id"])
    return batch.join(previous, "id_vehicule", "left")
