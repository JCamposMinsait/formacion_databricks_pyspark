"""Funciones de limpieza de la telemetría. Reciben un DataFrame y devuelven otro, así que se pueden probar."""
from pyspark.sql import DataFrame, functions as F


def limpiar_lecturas(df: DataFrame) -> DataFrame:
    """Quita lecturas duplicadas y convierte el -9999 del sensor en nulo."""
    return (df.dropDuplicates(["turbine_id", "ts", "signal"])
              .withColumn("value", F.when(F.col("value") != -9999, F.col("value"))))
