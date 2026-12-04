"""Lo que ejecuta el job: lee tu Bronze, la limpia, pasa la potencia a MW y guarda el resultado."""
import argparse

from pyspark.sql import SparkSession

import eolica
from eolica.limpieza import a_mw, limpiar_lecturas


def limpiar():
    # El job pasa los parámetros como --catalogo=... --esquema=...
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalogo", required=True)
    parser.add_argument("--esquema", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    origen = f"{args.catalogo}.{args.esquema}.bronze_telemetria"
    destino = f"{args.catalogo}.{args.esquema}.silver_potencia_mw"
    print(f"eolica {eolica.__version__}: de {origen} a {destino}")
    lecturas = spark.table(origen).filter("signal = 'power_kw'")
    a_mw(limpiar_lecturas(lecturas)).write.mode("overwrite").saveAsTable(destino)
