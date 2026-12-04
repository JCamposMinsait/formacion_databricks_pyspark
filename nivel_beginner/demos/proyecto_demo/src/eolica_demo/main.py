"""Lo que ejecuta el job: lee la Bronze, la limpia y guarda el resultado."""
import argparse

from pyspark.sql import SparkSession

import eolica_demo
from eolica_demo.limpieza import limpiar_lecturas


def limpiar():
    # El job pasa los parámetros como --catalogo=... --esquema=...
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalogo", required=True)
    parser.add_argument("--esquema", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    origen = f"{args.catalogo}.{args.esquema}.bronze_telemetria"
    destino = f"{args.catalogo}.{args.esquema}.demo_silver_wheel"
    print(f"eolica_demo {eolica_demo.__version__}: de {origen} a {destino}")
    lecturas = spark.table(origen).filter("signal = 'power_kw'")
    limpiar_lecturas(lecturas).write.mode("overwrite").saveAsTable(destino)
