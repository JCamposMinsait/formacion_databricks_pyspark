import os
import sys

import pytest
from pyspark.sql import SparkSession

# Para que los tests encuentren el paquete eolica, que está en src/
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))


@pytest.fixture(scope="session")
def spark():
    activa = SparkSession.getActiveSession()
    if activa is None and os.environ.get("DATABRICKS_RUNTIME_VERSION"):
        activa = SparkSession.builder.getOrCreate()
    if activa is not None:
        yield activa                    # en Databricks, la sesión del notebook
    else:
        sesion = SparkSession.builder.master("local[1]").appName("tests-eolica").getOrCreate()   # en tu ordenador
        yield sesion
        sesion.stop()
