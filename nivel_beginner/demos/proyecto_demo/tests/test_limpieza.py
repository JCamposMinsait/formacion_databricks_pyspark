from pyspark.testing import assertDataFrameEqual

from eolica_demo.limpieza import limpiar_lecturas

ESQUEMA = "turbine_id string, ts string, signal string, value double"


def test_limpiar_lecturas_quita_duplicados_y_centinelas(spark):
    entrada = spark.createDataFrame([
        ("WTG-0001", "2026-11-02 10:00:00", "power_kw", 3200.0),
        ("WTG-0001", "2026-11-02 10:00:00", "power_kw", 3200.0),
        ("WTG-0002", "2026-11-02 10:00:00", "power_kw", -9999.0)], ESQUEMA)
    esperado = spark.createDataFrame([
        ("WTG-0001", "2026-11-02 10:00:00", "power_kw", 3200.0),
        ("WTG-0002", "2026-11-02 10:00:00", "power_kw", None)], ESQUEMA)
    assertDataFrameEqual(limpiar_lecturas(entrada), esperado)
