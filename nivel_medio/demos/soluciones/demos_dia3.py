# Databricks notebook source
# MAGIC %md
# MAGIC # Día 3: Medallion, SQL avanzado y UDFs

# COMMAND ----------

# MAGIC %run ../../labs/00_setup/00_config

# COMMAND ----------

# MAGIC %run ../00_limpieza_demos $dia="3"

# COMMAND ----------

# Datos para las demos: 60 turbinas, 1 día, en formato largo (172.800 filas).
import math, time, datetime as dt
import pandas as pd


def generar_demo(turbinas, minutos):
    inicio = int(dt.datetime(2026, 11, 2, tzinfo=dt.timezone.utc).timestamp())
    return (turbinas.crossJoin(spark.range(0, minutos).withColumnRenamed("id", "m"))
            .withColumn("ts", F.timestamp_seconds(F.lit(inicio) + F.col("m") * 60))
            .withColumn("wind_speed", F.greatest(F.lit(0.0), F.lit(6.0) + F.lit(3.0) * F.sin(F.col("m") / 229.0) + F.randn(1) * 1.5))
            .withColumn("power_kw", F.least(F.col("potencia_nominal_kw").cast("double"),
                        F.lit(0.5 * 1.225 * math.pi * 0.40 / 1000) * F.pow(F.col("diametro_rotor_m") / 2, 2) * F.pow("wind_speed", 3)))
            .selectExpr("turbine_id", "park_id", "ts", "stack(2, 'wind_speed', wind_speed, 'power_kw', power_kw) as (signal, value)"))


(generar_demo(df_turbinas().filter("cast(substring(turbine_id, 5) as int) % 4 = 0"), 1440)
    .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(t("demo_telemetria")))
print(spark.table(t("demo_telemetria")).count(), "filas en demo_telemetria")


def cronometrar(nombre, df):
    """Hace un count de df y dice cuánto ha tardado."""
    t0 = time.time()
    df.count()
    print(f"{nombre}: {time.time() - t0:.1f} s")
# Qué contar: la misma telemetría de los otros días (una fila por turbina, minuto y señal). cronometrar es para las UDFs.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Datos anidados: struct, array y explode
# MAGIC Muchos mensajes de IoT llegan anidados: un `struct` es un grupo de campos con nombre (se accede con un punto) y un `array` es una lista. `explode` saca una fila por cada elemento de la lista.

# COMMAND ----------

msg = spark.createDataFrame([
    ("WTG-0001", "2026-11-02T10:00:00Z", [("power_kw", 2840.0), ("wind_speed", 9.2)], ("3.2.1", "P01")),
    ("WTG-0002", "2026-11-02T10:00:00Z", [], ("3.2.1", "P01"))],
    "turbine_id string, ts string, lecturas array<struct<signal:string,value:double>>, meta struct<fw:string,site:string>")
msg.printSchema()
display(msg)
# WTG-0001 trae dos lecturas en la lista. WTG-0002 llega con la lista vacía, como un mensaje sin datos.

# COMMAND ----------

# Saca una fila por lectura: turbine_id, meta.fw y explode de lecturas con alias l.
# Después despliega los campos de l con l.*.
# Repítelo con explode_outer y compara qué pasa con WTG-0002.
display(msg.select("turbine_id", "meta.fw", F.explode("lecturas").alias("l")).select("turbine_id", "fw", "l.*"))
display(msg.select("turbine_id", "meta.fw", F.explode_outer("lecturas").alias("l")).select("turbine_id", "fw", "l.*"))
# meta.fw entra en el struct con un punto. l.* despliega cada campo del struct como columna: signal y value.
# explode: WTG-0002 desaparece, porque una lista vacía da cero filas. explode_outer la deja, con signal y value a nulo.
# En IoT conviene explode_outer: un mensaje vacío también es información (la turbina habló pero no mandó lecturas).

# COMMAND ----------

# MAGIC %md
# MAGIC ## PIVOT en SQL y en PySpark
# MAGIC La telemetría viene en formato largo, una fila por señal. Para comparar señales del mismo minuto hace falta una columna por señal. `PIVOT` hace ese giro.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Sobre demo_telemetria, una fila por turbine_id y ts con una columna wind_speed y otra power_kw (avg de value).
# MAGIC -- Ordena por turbina y hora y enseña 10 filas.
# MAGIC SELECT * FROM (SELECT turbine_id, ts, signal, value FROM demo_telemetria)
# MAGIC PIVOT (avg(value) FOR signal IN ('wind_speed' AS wind_speed, 'power_kw' AS power_kw))
# MAGIC ORDER BY turbine_id, ts
# MAGIC LIMIT 10
# MAGIC -- Las columnas que no se pivotan ni se agregan (turbine_id, ts) son las que agrupan. Por eso la subconsulta solo
# MAGIC -- deja las cuatro que hacen falta: park_id también agruparía.
# MAGIC -- Hace falta una agregación aunque haya un solo valor por celda. avg, max o first valen igual.
# MAGIC -- En PySpark: groupBy("turbine_id", "ts").pivot("signal", ["wind_speed", "power_kw"]).agg(F.avg("value")).
# MAGIC -- La lista de valores evita que Spark recorra los datos antes para descubrirlos.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Estrella o copo de nieve
# MAGIC Una tabla de hechos con lo que se mide (energía por turbina y día) y una dimensión con todo lo que describe a la turbina (parque, provincia, fabricante), ya aplanada. En estrella cada consulta es un solo join. En copo de nieve la dimensión se parte en varias tablas y hacen falta más joins.

# COMMAND ----------

dim = (df_turbinas().join(df_parques().select("park_id", F.col("nombre").alias("parque"), "provincia", "operador"), "park_id")
       .withColumn("fabricante", F.when(F.col("modelo").startswith("AE"), "AeroNorte")
                                  .when(F.col("modelo").startswith("BX"), "BoreasX")
                                  .otherwise("CierzoWind")))
dim.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(t("demo_dim_turbina"))
(spark.table(t("demo_telemetria")).filter("signal = 'power_kw'")
   .groupBy("turbine_id", F.to_date("ts").alias("fecha")).agg((F.sum("value") / 60 / 1000).alias("energia_mwh"))
   .write.mode("overwrite").saveAsTable(t("demo_hechos_energia")))
display(spark.table(t("demo_hechos_energia")).limit(5))
display(spark.table(t("demo_dim_turbina")).limit(5))
# Hechos: turbine_id, fecha y energía. Dimensión: una fila por turbina con parque, provincia, operador y fabricante.
# fabricante sale del prefijo del modelo. En un copo de nieve iría en su propia tabla de modelos.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Energía total por fabricante y provincia: une demo_hechos_energia con demo_dim_turbina por turbine_id.
# MAGIC -- Redondea a 1 decimal y ordena de más a menos.
# MAGIC SELECT d.fabricante, d.provincia, round(sum(h.energia_mwh), 1) AS mwh
# MAGIC FROM demo_hechos_energia h JOIN demo_dim_turbina d USING (turbine_id)
# MAGIC GROUP BY ALL
# MAGIC ORDER BY mwh DESC
# MAGIC -- GROUP BY ALL agrupa por todas las columnas del SELECT que no son agregados. Ahorra repetirlas.
# MAGIC -- Un solo join para cualquier pregunta: es lo bueno de la estrella.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tablas, vistas y vistas materializadas
# MAGIC - **Tabla**: los datos guardados. Hay que recargarla para que cambie.
# MAGIC - **Vista**: una consulta con nombre. No guarda nada y se calcula cada vez que se lee, así que siempre está al día pero cuesta lo que cueste la consulta.
# MAGIC - **Vista materializada**: una consulta cuyo resultado se guarda y Databricks refresca. Se lee rápido y se mantiene sola.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Crea la vista demo_v_energia_parque con la energía total por parque (hechos y dimensión por turbine_id).
# MAGIC -- Después consúltala.
# MAGIC CREATE OR REPLACE VIEW demo_v_energia_parque AS
# MAGIC SELECT d.parque, sum(h.energia_mwh) AS mwh
# MAGIC FROM demo_hechos_energia h JOIN demo_dim_turbina d USING (turbine_id)
# MAGIC GROUP BY ALL;
# MAGIC SELECT * FROM demo_v_energia_parque
# MAGIC -- La vista no guarda datos: cada SELECT vuelve a hacer el join y la suma sobre las tablas.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE MATERIALIZED VIEW demo_mv_energia_parque AS SELECT * FROM demo_v_energia_parque
# MAGIC -- Tarda más que la vista: por debajo Databricks crea un pipeline serverless que calcula y guarda el resultado.
# MAGIC -- Se refresca con REFRESH MATERIALIZED VIEW o con un SCHEDULE. Si puede, solo recalcula lo que ha cambiado.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM demo_mv_energia_parque
# MAGIC -- Lo mismo que la vista, pero leído de lo guardado. Para cuadros de mando que se abren muchas veces.

# COMMAND ----------

# MAGIC %md
# MAGIC ## NULL: la fuente de la mitad de los bugs
# MAGIC Antes de ejecutar, ¿qué sale en cada columna?

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT NULL = NULL             AS igual,
# MAGIC        NULL <=> NULL           AS igual_null_safe,
# MAGIC        NULL + 5                AS suma,
# MAGIC        10 / NULLIF(0, 0)       AS division_segura,
# MAGIC        coalesce(NULL, NULL, 0) AS coalesce_
# MAGIC -- igual: NULL. Comparar con NULL no da true ni false, da NULL. Por eso WHERE col = NULL nunca devuelve nada.
# MAGIC -- igual_null_safe: true. <=> trata dos nulos como iguales. Útil en joins y en el ON de un MERGE.
# MAGIC -- suma: NULL. Cualquier operación con NULL da NULL.
# MAGIC -- division_segura: NULL en vez de error. NULLIF(x, 0) vale NULL si x es 0.
# MAGIC -- coalesce_: 0, el primer valor no nulo.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) AS filas, count(v) AS no_nulos, avg(v) AS media_ignora_nulos, avg(coalesce(v, 0)) AS media_nulo_como_cero
# MAGIC FROM VALUES (10), (NULL), (20) AS t(v)
# MAGIC -- filas 3, no_nulos 2. count(*) cuenta filas y count(v) cuenta valores.
# MAGIC -- La media ignorando nulos es 15 y con el nulo como cero, 10. Las dos son "la media". Hay que decidir cuál se quiere.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Funciones de ventana: mirar a las filas vecinas
# MAGIC Una función de ventana calcula algo para cada fila mirando a otras filas, sin agrupar: cada fila sigue ahí. `PARTITION BY` dice qué filas son vecinas, `ORDER BY` en qué orden y el marco (`ROWS` o `RANGE`) cuántas se miran.
# MAGIC
# MAGIC El marco por defecto despista: con `ORDER BY` y sin marco, la ventana va desde el principio hasta la fila actual.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT v,
# MAGIC        avg(v) OVER (ORDER BY v)                                          AS sin_marco_acumulada,
# MAGIC        avg(v) OVER ()                                                    AS de_todo,
# MAGIC        avg(v) OVER (ORDER BY v ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS ultimas_2
# MAGIC FROM VALUES (10), (20), (30), (40) AS t(v)
# MAGIC -- sin_marco_acumulada: 10, 15, 20, 25. Con ORDER BY y sin marco, cada fila hace la media desde la primera.
# MAGIC -- de_todo: 25 en todas. Sin ORDER BY la ventana es la tabla entera.
# MAGIC -- ultimas_2: 10, 15, 25, 35. La fila anterior y la actual.
# MAGIC -- El error típico es querer la media de todo, poner ORDER BY por costumbre y sacar una acumulada.

# COMMAND ----------

# MAGIC %md
# MAGIC ## LAG y LEAD en series temporales
# MAGIC `LAG` trae el valor de la fila anterior y `LEAD` el de la siguiente. Con la hora anterior se ven los huecos: minutos en los que una turbina no mandó nada.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT turbine_id, ts, LAG(ts) OVER w AS anterior, timestampdiff(MINUTE, LAG(ts) OVER w, ts) AS min_desde_anterior
# MAGIC FROM VALUES ('WTG-1', timestamp'2026-11-02 10:00:00'), ('WTG-1', timestamp'2026-11-02 10:01:00'),
# MAGIC             ('WTG-1', timestamp'2026-11-02 10:07:00'), ('WTG-1', timestamp'2026-11-02 10:08:00') AS t(turbine_id, ts)
# MAGIC WINDOW w AS (PARTITION BY turbine_id ORDER BY ts)
# MAGIC -- 1 minuto entre las dos primeras y 6 entre las 10:01 y las 10:07: un hueco de 5 minutos sin datos.
# MAGIC -- La primera fila tiene anterior NULL porque no hay nada antes. WINDOW w evita repetir la definición.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Medias móviles: ROWS o RANGE
# MAGIC `ROWS` cuenta filas y `RANGE` cuenta tiempo. Con huecos en los datos no dan lo mismo.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ts, temp,
# MAGIC        avg(temp) OVER (ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)                   AS rows_3_filas,
# MAGIC        avg(temp) OVER (ORDER BY ts RANGE BETWEEN INTERVAL 3 MINUTES PRECEDING AND CURRENT ROW) AS range_3_min
# MAGIC FROM VALUES (timestamp'2026-11-02 10:00:00', 50.0), (timestamp'2026-11-02 10:01:00', 52.0),
# MAGIC             (timestamp'2026-11-02 10:07:00', 80.0), (timestamp'2026-11-02 10:08:00', 82.0) AS t(ts, temp)
# MAGIC -- A las 10:07, rows_3_filas mezcla 50, 52 y 80 (las tres últimas filas, aunque hay 6 minutos de hueco): 60,7.
# MAGIC -- range_3_min solo ve las lecturas de los 3 últimos minutos, que es solo la suya: 80.
# MAGIC -- Con datos de sensores, donde faltan minutos, RANGE es lo correcto si la media es "de los últimos N minutos".

# COMMAND ----------

# MAGIC %md
# MAGIC ## Deduplicar con row_number y QUALIFY
# MAGIC Cuando la misma lectura llega dos veces con valores distintos, `dropDuplicates` se queda con una cualquiera. Con `row_number` se decide cuál: por ejemplo, la última que llegó. `QUALIFY` filtra por el resultado de una ventana, como `HAVING` filtra por un agregado.

# COMMAND ----------

spark.createDataFrame([
    ("WTG-1", dt.datetime(2026, 11, 2, 10, 0, 0), "power_kw", 100.0, dt.datetime(2026, 11, 2, 10, 0, 5)),
    ("WTG-1", dt.datetime(2026, 11, 2, 10, 0, 0), "power_kw", 120.0, dt.datetime(2026, 11, 2, 10, 3, 0)),
    ("WTG-1", dt.datetime(2026, 11, 2, 10, 1, 0), "power_kw", 130.0, dt.datetime(2026, 11, 2, 10, 1, 4))],
    "turbine_id string, ts timestamp, signal string, value double, ingested_at timestamp").createOrReplaceTempView("ingestas_v")
display(spark.table("ingestas_v"))
# La lectura de las 10:00 llegó dos veces: con 100 a las 10:00:05 y corregida a 120 a las 10:03. La de las 10:01 una vez.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- De ingestas_v, una fila por turbine_id, ts y signal: la que llegó la última (ingested_at más reciente).
# MAGIC -- Usa row_number() en una ventana y QUALIFY.
# MAGIC SELECT * FROM ingestas_v
# MAGIC QUALIFY row_number() OVER (PARTITION BY turbine_id, ts, signal ORDER BY ingested_at DESC) = 1
# MAGIC -- Quedan dos filas: la de las 10:00 con 120 (la última que llegó) y la de las 10:01.
# MAGIC -- PARTITION BY es la clave que no se puede repetir. ORDER BY ingested_at DESC pone la más reciente la primera.
# MAGIC -- Sin QUALIFY habría que meter la ventana en una subconsulta y filtrar fuera.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT v, row_number() OVER (ORDER BY v) AS rn, rank() OVER (ORDER BY v) AS rk, dense_rank() OVER (ORDER BY v) AS drk
# MAGIC FROM VALUES (10), (20), (20), (30) AS t(v)
# MAGIC -- Con el empate en 20: row_number da 1, 2, 3, 4 (desempata como le parece), rank 1, 2, 2, 4 (salta el 3) y
# MAGIC -- dense_rank 1, 2, 2, 3 (no salta). Para deduplicar, row_number: siempre deja exactamente una fila.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fechas, franjas y zonas horarias
# MAGIC Las turbinas mandan la hora en UTC y se guarda en UTC. Se pasa a hora local solo para enseñarla. En el cambio de hora de octubre, la misma hora local pasa dos veces.

# COMMAND ----------

# MAGIC %sql
# MAGIC SET TIME ZONE 'UTC'
# MAGIC -- La zona de la sesión afecta a cómo se enseñan los timestamps y a funciones como hour() o to_date().
# MAGIC -- La ponemos fija para que el ejemplo salga igual en todos los ordenadores.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ts_utc, from_utc_timestamp(ts_utc, 'Europe/Madrid') AS madrid
# MAGIC FROM VALUES (timestamp'2026-10-25 00:30:00'), (timestamp'2026-10-25 01:30:00') AS t(ts_utc)   -- las dos son las 02:30 en Madrid
# MAGIC -- El 25 de octubre a las 03:00 de Madrid se vuelve a las 02:00. Dos instantes UTC distintos dan la misma hora local.
# MAGIC -- Si se guardara la hora local, esas dos lecturas parecerían duplicadas. Por eso se guarda en UTC.

# COMMAND ----------

# MAGIC %md
# MAGIC ## UDFs de Python: potentes y lentas
# MAGIC ## Pandas UDFs: vectorizadas con Arrow
# MAGIC - Una **UDF** normal recibe un valor cada vez: cada fila sale del motor a Python y vuelve.
# MAGIC - Una **Pandas UDF** recibe un bloque de miles de filas como `pd.Series`, que viaja en formato Arrow, y trabaja con pandas sobre el bloque entero.
# MAGIC - Una **función nativa** (`F.when`, `F.pow`...) no sale del motor.
# MAGIC
# MAGIC La misma potencia teórica de las tres formas sobre 2 millones de velocidades de viento.

# COMMAND ----------

from pyspark.sql.functions import udf, pandas_udf

K = 0.5 * 1.225 * math.pi * 75 ** 2 * 0.45 / 1000   # kW por (m/s)^3 con un rotor de 150 m


@udf("double")
def con_udf(v):
    return 0.0 if v < 3 else min(K * v ** 3, 4200.0)


@pandas_udf("double")
def con_pandas_udf(v: pd.Series) -> pd.Series:
    return (K * v ** 3).clip(upper=4200.0).where(v >= 3, 0.0)


nativa = F.when(F.col("v") < 3, 0.0).otherwise(F.least(F.lit(K) * F.pow("v", 3), F.lit(4200.0)))

datos = spark.range(2_000_000).select((F.rand(1) * 20).alias("v"))
cronometrar("UDF       ", datos.select(con_udf("v").alias("p")).filter("p > 1000"))
cronometrar("Pandas UDF", datos.select(con_pandas_udf("v").alias("p")).filter("p > 1000"))
cronometrar("Nativa    ", datos.select(nativa.alias("p")).filter("p > 1000"))
# La UDF es la más lenta: cada fila se convierte a objeto de Python, se calcula y vuelve.
# La Pandas UDF queda en medio: los datos viajan a Python igual, pero por bloques en Arrow y pandas calcula el bloque
# entero de una vez. La nativa es la más rápida, porque no sale del motor.
# El filter "p > 1000" obliga a calcular p. Sin él, el count vería que p no se usa y se saltaría el cálculo.
# En la Pandas UDF, clip pone el tope y where deja 0 donde el viento no llega a 3 m/s. Es el if, pero sobre la serie entera.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Orden de preferencia para extender Spark
# MAGIC 1. Funciones nativas de Spark.
# MAGIC 1. Funciones SQL de Unity Catalog: se escriben en SQL, quedan guardadas en el catálogo con permisos y las usa cualquiera, desde SQL o desde Python.
# MAGIC 1. Pandas UDF.
# MAGIC 1. UDF de Python, solo si no hay otra forma.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Crea la función demo_fn_mwh(kw DOUBLE) que devuelve kw / 60 / 1000 (kW de un minuto a MWh), con un comentario.
# MAGIC -- Pruébala con 3000.
# MAGIC CREATE OR REPLACE FUNCTION demo_fn_mwh(kw DOUBLE) RETURNS DOUBLE
# MAGIC COMMENT 'kW medios de un minuto a MWh'
# MAGIC RETURN kw / 60 / 1000;
# MAGIC SELECT demo_fn_mwh(3000) AS mwh
# MAGIC -- 0,05. Queda guardada en el esquema, sale en Catalog y tiene permisos como una tabla.
# MAGIC -- Desde Python se usa igual: F.expr("demo_fn_mwh(value)"). Al ser SQL, Spark la optimiza como una nativa.

# COMMAND ----------

# MAGIC %md
# MAGIC ## MERGE INTO: insertar, actualizar y borrar a la vez
# MAGIC `MERGE` cruza la tabla destino con el origen por una clave. `WHEN MATCHED` es lo que está en los dos, `WHEN NOT MATCHED` lo que solo está en el origen y `WHEN NOT MATCHED BY SOURCE` lo que solo está en el destino. Cada caso puede actualizar, insertar o borrar, y se le pueden añadir condiciones.

# COMMAND ----------

spark.sql("CREATE OR REPLACE TABLE demo_merge AS SELECT * FROM VALUES ('A', 1), ('B', 2), ('C', 3) AS t(k, v)")
spark.sql("CREATE OR REPLACE TEMP VIEW origen_v AS SELECT * FROM VALUES ('B', 20), ('D', 4) AS s(k, v)")
display(spark.table("demo_merge").orderBy("k"))
display(spark.table("origen_v").orderBy("k"))
# Destino A 1, B 2, C 3. Origen B 20 (existe, cambia) y D 4 (nueva). A y C no están en el origen.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- MERGE de origen_v en demo_merge por k:
# MAGIC -- si está en los dos, actualiza v; si solo está en el origen, insértala;
# MAGIC -- si solo está en el destino y k es 'C', bórrala.
# MAGIC -- Después enseña demo_merge ordenada por k.
# MAGIC MERGE INTO demo_merge t
# MAGIC USING origen_v s
# MAGIC ON t.k = s.k
# MAGIC WHEN MATCHED THEN UPDATE SET v = s.v
# MAGIC WHEN NOT MATCHED THEN INSERT *
# MAGIC WHEN NOT MATCHED BY SOURCE AND t.k = 'C' THEN DELETE;
# MAGIC SELECT * FROM demo_merge ORDER BY k
# MAGIC -- Queda A 1, B 20, D 4. B se actualiza, D se inserta y C se borra.
# MAGIC -- A también falta en el origen, pero la condición t.k = 'C' la deja. Sin condición, NOT MATCHED BY SOURCE
# MAGIC -- borraría todo lo que no venga en el origen: sirve para cargas completas, no para cargas de solo cambios.

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD tipo 2 con un único MERGE
# MAGIC En un SCD tipo 2 no se pisa el valor viejo: se cierra la fila vigente (fecha de fin y `es_actual = false`) y se inserta una nueva con el valor nuevo. Así se sabe qué estado tenía cada turbina en cada momento.
# MAGIC
# MAGIC El problema es que un `MERGE` hace una sola cosa por cada fila del origen, y aquí hacen falta dos (cerrar e insertar). El truco es meter cada cambio dos veces en el origen: una con la clave, que encuentra la fila vigente y la cierra, y otra con la clave a `NULL`, que no encuentra nada y se inserta.

# COMMAND ----------

spark.sql("DROP TABLE IF EXISTS demo_scd2")
spark.sql("""
CREATE TABLE demo_scd2 (
  sk_turbina   BIGINT GENERATED ALWAYS AS IDENTITY,
  turbine_id   STRING,
  estado       STRING,
  valido_desde TIMESTAMP,
  valido_hasta TIMESTAMP,
  es_actual    BOOLEAN)
""")
spark.sql("""
INSERT INTO demo_scd2 (turbine_id, estado, valido_desde, valido_hasta, es_actual)
VALUES ('WTG-0007', 'OPERATIVA', timestamp'2024-01-01', NULL, true)
""")
spark.sql("CREATE OR REPLACE TEMP VIEW extracto AS SELECT * FROM VALUES ('WTG-0007', 'MANTENIMIENTO') AS e(turbine_id, estado)")
display(spark.table("demo_scd2"))
display(spark.table("extracto"))
# sk_turbina es IDENTITY: Delta pone el número solo. Es la clave subrogada, distinta para cada versión de la turbina.

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO demo_scd2 d
# MAGIC USING (
# MAGIC   SELECT turbine_id AS merge_key, * FROM extracto
# MAGIC   UNION ALL
# MAGIC   SELECT NULL, e.* FROM extracto e JOIN demo_scd2 d
# MAGIC     ON e.turbine_id = d.turbine_id AND d.es_actual AND e.estado <> d.estado
# MAGIC ) s
# MAGIC ON d.turbine_id = s.merge_key AND d.es_actual
# MAGIC WHEN MATCHED AND d.estado <> s.estado THEN
# MAGIC   UPDATE SET es_actual = false, valido_hasta = current_timestamp()
# MAGIC WHEN NOT MATCHED THEN
# MAGIC   INSERT (turbine_id, estado, valido_desde, valido_hasta, es_actual)
# MAGIC   VALUES (s.turbine_id, s.estado, current_timestamp(), NULL, true)
# MAGIC -- La primera parte del UNION trae el cambio con merge_key = WTG-0007: encuentra la fila vigente y la cierra.
# MAGIC -- La segunda trae el mismo cambio con merge_key NULL: no encuentra nada, así que se inserta como fila nueva.
# MAGIC -- La segunda solo sale si el estado ha cambiado (el JOIN con e.estado <> d.estado). Si no, no se duplica nada.
# MAGIC -- La salida dice 1 actualizada y 1 insertada.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM demo_scd2 ORDER BY sk_turbina   -- dos versiones, cada una con su clave subrogada
# MAGIC -- La 1 OPERATIVA cerrada (valido_hasta con fecha, es_actual false) y la 2 MANTENIMIENTO vigente.
# MAGIC -- Para saber el estado en una fecha: WHERE fecha >= valido_desde AND (fecha < valido_hasta OR valido_hasta IS NULL).
# MAGIC -- En un pipeline declarativo (jueves) esto se hace con AUTO CDC ... STORED AS SCD TYPE 2, sin escribir el MERGE.

# COMMAND ----------

# MAGIC %md
# MAGIC ## CLONE: copias de tablas en segundos
# MAGIC - `DEEP CLONE` copia los datos y el esquema a una tabla independiente. Sirve para copias de seguridad o para llevar datos a otro entorno.
# MAGIC - `SHALLOW CLONE` solo copia el diario: apunta a los ficheros de la original. Es instantáneo y sirve para pruebas.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Haz una copia completa de demo_scd2 llamada demo_scd2_backup y mira su historial.
# MAGIC CREATE OR REPLACE TABLE demo_scd2_backup DEEP CLONE demo_scd2;
# MAGIC DESCRIBE HISTORY demo_scd2_backup
# MAGIC -- La versión 0 es la operación CLONE. La copia tiene su propia historia, que empieza aquí.
# MAGIC -- La identidad (sk_turbina) y las propiedades de la tabla se copian también.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Documentar las tablas: el metadato también cuenta
# MAGIC Comentarios en tablas y columnas, claves primarias y ajenas (informativas: Databricks no las comprueba, pero las usan las herramientas y el optimizador) y etiquetas para buscar y gobernar.

# COMMAND ----------

# MAGIC %sql
# MAGIC COMMENT ON TABLE demo_hechos_energia IS 'Energía diaria por turbina (MWh)';
# MAGIC ALTER TABLE demo_hechos_energia ALTER COLUMN energia_mwh COMMENT 'Suma de la potencia media de cada minuto / 60 / 1000';
# MAGIC ALTER TABLE demo_hechos_energia DROP CONSTRAINT IF EXISTS fk_demo_turbina;
# MAGIC ALTER TABLE demo_dim_turbina DROP PRIMARY KEY IF EXISTS;
# MAGIC ALTER TABLE demo_dim_turbina ALTER COLUMN turbine_id SET NOT NULL;
# MAGIC ALTER TABLE demo_dim_turbina ADD CONSTRAINT pk_demo_turbina PRIMARY KEY (turbine_id);
# MAGIC ALTER TABLE demo_hechos_energia ADD CONSTRAINT fk_demo_turbina FOREIGN KEY (turbine_id) REFERENCES demo_dim_turbina;
# MAGIC ALTER TABLE demo_hechos_energia SET TAGS ('dominio' = 'eolica', 'capa' = 'gold');
# MAGIC -- Los DROP del principio son para poder relanzar la celda: la PK no se puede crear dos veces.
# MAGIC -- La PK necesita que la columna sea NOT NULL. La FK tiene que apuntar a una PK.
# MAGIC -- Las etiquetas sirven para buscar en Catalog y para políticas de gobierno (el viernes).

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE EXTENDED demo_hechos_energia
# MAGIC -- Abajo salen el comentario de la tabla, las constraints (la FK) y las propiedades. En Catalog se ve lo mismo,
# MAGIC -- y la pestaña de relaciones dibuja la FK hacia demo_dim_turbina.
