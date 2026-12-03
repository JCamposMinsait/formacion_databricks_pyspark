# Databricks notebook source
# MAGIC %md
# MAGIC # Día 3: Delta Lake y arquitectura medallion

# COMMAND ----------

# MAGIC %run ../../labs/00_setup/00_config

# COMMAND ----------

# MAGIC %run ../00_limpieza_demos $dia="3"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Una tabla Delta
# MAGIC Una tabla Delta son ficheros Parquet más un registro de cambios (`_delta_log`). Cada operación que la cambia queda apuntada como una versión nueva. Por eso se puede hacer `UPDATE`, `DELETE` y `MERGE`, ver el historial y volver atrás. En Databricks, cualquier `CREATE TABLE` crea una tabla Delta.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Crea la tabla demo_delta con turbine_id STRING, estado STRING y potencia_kw INT.
# MAGIC -- Mete tres turbinas: WTG-0001 OPERATIVA 4200, WTG-0002 OPERATIVA 4500 y WTG-0003 PARADA 5000.
# MAGIC CREATE OR REPLACE TABLE demo_delta (turbine_id STRING, estado STRING, potencia_kw INT);
# MAGIC INSERT INTO demo_delta VALUES ('WTG-0001', 'OPERATIVA', 4200), ('WTG-0002', 'OPERATIVA', 4500), ('WTG-0003', 'PARADA', 5000)
# MAGIC -- No hace falta USING DELTA: es el formato por defecto. El CREATE es la versión 0 y el INSERT la 1.
# MAGIC -- Sin catálogo ni esquema delante porque el %run de la configuración ya hace USE de los dos.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Mira los detalles de demo_delta con DESCRIBE DETAIL: formato, número de ficheros y tamaño.
# MAGIC DESCRIBE DETAIL demo_delta
# MAGIC -- format = delta, un fichero (el del INSERT) y location, la ruta que gestiona Unity Catalog. Es una tabla managed.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Cambios e historial

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Tres cambios, cada uno en su sentencia:
# MAGIC -- WTG-0003 pasa a MANTENIMIENTO, WTG-0002 se borra y entra WTG-0004 OPERATIVA 4200.
# MAGIC -- Después enseña la tabla ordenada por turbine_id.
# MAGIC UPDATE demo_delta SET estado = 'MANTENIMIENTO' WHERE turbine_id = 'WTG-0003';
# MAGIC DELETE FROM demo_delta WHERE turbine_id = 'WTG-0002';
# MAGIC INSERT INTO demo_delta VALUES ('WTG-0004', 'OPERATIVA', 4200);
# MAGIC SELECT * FROM demo_delta ORDER BY turbine_id
# MAGIC -- Quedan WTG-0001, WTG-0003 en MANTENIMIENTO y WTG-0004.
# MAGIC -- Los Parquet no se pueden modificar: el UPDATE y el DELETE escriben ficheros nuevos y marcan los viejos como quitados.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- El historial de demo_delta.
# MAGIC DESCRIBE HISTORY demo_delta
# MAGIC -- Versiones 0 a 4: CREATE, INSERT, UPDATE, DELETE e INSERT, con quién y cuándo.
# MAGIC -- operationMetrics dice cuántas filas tocó cada una. La limpieza del principio borra la tabla, así que la historia
# MAGIC -- empieza en 0. Si se relanza la celda del CREATE OR REPLACE sin la limpieza, salen más versiones: no borra la historia.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Time travel y RESTORE
# MAGIC Como cada versión queda guardada, se puede consultar la tabla tal y como estaba en una versión (`VERSION AS OF`) o en una hora (`TIMESTAMP AS OF`), y devolverla a ese punto con `RESTORE`.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- demo_delta tal y como estaba en la versión 1, la del primer INSERT.
# MAGIC SELECT * FROM demo_delta VERSION AS OF 1 ORDER BY turbine_id
# MAGIC -- Las tres turbinas del principio. La tabla actual no cambia: solo estamos leyendo una versión vieja.
# MAGIC -- Funciona porque los ficheros viejos siguen ahí. VACUUM los borra pasados 7 días.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Devuelve demo_delta a la versión 1 y enséñala.
# MAGIC RESTORE TABLE demo_delta TO VERSION AS OF 1;
# MAGIC SELECT * FROM demo_delta ORDER BY turbine_id
# MAGIC -- Ahora sí cambia la tabla. Es inmediato porque no copia datos: vuelve a apuntar a los ficheros de la versión 1.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY demo_delta   -- el RESTORE es una versión más

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. MERGE
# MAGIC `MERGE` cruza una tabla con unos cambios por una clave y, en una sola operación, actualiza las filas que ya existen e inserta las nuevas. Es la forma normal de tener al día un maestro, y se puede relanzar sin duplicar nada.

# COMMAND ----------

spark.sql(f"""CREATE OR REPLACE TABLE {t('demo_maestro')} AS
    SELECT * FROM VALUES ('WTG-0001', 'OPERATIVA'), ('WTG-0002', 'OPERATIVA'), ('WTG-0003', 'OPERATIVA') AS m(turbine_id, estado)""")
cambios = spark.createDataFrame([("WTG-0002", "MANTENIMIENTO"), ("WTG-0004", "OPERATIVA")], "turbine_id string, estado string")
cambios.createOrReplaceTempView("cambios_v")
display(spark.table(t("demo_maestro")).orderBy("turbine_id"))
display(cambios)
# El maestro tiene tres turbinas operativas. En los cambios, WTG-0002 ya existe (cambia de estado) y WTG-0004 es nueva.
# La vista temporal es para poder usar el DataFrame de cambios desde SQL.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- MERGE de cambios_v en demo_maestro por turbine_id:
# MAGIC -- si la turbina existe y su estado es distinto, actualiza el estado; si no existe, insértala.
# MAGIC -- Ejecuta la celda dos veces y compara la salida.
# MAGIC MERGE INTO demo_maestro m
# MAGIC USING cambios_v c ON m.turbine_id = c.turbine_id
# MAGIC WHEN MATCHED AND m.estado <> c.estado THEN UPDATE SET m.estado = c.estado
# MAGIC WHEN NOT MATCHED THEN INSERT *
# MAGIC -- La primera vez: una fila actualizada (WTG-0002) y una insertada (WTG-0004).
# MAGIC -- La segunda: cero y cero. WTG-0002 ya tiene ese estado y WTG-0004 ya existe. Por eso se puede relanzar sin miedo.
# MAGIC -- Con INSERT INTO, la segunda vez habría metido WTG-0004 repetida.
# MAGIC -- INSERT * vale porque cambios_v tiene las mismas columnas que la tabla.

# COMMAND ----------

display(spark.table(t("demo_maestro")).orderBy("turbine_id"))   # cómo ha quedado el maestro
# Cuatro turbinas, WTG-0002 en MANTENIMIENTO.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Esquema
# MAGIC Delta guarda el esquema de la tabla y rechaza escrituras que no encajan. Así una columna nueva o un tipo cambiado en el origen no ensucian la tabla sin que nadie se entere. Si el cambio es buscado, se permite de forma explícita.

# COMMAND ----------

nueva = spark.createDataFrame([("WTG-0005", "OPERATIVA", "2026.11")], "turbine_id string, estado string, firmware string")
try:
    nueva.write.mode("append").saveAsTable(t("demo_maestro"))
except Exception as e:
    print("Rechazada por el esquema:", str(e).splitlines()[0][:160])
# La tabla tiene dos columnas y llegan tres. Delta no la deja pasar y la tabla queda como estaba.

# COMMAND ----------

# Repite la escritura de nueva en demo_maestro, esta vez con la opción mergeSchema, y enseña la tabla.
nueva.write.mode("append").option("mergeSchema", "true").saveAsTable(t("demo_maestro"))
display(spark.table(t("demo_maestro")).orderBy("turbine_id"))
# mergeSchema añade la columna firmware a la tabla. Las filas viejas la tienen a nulo porque no la traían.
# Se pone a propósito en cada escritura: así nadie cambia el esquema de una tabla sin querer.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Ficheros pequeños
# MAGIC Cada escritura deja al menos un fichero. Muchas escrituras pequeñas dejan muchos ficheros diminutos, y leerlos es lento porque se pierde más tiempo abriéndolos que leyendo. `OPTIMIZE` los junta en pocos ficheros grandes.

# COMMAND ----------

# 20 escrituras de 100 filas cada una
for i in range(20):
    spark.range(i * 100, i * 100 + 100).write.mode("append").saveAsTable(t("demo_small"))
print("ficheros:", spark.sql(f"DESCRIBE DETAIL {t('demo_small')}").first().numFiles)
# 20 ficheros o más, uno por escritura como mínimo.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Compacta demo_small.
# MAGIC OPTIMIZE demo_small
# MAGIC -- La salida dice cuántos ficheros quitó y cuántos escribió.

# COMMAND ----------

print("tras OPTIMIZE:", spark.sql(f"DESCRIBE DETAIL {t('demo_small')}").first().numFiles)
# Uno. Los 20 viejos siguen en el storage para el time travel hasta que pase VACUUM.
# En la práctica no se lanza a mano: en Unity Catalog, Predictive Optimization hace OPTIMIZE solo.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Un medallion en pequeño
# MAGIC - **Bronze**: los datos tal cual llegan, con sus duplicados y sus errores. Si algo sale mal después, se puede rehacer todo desde aquí.
# MAGIC - **Silver**: limpios, sin duplicados y con los tipos correctos. Es la capa en la que se puede confiar.
# MAGIC - **Gold**: agregados y listos para un informe o un cuadro de mando.

# COMMAND ----------

bronze = spark.createDataFrame([
    ("WTG-0004", "2026-11-02 10:00:00", "power_kw", "3200"),
    ("WTG-0004", "2026-11-02 10:00:00", "power_kw", "3200"),     # duplicada
    ("WTG-0008", "2026-11-02 10:00:00", "power_kw", "-9999"),    # sensor sin lectura
    ("WTG-0012", "2026-11-02 10:00:00", "power_kw", "4100"),
    ("WTG-0004", "2026-11-02 10:01:00", "power_kw", "3300")], "turbine_id string, ts string, signal string, value string")
bronze.write.mode("overwrite").saveAsTable(t("demo_bronze"))      # Bronze: tal cual llega
display(spark.table(t("demo_bronze")))
# Todo string, como llega de un fichero. Una fila repetida y un -9999. En Bronze no se arregla nada.

# COMMAND ----------

# Silver a partir de demo_bronze:
# 1. Quita las filas duplicadas.
# 2. ts a timestamp.
# 3. value a double con try_cast.
# 4. El -9999 a nulo.
# Guárdala como demo_silver y enséñala.
silver = (spark.table(t("demo_bronze"))
          .dropDuplicates()
          .withColumn("ts", F.to_timestamp("ts"))
          .withColumn("value", F.expr("try_cast(value AS double)"))
          .withColumn("value", F.when(F.col("value") != -9999, F.col("value"))))
silver.write.mode("overwrite").saveAsTable(t("demo_silver"))
display(spark.table(t("demo_silver")))
# Cuatro filas: la duplicada desaparece. dropDuplicates sin columnas quita las filas iguales en todo.
# try_cast porque un texto raro en value rompería un cast normal. El -9999 pasa a nulo: es un sensor sin lectura,
# no una potencia de verdad. Lo mismo que hicieron el martes en el lab 2a, pero guardado como capa.

# COMMAND ----------

# Gold a partir de demo_silver: energía en MWh por parque y día.
# 1. Une con df_turbinas() por turbine_id para tener park_id.
# 2. Agrupa por park_id y por la fecha de ts (F.to_date).
# 3. Energía = suma de value / 60 / 1000, redondeada a 4 decimales.
# Guárdala como demo_gold y enséñala.
gold = (spark.table(t("demo_silver"))
        .join(df_turbinas().select("turbine_id", "park_id"), "turbine_id")
        .groupBy("park_id", F.to_date("ts").alias("fecha"))
        .agg(F.round(F.sum("value") / 60 / 1000, 4).alias("energia_mwh")))
gold.write.mode("overwrite").saveAsTable(t("demo_gold"))
display(spark.table(t("demo_gold")))
# Una fila: P01 el 2 de noviembre con 0,1767 MWh. Las tres turbinas son de P01.
# Cada lectura es la potencia media de un minuto: kW entre 60 da kWh, y entre 1000 MWh.
# sum ignora el nulo de WTG-0008. Si lo hubiéramos dejado en -9999 restaría casi 0,17 MWh.

# COMMAND ----------

# MAGIC %md
# MAGIC La Gold la va a usar gente que no ha visto este código. Un comentario en la tabla y en cada columna dice qué es cada cosa, y sale en Catalog y en las búsquedas.

# COMMAND ----------

spark.sql(f"COMMENT ON TABLE {t('demo_gold')} IS 'Energía producida por parque y día'")
spark.sql(f"ALTER TABLE {t('demo_gold')} ALTER COLUMN energia_mwh COMMENT 'Energía en MWh: suma de la potencia de cada minuto'")
display(spark.sql(f"DESCRIBE TABLE {t('demo_gold')}"))
# Los comentarios salen en la columna comment de DESCRIBE TABLE y en Catalog. Los usan también el asistente
# de Databricks y Genie para entender las tablas.
