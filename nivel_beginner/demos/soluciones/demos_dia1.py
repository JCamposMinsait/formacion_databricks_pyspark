# Databricks notebook source
# MAGIC %md
# MAGIC # Día 1: La plataforma y primeros pasos

# COMMAND ----------

# MAGIC %run ../../labs/00_setup/00_config

# COMMAND ----------

# MAGIC %run ../00_limpieza_demos $dia="1"

# COMMAND ----------

import math, time, datetime as dt


def generar_demo(turbinas, minutos):
    inicio = int(dt.datetime(2026, 11, 2, tzinfo=dt.timezone.utc).timestamp())
    return (turbinas.crossJoin(spark.range(0, minutos).withColumnRenamed("id", "m"))
            .withColumn("ts", F.timestamp_seconds(F.lit(inicio) + F.col("m") * 60))
            .withColumn("wind_speed", F.greatest(F.lit(0.0), F.lit(6.0) + F.lit(3.0) * F.sin(F.col("m") / 229.0) + F.randn(1) * 1.5))
            .withColumn("power_kw", F.least(F.col("potencia_nominal_kw").cast("double"),
                        F.lit(0.5 * 1.225 * math.pi * 0.40 / 1000) * F.pow(F.col("diametro_rotor_m") / 2, 2) * F.pow("wind_speed", 3)))
            .selectExpr("turbine_id", "park_id", "ts", "stack(2, 'wind_speed', wind_speed, 'power_kw', power_kw) as (signal, value)"))


# Telemetría de ejemplo: 60 turbinas, un día, dos señales (172.800 filas)
(generar_demo(df_turbinas().filter("cast(substring(turbine_id, 5) as int) % 4 = 0"), 1440)
    .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(t("demo_telemetria")))
print(spark.table(t("demo_telemetria")).count(), "filas en demo_telemetria")

# Un CSV pequeño en el volume, por si no se sube uno a mano en la demo
DEMO1 = f"{RUTA_VOL}/demo_dia1"
dbutils.fs.mkdirs(DEMO1)
df_parques().toPandas().to_csv(f"{DEMO1}/parques.csv", index=False)
print("CSV de ejemplo en", f"{DEMO1}/parques.csv")
# Qué contar de esta celda, sin entrar en el código:
# - Genera un día de telemetría de 60 turbinas (una fila por turbina, minuto y señal) y la guarda como demo_telemetria.
#   Se usa en la parte de formatos.
# - Deja un parques.csv en el volume, en la carpeta demo_dia1. Si en la demo se sube un CSV a mano desde la
#   interfaz, este sirve de plan B.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Un notebook
# MAGIC Cada celda puede ser de Python, de SQL o de markdown, y el resultado sale debajo. Una celda de SQL empieza por `%sql`.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Quién soy, en qué catálogo y en qué esquema estoy: current_user(), current_catalog() y current_schema().
# MAGIC SELECT current_user() AS yo, current_catalog() AS catalogo, current_schema() AS esquema
# MAGIC -- El catálogo y el esquema salen así porque el %run de la configuración hace USE CATALOG y USE SCHEMA.
# MAGIC -- Por eso en las consultas basta con el nombre de la tabla, sin los tres niveles.

# COMMAND ----------

# MAGIC %md
# MAGIC Un widget es un parámetro que se cambia arriba del notebook sin tocar el código. `%run` ejecuta otro notebook y trae sus variables. `display` enseña un DataFrame como tabla, con pestañas para hacer gráficos y ver un perfil de los datos.

# COMMAND ----------

dbutils.widgets.text("parque", "P01")
parque = dbutils.widgets.get("parque")
print("Parque elegido:", parque)                          # cambiad el valor arriba y volved a ejecutar
print("Esta variable viene del %run de la configuración:", ESQUEMA)
display(spark.range(100))
# El widget aparece arriba del notebook. Al cambiar el valor y volver a ejecutar, cambia lo que imprime.
# Sirve para lo mismo que los parámetros de un job: el jueves los jobs pasan valores a los notebooks así.
# ESQUEMA no está definido en este notebook: llega del %run. Es la forma de compartir configuración.
# Debajo del display: la pestaña + añade un gráfico y Data Profile da nulos, mínimos, máximos y distribución.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Volumes y la primera tabla
# MAGIC Un volume es una carpeta de Unity Catalog para ficheros sueltos: CSV, JSON, imágenes... Su ruta es `/Volumes/catálogo/esquema/volume`. Una tabla es otra cosa: datos con columnas y tipos que se consultan con SQL. El paso típico es leer un fichero del volume y guardarlo como tabla.

# COMMAND ----------

# Lista lo que hay en la carpeta DEMO1 del volume con dbutils.fs.ls.
display(dbutils.fs.ls(DEMO1))
# El volume se trata como una carpeta: nombre, ruta, tamaño y fecha de cada fichero.
# Lo mismo se ve desde Catalog, entrando en el volume. dbutils.fs.help() enseña el resto de comandos.

# COMMAND ----------

# Lee DEMO1/parques.csv en un DataFrame parques. La primera fila son los nombres de columna (header)
# y queremos que Spark deduzca los tipos (inferSchema). Enséñalo y enseña su esquema.
parques = (spark.read
           .option("header", True)
           .option("inferSchema", True)
           .csv(f"{DEMO1}/parques.csv"))
display(parques)
parques.printSchema()
# Sin header, la primera fila (los nombres) sería un dato más y las columnas se llamarían _c0, _c1...
# Sin inferSchema, todo sería string. Con él, lat y lon salen double. Para deducirlo, Spark lee el fichero una
# vez antes de cargarlo. Con un CSV pequeño da igual, con uno grande se nota (lo vemos el martes).

# COMMAND ----------

# Guarda parques como la tabla demo_parques (usa t("demo_parques") para el nombre completo).
parques.write.mode("overwrite").saveAsTable(t("demo_parques"))
# Ya es una tabla Delta en Unity Catalog: sale en Catalog, con su esquema, datos de ejemplo e historial.
# mode("overwrite") deja volver a ejecutar la celda sin error. Sin él, la segunda vez falla porque la tabla existe.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Los parques de demo_parques cuyo operador es EnerSur.
# MAGIC SELECT * FROM demo_parques WHERE operador = 'EnerSur'
# MAGIC -- La tabla que acabamos de crear desde Python se consulta desde SQL sin hacer nada más. Salen P01 y P02.

# COMMAND ----------

# MAGIC %md
# MAGIC Las tablas que crea `saveAsTable` sin ruta son managed: Unity Catalog decide dónde van los ficheros y los gestiona. Si se borra una por error, durante 7 días se puede recuperar con `UNDROP`.

# COMMAND ----------

# Una copia con nombre único para enseñar DROP y UNDROP
copia = f"demo_drop_{int(time.time())}"
spark.table(t("demo_parques")).write.saveAsTable(t(copia))
spark.sql(f"DROP TABLE {t(copia)}")
display(spark.sql(f"SHOW TABLES DROPPED IN {CATALOGO}.{ESQUEMA}"))
# El nombre lleva la hora para que no choque con copias borradas en ensayos anteriores.
# SHOW TABLES DROPPED enseña las tablas borradas que todavía se pueden recuperar.

# COMMAND ----------

spark.sql(f"UNDROP TABLE {t(copia)}")
display(spark.table(t(copia)))
# Vuelve con sus datos. Solo funciona con managed: en una external el DROP no borra los ficheros y basta con
# volver a crear la tabla sobre la misma ruta.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Formatos
# MAGIC Los mismos datos guardados en CSV, JSON, Parquet y Delta.
# MAGIC
# MAGIC - **CSV y JSON** son texto, fila a fila. Se leen con cualquier herramienta, pero ocupan mucho y el CSV no guarda los tipos.
# MAGIC - **Parquet** guarda por columnas, comprimido y con los tipos. Para leer dos columnas no hace falta leer el resto.
# MAGIC - **Delta** es Parquet más un registro de cambios. Ese registro da transacciones, historial y más cosas que veremos el miércoles.

# COMMAND ----------

df = spark.table(t("demo_telemetria"))
base = f"{DEMO1}/formatos"
display(df.limit(5))
# Los mismos datos de siempre: una fila por turbina, minuto y señal.

# COMMAND ----------

# Escribe df en CSV (con cabecera) en base/csv, en JSON en base/json y en Parquet en base/parquet.
# Guárdalo también como la tabla Delta demo_formatos_delta.
df.write.mode("overwrite").option("header", "true").csv(f"{base}/csv")
df.write.mode("overwrite").json(f"{base}/json")
df.write.mode("overwrite").parquet(f"{base}/parquet")
df.write.mode("overwrite").saveAsTable(t("demo_formatos_delta"))
# Cada escritura deja una carpeta, no un fichero: dentro hay uno o varios part-... (uno por tarea que escribe)
# y ficheros de control. Por eso las rutas son carpetas.
# Delta va con saveAsTable porque es una tabla de Unity Catalog. Con save y una ruta también se puede.

# COMMAND ----------

def mb(ruta):
    """Megas que ocupan los ficheros de datos de una carpeta."""
    return sum(f.size for f in dbutils.fs.ls(ruta) if f.name.startswith("part-")) / 1024 / 1024


for fmt in ["csv", "json", "parquet"]:
    print(f"{fmt:8s} {mb(f'{base}/{fmt}'):6.1f} MB")
delta_mb = spark.sql(f"DESCRIBE DETAIL {t('demo_formatos_delta')}").first().sizeInBytes / 1024 / 1024
print(f"delta    {delta_mb:6.1f} MB")
# CSV y JSON ocupan varias veces más que Parquet y Delta. JSON es el más grande porque repite el nombre de cada
# columna en cada fila. Parquet comprime por columnas: en signal hay dos valores repetidos miles de veces.
# Delta ocupa casi lo mismo que Parquet: los datos son Parquet, el registro de cambios pesa poco.

# COMMAND ----------

# Lee otra vez el CSV de base/csv (con cabecera) y el Parquet de base/parquet, y enseña los dos esquemas.
spark.read.option("header", "true").csv(f"{base}/csv").printSchema()
spark.read.parquet(f"{base}/parquet").printSchema()
# El CSV vuelve todo string: el texto no guarda tipos, y sin inferSchema Spark no los adivina.
# El Parquet vuelve con timestamp y double sin decirle nada, porque el esquema va dentro del fichero.
