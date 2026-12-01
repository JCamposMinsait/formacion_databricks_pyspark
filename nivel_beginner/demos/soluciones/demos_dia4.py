# Databricks notebook source
# MAGIC %md
# MAGIC # Día 4: Automatizar ingesta, jobs y pipelines

# COMMAND ----------

# MAGIC %run ../../labs/00_setup/00_config

# COMMAND ----------

# MAGIC %run ../00_limpieza_demos $dia="4"

# COMMAND ----------

import json, datetime as dt

DEMO_IN = f"{RUTA_VOL}/demo_stream_in"    # donde llegan los ficheros
DEMO_CK = f"{RUTA_VOL}/_demo_ck"          # checkpoint del stream
DEMO_SC = f"{RUTA_VOL}/_demo_schema"      # donde Auto Loader guarda el esquema que va viendo
dbutils.fs.mkdirs(DEMO_IN)


def lote(nombre, minuto, n=5, extra=None):
    """Escribe en DEMO_IN un fichero JSON con n lecturas del minuto 10:mm. extra cambia o añade campos."""
    filas = []
    for i in range(n):
        ts = dt.datetime(2026, 11, 2, 10, minuto, i, tzinfo=dt.timezone.utc)
        r = {"turbine_id": f"WTG-000{i + 1}", "ts": ts.strftime("%Y-%m-%dT%H:%M:%SZ"), "signal": "temp_gearbox_c", "value": 60.0 + i}
        if extra:
            r.update(extra)
        filas.append(json.dumps(r))
    with open(f"{DEMO_IN}/{nombre}.json", "w") as f:
        f.write("\n".join(filas))
    print("escrito", nombre)
# Qué contar: lote() simula que el sistema de origen deja un fichero en la carpeta. Cada fichero trae n lecturas
# de temperatura de la multiplicadora de un minuto concreto. extra sirve para meter un campo nuevo o valores malos.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Auto Loader y checkpoint
# MAGIC Auto Loader lee los ficheros que van llegando a una carpeta. Es un stream (`readStream` con formato `cloudFiles`), pero se puede lanzar como un proceso por lotes: con `trigger(availableNow=True)` lee lo que haya nuevo y se para.
# MAGIC
# MAGIC El **checkpoint** es una carpeta donde el stream apunta qué ficheros ya ha procesado. Si se relanza, solo lee los nuevos. Sin checkpoint, cada ejecución volvería a cargar todo.

# COMMAND ----------

# Llegan dos ficheros con 5 lecturas cada uno
lote("lote_01", 1)
lote("lote_02", 2)
display(dbutils.fs.ls(DEMO_IN))
# Dos ficheros JSON, cinco líneas cada uno. Todavía no hay ninguna tabla.

# COMMAND ----------

# Escribe una función cargar_bronze() que:
# 1. Lea DEMO_IN con Auto Loader: readStream, formato cloudFiles, cloudFiles.format json,
#    cloudFiles.schemaLocation DEMO_SC y cloudFiles.schemaHints "ts TIMESTAMP, value DOUBLE".
# 2. Lo escriba en la tabla demo_stream_bronze con checkpoint en DEMO_CK/bronze, mergeSchema y trigger availableNow.
# 3. Espere a que acabe (awaitTermination).
# Llámala y cuenta las filas de demo_stream_bronze.
def cargar_bronze():
    stream = (spark.readStream.format("cloudFiles")
              .option("cloudFiles.format", "json")
              .option("cloudFiles.schemaLocation", DEMO_SC)
              .option("cloudFiles.schemaHints", "ts TIMESTAMP, value DOUBLE")
              .load(DEMO_IN))
    consulta = (stream.writeStream
                .option("checkpointLocation", f"{DEMO_CK}/bronze")
                .option("mergeSchema", "true")
                .trigger(availableNow=True)
                .toTable(t("demo_stream_bronze")))
    consulta.awaitTermination()


cargar_bronze()
print("filas en la tabla:", spark.table(t("demo_stream_bronze")).count())
# 10 filas, las de los dos ficheros.
# cloudFiles es Auto Loader. schemaLocation es donde guarda el esquema que deduce. schemaHints fija los tipos de las
# columnas que nos importan: sin ellos ts sería string.
# El checkpoint es otra carpeta, la de lo ya procesado. Cada stream necesita la suya.
# availableNow lee todo lo nuevo y se para, como un proceso por lotes. Sin trigger, el stream se quedaría
# encendido esperando ficheros, y el clúster con él.
# awaitTermination espera a que acabe. Sin él, la celda terminaría antes de que el stream escribiera nada.
# Va en una función porque las celdas siguientes la vuelven a lanzar.

# COMMAND ----------

# Llega un tercer fichero y se relanza la carga
lote("lote_03", 3)
cargar_bronze()
print("filas en la tabla:", spark.table(t("demo_stream_bronze")).count())
# 15, no 25: el checkpoint sabe que lote_01 y lote_02 ya se cargaron y solo lee lote_03.
# Si se ejecuta otra vez la celda sin ficheros nuevos, no entra nada.

# COMMAND ----------

display(dbutils.fs.ls(f"{DEMO_CK}/bronze"))   # lo que guarda el checkpoint
# offsets: lo que va a procesar cada ejecución. commits: lo que terminó bien. sources: la lista de ficheros ya leídos.
# Si se borra el checkpoint, el stream empieza de cero y vuelve a cargar todos los ficheros. Duplicaría la tabla.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Un campo nuevo
# MAGIC Si un día los ficheros traen un campo que no existía, lo que hace Auto Loader depende de la opción `cloudFiles.schemaEvolutionMode`:
# MAGIC
# MAGIC | Modo | El stream | La columna nueva |
# MAGIC |---|---|---|
# MAGIC | `addNewColumns` (por defecto) | Se para | Se añade al esquema. Al relanzarlo, sigue con ella |
# MAGIC | `rescue` | Sigue | No se añade. Su valor se guarda en `_rescued_data` |
# MAGIC | `failOnNewColumns` | Se para | No se añade. Sigue fallando hasta que alguien cambie el esquema o quite el fichero |
# MAGIC | `none` | Sigue | Se ignora |
# MAGIC
# MAGIC Por defecto se para a propósito, para que el cambio no pase sin que nadie se entere. En un job con reintentos, el reintento lo relanza y sigue solo.
# MAGIC
# MAGIC Auto Loader añade además la columna `_rescued_data`. Si un valor no encaja en el tipo de su columna, por ejemplo `value` llega como `"n/a"` y la columna es DOUBLE, `value` se queda a nulo y el valor original se guarda en `_rescued_data`, en un JSON con el nombre del campo y el fichero del que viene. Así no se pierde ningún dato por el camino. Si todo encaja, `_rescued_data` está a nulo.

# COMMAND ----------

lote("lote_04", 4, extra={"firmware_build": "2026.11-r7"})
try:
    cargar_bronze()
except Exception as e:
    print("El stream se ha parado por la columna nueva. Es lo esperado: se relanza en la celda siguiente.")
# Sale el aviso: Auto Loader ha visto firmware_build, lo ha apuntado en DEMO_SC y ha parado el stream.
# Es el comportamiento por defecto (schemaEvolutionMode addNewColumns). En un job, el reintento lo relanza solo.

# COMMAND ----------

cargar_bronze()                                       # al relanzarlo, Auto Loader ya conoce la columna nueva
spark.table(t("demo_stream_bronze")).printSchema()
# Aparece firmware_build. Las filas anteriores la tienen a nulo.
# mergeSchema en la escritura es lo que deja añadir la columna a la tabla Delta.
# También sale _rescued_data, a nulo en todas las filas porque todos los valores encajan en su tipo.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Un job
# MAGIC Un job ejecuta una o varias tareas (notebooks, pipelines, scripts...) en orden, con horario, reintentos y avisos. El job de la demo se crea a mano en **Jobs & Pipelines** con dos tareas: `job_demo_1_preparar` y `job_demo_2_procesar`, de esta carpeta.
# MAGIC
# MAGIC Las tareas se pasan valores con `taskValues`: una los publica y la siguiente los lee. Si una tarea falla, **Repair run** relanza solo la que ha fallado y las que dependen de ella.

# COMMAND ----------

# Así se pasan un valor: la primera tarea lo publica y la segunda lo lee.
# Fuera de un job no hay tarea anterior, así que get devuelve el debugValue.
dbutils.jobs.taskValues.set(key="lecturas", value=15)
print(dbutils.jobs.taskValues.get(taskKey="preparar", key="lecturas", debugValue=-1))
# Sale -1: fuera de un job no hay tarea "preparar", y get devuelve el debugValue. Así el notebook se puede probar suelto.
# Para enseñar el job: crearlo en Jobs & Pipelines con las dos tareas (la segunda depende de la primera), pasar
# fecha_proceso como parámetro, lanzarlo y ver el valor en la salida de la segunda tarea.
# Con fallar = si en la segunda tarea, el job falla. Se cambia a no y Repair run relanza solo esa tarea.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Un pipeline
# MAGIC En un pipeline declarativo se escribe qué tablas hay y de dónde sale cada una. Databricks deduce el orden, crea las tablas, gestiona los checkpoints y lleva la cuenta de la calidad.
# MAGIC
# MAGIC Las **expectations** son reglas sobre los datos. Se ponen encima de la tabla, y lo que pasa con las filas que no las cumplen depende de cuál se use:
# MAGIC
# MAGIC | Python | SQL | Fila que no cumple |
# MAGIC |---|---|---|
# MAGIC | `@dp.expect` | `CONSTRAINT nombre EXPECT (cond)` | Se escribe igual. Solo se cuenta |
# MAGIC | `@dp.expect_or_drop` | `CONSTRAINT nombre EXPECT (cond) ON VIOLATION DROP ROW` | Se descarta y se cuenta |
# MAGIC | `@dp.expect_or_fail` | `CONSTRAINT nombre EXPECT (cond) ON VIOLATION FAIL UPDATE` | La ejecución falla y la tabla no se actualiza |
# MAGIC
# MAGIC Para poner varias reglas de una vez están `expect_all`, `expect_all_or_drop` y `expect_all_or_fail`, que reciben un diccionario `{nombre: condición}`.
# MAGIC
# MAGIC El código está en `pipeline_demo.py`, en esta carpeta: una Bronze con Auto Loader y una Silver con tres reglas, dos que descartan y una que solo avisa.

# COMMAND ----------

# Unas cuantas lecturas malas para que las reglas del pipeline tengan algo que hacer
lote("lote_05", 5)
lote("lote_nulos", 6, n=2, extra={"value": None})         # sin valor
lote("lote_centinela", 7, n=3, extra={"value": -9999})    # el -9999 del sensor
lote("lote_caliente", 8, n=1, extra={"value": 130.0})     # temperatura rara
# En total hay 31 lecturas: 25 buenas de los lotes 1 a 5, 2 sin valor, 3 con -9999 y 1 a 130 ºC.

# COMMAND ----------

# Crea el pipeline a partir de pipeline_demo.py. Si ya existe de otra pasada, lo actualiza.
import os, time
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.pipelines import PipelineLibrary, FileLibrary

w = WorkspaceClient()
NOMBRE_PIPELINE = f"demo-pipeline-{ALUMNO}"
spec = dict(
    name=NOMBRE_PIPELINE, catalog=CATALOGO, schema=ESQUEMA_PIPELINE,
    serverless=True, continuous=False, development=True,
    libraries=[PipelineLibrary(file=FileLibrary(path=os.path.join(os.getcwd(), "pipeline_demo.py")))],
    configuration={"ruta_demo": DEMO_IN},
)
ya_existe = list(w.pipelines.list_pipelines(filter=f"name LIKE '{NOMBRE_PIPELINE}'"))
if ya_existe:
    pipeline_id = ya_existe[0].pipeline_id
    w.pipelines.update(pipeline_id=pipeline_id, **spec)
else:
    pipeline_id = w.pipelines.create(**spec).pipeline_id
print("Pipeline:", f"{w.config.host}/pipelines/{pipeline_id}")
# El pipeline escribe en su propio esquema (ESQUEMA_PIPELINE): un pipeline no puede crear tablas que ya existen
# fuera de él. configuration pasa la ruta de los ficheros, que pipeline_demo.py lee con spark.conf.get.
# development=True deja el clúster encendido entre ejecuciones y no reintenta, que es lo cómodo mientras se desarrolla.

# COMMAND ----------

# Lanza el pipeline y espera a que acabe. Mientras corre, abrid el enlace de arriba para ver el grafo.
update_id = w.pipelines.start_update(pipeline_id=pipeline_id, full_refresh=True).update_id
while (estado := w.pipelines.get_update(pipeline_id=pipeline_id, update_id=update_id).update.state.value) not in ("COMPLETED", "FAILED", "CANCELED"):
    time.sleep(10)
print("Ejecución:", estado)
if estado != "COMPLETED":
    raise Exception("El pipeline no ha terminado bien. Mira el error en el enlace de arriba. "
                    "En la cuenta gratuita solo puede haber un pipeline activo: si hay otro en marcha, páralo.")
# full_refresh porque la limpieza del principio vuelve a escribir los mismos ficheros: así el pipeline los lee de nuevo.
# En el grafo salen las dos tablas unidas por una flecha. Databricks ha sacado el orden de que la Silver lee de la Bronze.

# COMMAND ----------

TABLA_PIPELINE = f"{CATALOGO}.{ESQUEMA_PIPELINE}.demo_pipeline_silver"
print("bronze:", spark.table(f"{CATALOGO}.{ESQUEMA_PIPELINE}.demo_pipeline_bronze").count())
print("silver:", spark.table(TABLA_PIPELINE).count())
# bronze: 31, todo lo que llega. silver: 26. Faltan las 2 sin valor y las 3 con -9999, que las reglas descartan
# (expect_all_or_drop). La de 130 ºC sí está: su regla es expect, que solo cuenta y avisa.

# COMMAND ----------

# MAGIC %md
# MAGIC Lo mismo que enseña la pestaña de calidad del pipeline, sacado de su registro de eventos.

# COMMAND ----------

display(spark.sql(f"""
    SELECT timestamp, details:flow_progress.data_quality.expectations AS expectations
    FROM event_log(TABLE({TABLA_PIPELINE}))
    WHERE event_type = 'flow_progress' AND details:flow_progress.data_quality IS NOT NULL
    ORDER BY timestamp DESC LIMIT 20"""))
# Por cada regla: cuántas filas pasaron y cuántas fallaron. Es lo que dibuja la pestaña de calidad.
# Con esto se puede montar una alerta o un cuadro de mando de calidad sin tocar el pipeline.
