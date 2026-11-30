# Databricks notebook source
# MAGIC %md
# MAGIC # Día 2: PySpark, rendimiento y conectividad

# COMMAND ----------

# MAGIC %run ../../labs/00_setup/00_config

# COMMAND ----------

# MAGIC %run ../00_limpieza_demos $dia="2"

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

# Copia en JSON para la demo de lectura
RUTA_JSON = f"{RUTA_VOL}/demo_dia2/json"
spark.table(t("demo_telemetria")).write.mode("overwrite").json(RUTA_JSON)

lect = spark.table(t("demo_telemetria"))
maestro = df_turbinas()
print(lect.count(), "filas en lect y", maestro.count(), "turbinas en maestro")

# Scope para la demo de secretos: el del lab 2a si ya existe y, si no, uno de prueba
from databricks.sdk import WorkspaceClient
_w = WorkspaceClient()
_scopes = [s.name for s in _w.secrets.list_scopes()]
if "kv-formacion" in _scopes and "pg-password" in [k.key for k in _w.secrets.list_secrets(scope="kv-formacion")]:
    SCOPE_DEMO = "kv-formacion"
else:
    SCOPE_DEMO = "demo-secretos"
    if SCOPE_DEMO not in _scopes:
        _w.secrets.create_scope(scope=SCOPE_DEMO)
    _w.secrets.put_secret(scope=SCOPE_DEMO, key="pg-password", string_value="valor-de-prueba")
print("Scope para la demo de secretos:", SCOPE_DEMO)


def filas_por_particion(df):
    """Cuántas filas tiene cada partición del DataFrame."""
    return df.groupBy(F.spark_partition_id().alias("particion")).count().orderBy("particion")


def cronometrar(nombre, df):
    """Hace un count de df y dice cuánto ha tardado."""
    t0 = time.time()
    df.count()
    print(f"{nombre}: {time.time() - t0:.1f} s")

# Qué contar de esta celda, sin entrar en el código:
# - Cruza las turbinas con los 1440 minutos del día: una fila por turbina y minuto.
# - wind_speed es una onda (un ciclo al día, porque 1440 / 229 es casi 2 pi) más ruido. greatest evita viento negativo.
# - power_kw sale de la fórmula física (1/2 por densidad del aire por área del rotor por v al cubo por 0,40),
#   con least para no pasar de la potencia nominal del modelo.
# - stack pasa de dos columnas a dos filas (signal, value): formato largo, como la telemetría del curso.
# - El filtro % 4 deja 60 de las 240 turbinas, 36 de ellas de P01. 60 x 1440 x 2 = 172.800 filas.
# - El scope de secretos: si ya hicisteis el lab 2a se usa kv-formacion. Si no, se crea demo-secretos con un
#   valor de prueba. Se crea con el SDK porque dbutils no puede crear scopes.
# - filas_por_particion y cronometrar son ayudas para particiones, skew y joins.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Los datos
# MAGIC `lect` tiene una fila por turbina, minuto y señal (`wind_speed` o `power_kw`). `maestro` tiene las 240 turbinas con su parque y su modelo.

# COMMAND ----------

display(lect.limit(10))
display(maestro.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Un clúster es un driver que reparte trabajo
# MAGIC El driver recibe el código, monta el plan y lo parte en tareas. Los executors ejecutan las tareas, cada una sobre una partición de los datos, y devuelven el resultado al driver. En serverless no se ven las máquinas, pero el reparto es el mismo.

# COMMAND ----------

# 20 millones de números agrupados por su último dígito. Al driver solo vuelven 10 filas.
display(spark.range(20_000_000).groupBy((F.col("id") % 10).alias("ultimo_digito")).count())
# Cada executor genera y cuenta su trozo de números, se juntan los parciales por dígito y al driver llegan 10 filas.
# Los 20 millones nunca pasan por el driver. En See performance se ve el trabajo partido en tareas.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Qué es un DataFrame de Spark
# MAGIC Un DataFrame no lleva los datos dentro. Es un plan con un esquema: qué columnas hay, de qué tipo y cómo se obtienen las filas. Las filas están repartidas en particiones en los executors.

# COMMAND ----------

print(type(lect))
lect.printSchema()
print("particiones:", lect.select(F.spark_partition_id()).distinct().count())
# En serverless el tipo es pyspark.sql.connect.dataframe.DataFrame: el notebook es un cliente que manda el plan
# al servidor. printSchema no lee datos, solo el esquema. Contar particiones sí lanza un job.

# COMMAND ----------

# En serverless el DataFrame es de Spark Connect y no hay RDD por debajo
try:
    lect.rdd.getNumPartitions()
except Exception as e:
    print("df.rdd no funciona en serverless:", type(e).__name__)
# Por eso en el curso se cuenta con spark_partition_id y no con rdd.getNumPartitions(). En un clúster clásico
# las dos funcionan. Código que use .rdd o sparkContext no corre en serverless.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dónde se ejecuta cada línea
# MAGIC El Python de la celda corre en el driver. Las operaciones de Spark corren en los executors. `collect()` trae todas las filas al driver: con pocas filas no pasa nada, con millones el driver se queda sin memoria.

# COMMAND ----------

lect.limit(3).collect()   # pocas filas: bien
# Devuelve una lista de Row de Python. A partir de aquí ya es Python normal en el driver, sin Spark.

# COMMAND ----------

# Trae 2 millones de filas al driver. Mirad lo que tarda la celda.
filas = spark.range(2_000_000).collect()
print(f"{len(filas):,} objetos Row en la memoria del driver")
del filas
# Tarda segundos y llena la memoria del driver con 2 millones de objetos. Con una tabla de verdad, de cientos de
# millones de filas, el driver se cae. Si hay que mirar datos, limit o display. Si hay que calcular, que lo haga Spark.

# COMMAND ----------

# La suma se hace en los executors y al driver solo llega un número
spark.range(2_000_000).agg(F.sum("id")).first()[0]
# Mismos datos, mucho más rápido: cada executor suma su parte y viajan solo los parciales.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lazy evaluation: nada pasa hasta una acción
# MAGIC - **Transformaciones**: `filter`, `select`, `withColumn`, `groupBy`, `join`... Devuelven otro DataFrame y no ejecutan nada. Spark solo apunta lo que hay que hacer.
# MAGIC - **Acciones**: `count`, `show`, `display`, `collect`, `write`... Piden un resultado. En ese momento Spark junta las transformaciones pendientes en un plan, lo optimiza y lo ejecuta.
# MAGIC
# MAGIC Una cadena larga de transformaciones tarda cero segundos. El tiempo y los errores de datos aparecen en la acción.

# COMMAND ----------

# Solo transformaciones. Mirad lo que tarda la celda.
media_parque = (lect.filter(F.col("signal") == "power_kw")
                    .groupBy("park_id").agg(F.avg("value").alias("media")))
# Instantáneo y sin job. media_parque es la receta, no el resultado.

# COMMAND ----------

# La acción: ahora se lee la tabla, se filtra y se agrupa
media_parque.show()
# Aquí aparece el tiempo. Ventaja de esperar a la acción: Spark ve el plan entero y puede optimizarlo junto,
# que es lo que hace Catalyst en la celda siguiente.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Catalyst: el optimizador que reescribe tu código
# MAGIC Antes de ejecutar, Catalyst reescribe el plan. Mueve los filtros lo más cerca posible de la lectura, quita las columnas que no se usan y elige cómo hacer cada join. Tú dices qué quieres y él decide cómo.
# MAGIC
# MAGIC Aquí el filtro está escrito después del `groupBy`. Mirad dónde lo pone Catalyst.

# COMMAND ----------

(lect.groupBy("park_id").agg(F.avg("value"))
     .filter("park_id = 'P03'")).explain("formatted")
# El filtro aparece abajo, pegado a la lectura (y como PushedFilters / DataFilters en el scan), antes de agregar.
# Puede moverlo porque filtra por la clave de agrupación: quitar antes las filas de otros parques no cambia el
# resultado de P03, y así se agrega una sexta parte de los datos. Además el scan solo lee park_id y value.
# "formatted" separa el árbol de los detalles de cada nodo y se lee mejor que el explain normal.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Leer y escribir con la API de DataFrames
# MAGIC El mismo JSON leído dos veces: dejando que Spark adivine el esquema y dándoselo escrito. Mirad lo que tarda cada celda y qué tipos salen.

# COMMAND ----------

# Lee el JSON de RUTA_JSON sin esquema y enseña el esquema con printSchema.
inferido = spark.read.json(RUTA_JSON)
inferido.printSchema()
# Tarda porque Spark lee todos los ficheros para adivinar los tipos, aunque no hemos pedido datos.
# ts sale como string (JSON no tiene tipo fecha) y las columnas en orden alfabético.

# COMMAND ----------

# Léelo otra vez con este esquema escrito y enseña el esquema:
# turbine_id STRING, park_id STRING, ts TIMESTAMP, signal STRING, value DOUBLE
explicito = spark.read.schema("turbine_id STRING, park_id STRING, ts TIMESTAMP, signal STRING, value DOUBLE").json(RUTA_JSON)
explicito.printSchema()
# Casi instantáneo: con el esquema dado no hay nada que leer hasta la primera acción.
# En producción el esquema se escribe: tipos correctos y, si llega un fichero distinto, no cambia sin avisar.
# El esquema se puede dar como texto DDL, como aquí, o con StructType. El texto es más corto de leer.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transformaciones del día a día
# MAGIC Dos DataFrames con las mismas columnas en distinto orden.

# COMMAND ----------

a = spark.createDataFrame([("WTG-0001", "P01")], "turbine_id string, park_id string")
b = spark.createDataFrame([("P02", "WTG-0002")], "park_id string, turbine_id string")
display(a)
display(b)

# COMMAND ----------

# Junta a y b con union y enséñalo.
# Después júntalos con unionByName y compara.
display(a.union(b))
display(a.unionByName(b))
# union junta por posición, como UNION ALL en SQL: P02 acaba en turbine_id y nadie avisa, porque las dos son string.
# unionByName junta por nombre de columna. Con allowMissingColumns=True además rellena con nulos las que falten.
# Ninguno de los dos quita duplicados. Para eso, distinct() detrás.

# COMMAND ----------

# MAGIC %md
# MAGIC Texto que debería ser un número.

# COMMAND ----------

crudo = spark.createDataFrame([("12.5",), ("N/A",), ("-9999",)], "v string")
display(crudo)

# COMMAND ----------

# Añade v_double: v pasado a double con try_cast.
display(crudo.withColumn("v_double", F.expr("try_cast(v AS double)")))
# Con cast normal, N/A rompe la consulta entera en serverless (modo ANSI). try_cast deja nulo.
# El -9999 sí es un número válido y pasa tal cual. Quitarlo es otro paso, el de la celda siguiente.

# COMMAND ----------

# MAGIC %md
# MAGIC `transform` encadena funciones que reciben un DataFrame y devuelven otro. Cada paso queda en una función pequeña con nombre, que el viernes se puede testear.

# COMMAND ----------

muestra = spark.createDataFrame([("WTG-0001", 2840.0), ("WTG-0002", -9999.0)], "turbine_id string, value double")
display(muestra)

# COMMAND ----------

# Escribe dos funciones que reciben un DataFrame y devuelven otro:
# quitar_centinelas: value a nulo cuando vale -9999.
# a_mw: añade value_mw = value / 1000.
# Aplícalas a muestra, una detrás de otra, con transform.
def quitar_centinelas(df):
    return df.withColumn("value", F.when(F.col("value") != -9999, F.col("value")))


def a_mw(df):
    return df.withColumn("value_mw", F.col("value") / 1000)


display(muestra.transform(quitar_centinelas).transform(a_mw))
# when sin otherwise devuelve nulo si no se cumple: el -9999 pasa a nulo y su value_mw también.
# transform(f) es lo mismo que f(muestra), pero deja leer la cadena de izquierda a derecha.
# Cada función se puede probar sola con un DataFrame de dos filas. Es lo que se hace el viernes con pytest.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tipos de join que vais a usar
# MAGIC Dos lecturas: WTG-0001 está en el maestro y WTG-0999 no.

# COMMAND ----------

huerfana = spark.createDataFrame([("WTG-0001", 1.0), ("WTG-0999", 2.0)], "turbine_id string, value double")
display(huerfana)

# COMMAND ----------

# Con left_semi contra maestro, saca las lecturas cuya turbina está en el maestro.
# Con left_anti, las huérfanas.
display(huerfana.join(maestro, "turbine_id", "left_semi"))
display(huerfana.join(maestro, "turbine_id", "left_anti"))
# Los dos devuelven solo columnas de la izquierda. left_semi es un filtro "existe en", no trae nada del maestro
# y no duplica filas aunque haya varias parejas. Un inner traería las columnas del maestro y sí podría duplicar.
# left_anti es el "no existe en": la forma de encontrar lecturas de turbinas que no están dadas de alta.

# COMMAND ----------

# MAGIC %md
# MAGIC ## PySpark o SQL: el mismo motor
# MAGIC La misma consulta escrita en PySpark y en SQL acaba en el mismo plan.

# COMMAND ----------

lect.filter("signal = 'power_kw'").groupBy("park_id").agg(F.avg("value")).explain()
spark.sql(f"SELECT park_id, avg(value) FROM {t('demo_telemetria')} WHERE signal = 'power_kw' GROUP BY park_id").explain()
# Los dos planes físicos son iguales: las dos APIs construyen el mismo plan lógico y Catalyst lo optimiza igual.
# No hay una más rápida que otra. Se elige por lo que se lea mejor en cada caso.

# COMMAND ----------

# MAGIC %md
# MAGIC Los valores que llegan de fuera se pasan a `spark.sql` como parámetros, no pegados en el texto con un f-string.

# COMMAND ----------

# Con spark.sql, cuenta las filas de demo_telemetria de un parque.
# El parque va como parámetro :parque y su valor (P01) en args.
display(spark.sql(f"SELECT park_id, count(*) AS filas FROM {t('demo_telemetria')} WHERE park_id = :parque GROUP BY park_id",
                  args={"parque": "P01"}))
# Con un f-string, un valor como "P01' OR '1'='1" cambiaría la consulta (inyección SQL). Como parámetro es solo un valor.
# Los parámetros sirven para valores, no para nombres de tabla. Por eso la tabla sigue con f-string, porque la
# ponemos nosotros. Si el nombre viniera de fuera, se usaría IDENTIFIER(:tabla).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transformaciones narrow y wide
# MAGIC - **Narrow**: cada partición se procesa sola, sin mirar las demás. `filter`, `select`, `withColumn`. Son baratas.
# MAGIC - **Wide**: necesitan juntar filas de particiones distintas, así que Spark las vuelve a repartir entre las máquinas. Eso es el **shuffle**: escribir a disco, mandar por la red y volver a leer. `groupBy`, `join`, `orderBy`, `distinct`, `repartition`.
# MAGIC
# MAGIC En el plan el shuffle aparece como `Exchange`.

# COMMAND ----------

# Narrow: sin Exchange
lect.filter("signal = 'power_kw'").withColumn("mw", F.col("value") / 1000).explain()
# Lectura, filtro y proyección. Cada partición va de principio a fin sin hablar con las demás.
# Con Photon los nodos se llaman PhotonScan, PhotonFilter, PhotonProject.

# COMMAND ----------

# Wide: Exchange hashpartitioning(park_id)
lect.groupBy("park_id").count().explain()
# Agregado en dos pasos: HashAggregate parcial en cada partición, Exchange hashpartitioning(park_id) para que cada
# parque acabe en una sola partición, y HashAggregate final que suma los parciales. Como se cuenta antes de mover,
# por la red viajan 6 números por partición y no todas las filas. Con Photon: PhotonShuffleExchange y PhotonGroupingAgg.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cómo ejecuta Spark un join
# MAGIC - **Sort-merge**: reparte las dos tablas por la clave (shuffle en los dos lados), ordena cada partición y las cruza. Vale para dos tablas grandes.
# MAGIC - **Broadcast**: copia la tabla pequeña entera a cada máquina y cruza ahí cada partición de la grande. La grande no se mueve. Solo vale si la pequeña cabe en memoria.
# MAGIC
# MAGIC Spark hace broadcast solo cuando ve que una tabla es pequeña. Aquí forzamos cada forma para ver los dos planes. Los tiempos los comparamos más abajo, con una tabla grande.

# COMMAND ----------

lect.join(maestro.hint("merge"), "turbine_id").explain()   # hint("merge") obliga a hacer sort-merge
# SortMergeJoin con un Exchange hashpartitioning(turbine_id) y un Sort en cada lado.
# Sin el hint, Spark haría broadcast él solo porque el maestro es pequeño.

# COMMAND ----------

lect.join(F.broadcast(maestro), "turbine_id").explain()    # broadcast() obliga a copiar el maestro
# BroadcastHashJoin. Solo el maestro tiene BroadcastExchange. El lado de lect no tiene Exchange: no se mueve.
# Spark hace broadcast solo por debajo de spark.sql.autoBroadcastJoinThreshold (10 MB por defecto), y AQE puede
# cambiar a broadcast a mitad de consulta si ve que un lado ha salido pequeño.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Particiones: repartition y coalesce
# MAGIC Cada partición la procesa una tarea, y las tareas van en paralelo.
# MAGIC - `repartition(n)` reparte las filas en n particiones parejas. Hace shuffle.
# MAGIC - `coalesce(n)` junta particiones que ya existen para bajar a n. No hace shuffle, pero solo sirve para bajar.

# COMMAND ----------

display(filas_por_particion(lect))                               # como viene de la tabla
# Una tabla pequeña suele venir en pocos ficheros y por tanto en pocas particiones. Spark parte la lectura por
# ficheros y por tamaño (unos 128 MB por partición), no por número de filas.

# COMMAND ----------

display(filas_por_particion(lect.repartition(50)))               # 50 particiones parejas
# Unas 3.456 filas en cada una. Sin columna, repartition reparte en round-robin y salen parejas.
# Para 172.800 filas, 50 particiones son demasiadas: cada tarea tiene más coste de arranque que trabajo.

# COMMAND ----------

display(filas_por_particion(lect.repartition(50).coalesce(2)))   # junta las 50 en 2 sin volver a repartir
# coalesce pega particiones vecinas en la misma tarea, sin shuffle. Uso típico: bajar particiones antes de
# escribir para no dejar cientos de ficheros pequeños. Si hay que subir o equilibrar, repartition.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Caché: cuándo sí y cuándo no
# MAGIC `cache()` guarda un DataFrame en la memoria de los executors para no recalcularlo. Compensa cuando se usa varias veces y cuesta calcularlo. No compensa si se usa una vez o si se lee directamente de una tabla.

# COMMAND ----------

try:
    lect.cache().count()
    print("cache() aceptado en este cómputo")
except Exception as e:
    print("En serverless no hay caché de DataFrames:", str(e).splitlines()[0][:150])
# cache también es lazy: no guarda nada hasta la primera acción, por eso va con un count detrás.
# En serverless no está. Databricks ya guarda en disco local los ficheros que lee (disk cache), así que releer
# una tabla Delta es rápido sin hacer nada. En un clúster clásico, al acabar se libera con unpersist().
# Error típico: cachear todo "por si acaso". Ocupa memoria que necesitan los joins y los agregados.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data skew: cuando una tarea hace todo el trabajo
# MAGIC Hay skew cuando una clave tiene muchas más filas que las demás. Al repartir por esa clave, en un `groupBy` o en un `join`, todas sus filas van a la misma partición. Esa tarea tarda mucho más y el resto del clúster se queda esperando. Más particiones no lo arreglan, porque una clave siempre cae entera en una sola.

# COMMAND ----------

# Una tabla grande: 10 millones de filas, el 70 % de P01 y el resto repartido entre P02 y P06
grande = (spark.range(10_000_000)
          .withColumn("park_id", F.when(F.rand(1) < 0.7, "P01")
                      .otherwise(F.concat(F.lit("P0"), (F.rand(2) * 5 + 2).cast("int").cast("string")))))
display(grande.groupBy("park_id").count().orderBy("park_id"))
# P01 con unos 7 millones y cada uno de los otros con unos 600.000.
# rand(2) * 5 + 2 va de 2 a 6,99 y al pasarlo a int queda 2, 3, 4, 5 o 6. De ahí P02 a P06.

# COMMAND ----------

# Repartida por park_id en 8 particiones: todo P01 cae en la misma
display(filas_por_particion(grande.repartition(8, "park_id")))
# Con columna, repartition reparte por hash de la clave: misma clave, misma partición. Una se lleva 7 millones.
# Solo hay 6 claves, así que como mucho 6 particiones tienen datos, y dos parques pueden caer en la misma.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cómo se arregla el skew, en este orden
# MAGIC 1. **AQE**. La ejecución adaptativa parte las particiones demasiado grandes de un sort-merge join. En serverless está siempre activa.
# MAGIC 1. **Broadcast**, si un lado del join es pequeño. La tabla grande no se reparte, así que el skew no importa.
# MAGIC 1. **Salting**, si los dos lados son grandes. Se añade a la clave un número aleatorio (la sal) para partir la clave dominante en varias particiones. El lado pequeño se replica una vez por cada valor de la sal.

# COMMAND ----------

# Tarifas por parque: 6 filas
tarifas = spark.createDataFrame([(f"P0{i}", 50.0 + i) for i in range(1, 7)], "park_id string, precio double")
display(tarifas)

# COMMAND ----------

cronometrar("sort-merge", grande.join(tarifas.hint("merge"), "park_id"))
cronometrar("broadcast ", grande.join(F.broadcast(tarifas), "park_id"))
# El sort-merge mueve los 10 millones de filas por la red y P01 va entero a una tarea. El broadcast manda 6 filas
# a cada máquina y cada partición de grande se cruza donde está.
# AQE puede partir la partición de P01 (skew join) y entonces el sort-merge no sale tan malo. Aun así mueve
# todas las filas, y el broadcast gana. Si la diferencia sale pequeña, subir grande a 30 millones.

# COMMAND ----------

# Salting: P01 se parte en 8 trozos según la sal
N_SAL = 8
grande_sal = grande.withColumn("sal", (F.rand(4) * N_SAL).cast("int"))
display(filas_por_particion(grande_sal.repartition(8, "park_id", "sal")))
# Ahora la clave es (park_id, sal): P01 son 8 claves distintas de unos 875.000 cada una y el reparto sale parejo.
# Para el join, tarifas tiene que tener cada parque 8 veces, una por sal (crossJoin con spark.range(N_SAL)), y se
# une por park_id y sal. Lo hacen completo en el lab 2b.
# Coste: el lado pequeño crece N_SAL veces. Con un lado pequeño de verdad, broadcast es más simple y mejor.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Spill, Out of Memory y Spark UI
# MAGIC - **Spill**: una tarea no cabe en memoria, Spark escribe parte a disco y sigue. Funciona, pero va mucho más lento. Suele venir de particiones demasiado grandes o de skew.
# MAGIC - **Out of Memory**: ni así cabe y la tarea falla. En el driver pasa con un `collect` grande o con un broadcast de una tabla que no es pequeña.
# MAGIC - En un clúster clásico se ve en el **Spark UI**, pestaña Stages: spill a memoria y a disco, y la duración máxima de las tareas frente a la mediana. En serverless no hay Spark UI. Debajo de cada celda está **See performance**, que abre el Query Profile.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Secretos: ninguna contraseña en el código
# MAGIC Las contraseñas se guardan en un scope de secretos y el código solo pide el valor por su nombre. Así no acaban en el notebook, en Git ni en el historial.

# COMMAND ----------

# Lista los scopes que hay, las claves de SCOPE_DEMO y saca el valor de pg-password con print.
display(dbutils.secrets.listScopes())
display(dbutils.secrets.list(SCOPE_DEMO))
print(dbutils.secrets.get(SCOPE_DEMO, "pg-password"))
# list enseña los nombres de las claves, nunca los valores.
# get devuelve el valor de verdad, pero el notebook lo enseña como [REDACTED] para que no quede en la salida.
# El uso normal es pasarlo directamente, por ejemplo como password de una conexión JDBC, sin imprimirlo.
# Los scopes se crean con el CLI, el SDK o la API (como en la preparación). Pueden estar respaldados por Azure Key Vault.
