# Databricks notebook source
# MAGIC %md
# MAGIC # Día 2: PySpark y rendimiento básico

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
maestro = df_turbinas().join(df_parques().select("park_id", F.col("nombre").alias("parque")), "park_id")
print(lect.count(), "filas en lect y", maestro.count(), "turbinas en maestro")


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
# - stack pasa de dos columnas a dos filas (signal, value). Es el formato largo de la telemetría del curso.
# - El filtro % 4 deja 60 de las 240 turbinas, y 36 de ellas son de P01. 60 x 1440 x 2 = 172.800 filas.
# - filas_por_particion y cronometrar son ayudas para las secciones 5, 6 y 7.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Los datos
# MAGIC `lect` tiene una fila por turbina, minuto y señal (`wind_speed` o `power_kw`). `maestro` tiene una fila por turbina con su parque y su modelo.

# COMMAND ----------

display(lect.limit(10))
display(maestro.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Leer
# MAGIC El mismo JSON leído dos veces: dejando que Spark adivine el esquema y dándoselo escrito. Mirad lo que tarda cada celda y qué tipos salen.

# COMMAND ----------

# Lee el JSON de RUTA_JSON sin esquema y enseña el esquema con printSchema.
inferido = spark.read.json(RUTA_JSON)
inferido.printSchema()
# Tarda porque Spark lee todos los ficheros para adivinar los tipos, aunque todavía no hemos pedido datos.
# ts sale como string: JSON no tiene tipo fecha. Y las columnas salen en orden alfabético, no en el original.

# COMMAND ----------

# Léelo otra vez con este esquema escrito y enseña el esquema:
# turbine_id STRING, park_id STRING, ts TIMESTAMP, signal STRING, value DOUBLE
explicito = spark.read.schema("turbine_id STRING, park_id STRING, ts TIMESTAMP, signal STRING, value DOUBLE").json(RUTA_JSON)
explicito.printSchema()
# Casi instantáneo: con el esquema dado no hace falta leer nada hasta la primera acción.
# Los tipos y el orden son los que queremos. En producción el esquema se escribe: si un día llega un fichero
# distinto, el esquema no cambia sin que nadie se entere.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Transformar

# COMMAND ----------

# A partir de lect, paso a paso y ejecutando después de cada línea:
# 1. Quédate con las lecturas de potencia (signal igual a power_kw).
# 2. Elige turbine_id, ts y value.
# 3. Añade potencia_mw: value entre 1000, redondeado a 3 decimales.
# 4. Añade estado: ALTA por encima de 3000 kW, BAJA por encima de 0 y PARADA en el resto.
# 5. Enseña 10 filas.
display(lect
        .filter(F.col("signal") == "power_kw")
        .select("turbine_id", "ts", "value")
        .withColumn("potencia_mw", F.round(F.col("value") / 1000, 3))
        .withColumn("estado", F.when(F.col("value") > 3000, "ALTA")
                               .when(F.col("value") > 0, "BAJA")
                               .otherwise("PARADA"))
        .limit(10))
# Los paréntesis de fuera dejan partir la cadena en varias líneas, una operación por línea.
# Los when se evalúan en orden y se quedan con el primero que se cumple: 3500 es ALTA y ya no mira si es > 0.
# Por eso la condición más exigente va primero. Al revés, todo lo que pase de 0 saldría BAJA.
# limit(10) para no traer 86.400 filas a la pantalla.

# COMMAND ----------

# MAGIC %md
# MAGIC Datos sucios: cuando el sensor falla manda texto, nulos o -9999.

# COMMAND ----------

sucio = spark.createDataFrame([("WTG-0001", "12.5"), ("WTG-0002", "N/A"), ("WTG-0003", None), ("WTG-0004", "-9999")],
                              "turbine_id string, valor string")
display(sucio)

# COMMAND ----------

# Sobre sucio, añade tres columnas, una cada vez:
# como_numero: valor pasado a double con try_cast (N/A queda en nulo en vez de romper).
# sin_centinela: como_numero, pero nulo cuando vale -9999.
# con_cero: sin_centinela con los nulos cambiados por 0.
display(sucio
        .withColumn("como_numero", F.expr("try_cast(valor AS double)"))
        .withColumn("sin_centinela", F.when(F.col("como_numero") != -9999, F.col("como_numero")))
        .withColumn("con_cero", F.coalesce("sin_centinela", F.lit(0.0))))
# try_cast: con un cast normal, N/A rompe la consulta entera en serverless (modo ANSI). try_cast deja nulo.
# Va dentro de F.expr porque así se puede escribir cualquier expresión de SQL tal cual.
# when sin otherwise devuelve nulo cuando no se cumple, y así desaparece el -9999. El nulo de WTG-0003 sigue
# nulo: comparar un nulo con -9999 no da verdadero, da nulo.
# coalesce se queda con el primer valor no nulo. Rellenar con 0 es discutible: no saber la potencia no es lo
# mismo que potencia cero, y una media con esos ceros sale más baja. Casi siempre es mejor dejar el nulo.
#
# Resultado:
# WTG-0001  12.5   12.5     12.5     12.5
# WTG-0002  N/A    null     null     0.0
# WTG-0003  null   null     null     0.0
# WTG-0004  -9999  -9999.0  null     0.0

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Agrupar y unir

# COMMAND ----------

# Guarda en potencia las lecturas de power_kw de lect.
# Saca por parque la potencia media (redondeada a 1 decimal) y el número de lecturas, ordenado por parque.
potencia = lect.filter(F.col("signal") == "power_kw")
display(potencia.groupBy("park_id")
        .agg(F.round(F.avg("value"), 1).alias("kw_medio"),
             F.count("*").alias("lecturas"))
        .orderBy("park_id"))
# Dentro de agg van todas las métricas que hagan falta, separadas por comas y cada una con su alias.
# P01 tiene muchas más lecturas que el resto: 36 turbinas x 1440 minutos = 51.840. Es el skew de la sección 6.

# COMMAND ----------

# Une potencia con maestro por turbine_id (del maestro solo turbine_id, parque y modelo)
# y saca la potencia media por parque y modelo, ordenado por los dos.
display(potencia.join(maestro.select("turbine_id", "parque", "modelo"), "turbine_id")
        .groupBy("parque", "modelo")
        .agg(F.round(F.avg("value"), 1).alias("kw_medio"))
        .orderBy("parque", "modelo"))
# Del maestro solo cogemos lo que hace falta. Los dos tienen park_id y saldría dos veces.
# Con el nombre de la columna como texto, turbine_id sale una sola vez. Con una condición del tipo
# potencia.turbine_id == maestro.turbine_id saldría repetida.
# Sin decir el tipo, el join es inner: solo quedan las lecturas cuya turbina está en el maestro.

# COMMAND ----------

# MAGIC %md
# MAGIC Una lectura de una turbina que no está en el maestro.

# COMMAND ----------

extra = spark.createDataFrame([("WTG-0999", "power_kw", 1500.0)], "turbine_id string, signal string, value double")
display(extra)

# COMMAND ----------

# Con un join left_anti contra maestro, saca las lecturas de extra cuya turbina no está en el maestro.
display(extra.join(maestro, "turbine_id", "left_anti"))
# left_anti devuelve las filas de la izquierda que no tienen pareja en la derecha, y solo con las columnas de
# la izquierda. Sirve para encontrar lecturas de turbinas que no están dadas de alta.
# Lo contrario es left_semi: las que sí tienen pareja, también sin traer columnas del maestro.

# COMMAND ----------

# MAGIC %md
# MAGIC Lo mismo en SQL. Una vista temporal deja consultar un DataFrame desde SQL mientras dura la sesión.

# COMMAND ----------

potencia.createOrReplaceTempView("potencia_v")
maestro.createOrReplaceTempView("maestro_v")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Potencia media por parque, con el nombre del parque: une potencia_v y maestro_v por turbine_id.
# MAGIC SELECT m.parque, round(avg(p.value), 1) AS kw_medio
# MAGIC FROM potencia_v p
# MAGIC JOIN maestro_v m USING (turbine_id)
# MAGIC GROUP BY m.parque
# MAGIC ORDER BY m.parque
# MAGIC -- USING (turbine_id) es lo mismo que pasar el nombre de la columna en PySpark: la columna sale una vez.
# MAGIC -- Por debajo es el mismo motor y el mismo optimizador. Se puede usar PySpark o SQL según lo que cada uno prefiera.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Lazy y planes
# MAGIC Hay dos tipos de operaciones.
# MAGIC
# MAGIC - **Transformaciones**: `filter`, `select`, `withColumn`, `groupBy`, `join`, `orderBy`... Devuelven otro DataFrame y no ejecutan nada. Spark solo apunta lo que hay que hacer.
# MAGIC - **Acciones**: `count`, `show`, `display`, `collect`, `write`... Piden un resultado. En ese momento Spark junta todas las transformaciones pendientes en un plan, lo optimiza y lo ejecuta.
# MAGIC
# MAGIC Por eso una cadena larga de transformaciones tarda cero segundos y todo el tiempo se va en la acción. Y por eso un error en los datos, como el `N/A` de antes con un cast normal, no salta hasta la acción.

# COMMAND ----------

# Tres transformaciones encadenadas. Mirad lo que tarda la celda.
plan = (lect.filter(F.col("signal") == "wind_speed")
            .withColumn("doble", F.col("value") * 2)
            .groupBy("turbine_id").agg(F.max("doble")))
# Sale al momento y sin ningún job debajo de la celda: plan es solo la receta, no tiene datos.

# COMMAND ----------

# Una acción: ahora sí se lee la tabla y se hace todo lo de arriba
plan.count()
# Aquí aparece el tiempo. Devuelve 60: cuenta los grupos, uno por turbina, no las lecturas.

# COMMAND ----------

# MAGIC %md
# MAGIC Las transformaciones también se dividen según si mueven datos o no.
# MAGIC
# MAGIC - **Narrow**: cada partición se procesa sola, sin mirar las demás. `filter`, `select`, `withColumn`. Son baratas.
# MAGIC - **Wide**: necesitan juntar filas que están en particiones distintas, así que Spark las vuelve a repartir entre las máquinas. Eso es el **shuffle**: escribir a disco, mandar por la red y volver a leer. `groupBy`, `join`, `orderBy`, `distinct`, `repartition`.
# MAGIC
# MAGIC `explain()` enseña el plan que va a ejecutar Spark. El shuffle aparece como `Exchange` y es lo primero que se busca cuando algo va lento.

# COMMAND ----------

# Narrow: en el plan no hay Exchange
lect.filter(F.col("signal") == "wind_speed").withColumn("doble", F.col("value") * 2).explain()
# El plan se lee de abajo arriba: lectura de la tabla, filtro y cálculo de la columna. Nada más.
# Con Photon los nodos se llaman Photon... (PhotonScan, PhotonFilter, PhotonProject), pero la idea es la misma.

# COMMAND ----------

# Wide: groupBy tiene que juntar las filas de cada turbina y aparece un Exchange
lect.groupBy("turbine_id").count().explain()
# Se ve el agregado en dos pasos: un HashAggregate parcial en cada partición (cuenta lo que tiene), luego el
# Exchange hashpartitioning(turbine_id) que manda cada turbina a una sola partición, y el HashAggregate final
# que suma los parciales. Contar antes de mover hace que viajen 60 números por partición, no todas las filas.
# Con Photon sale como PhotonShuffleExchange y PhotonGroupingAgg.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Particiones
# MAGIC Un DataFrame está partido en trozos llamados particiones. Cada partición la procesa una tarea y las tareas van en paralelo. Con pocas particiones se desaprovechan máquinas. Si una es mucho más grande que el resto, todas acaban esperando por ella.
# MAGIC
# MAGIC - `repartition(n)` reparte las filas en n particiones parejas. Hace shuffle.
# MAGIC - `coalesce(n)` junta particiones que ya existen para bajar a n. No hace shuffle y es más barato, pero solo sirve para bajar.

# COMMAND ----------

display(filas_por_particion(lect))                              # como viene de la tabla
# Una tabla pequeña suele venir en pocos ficheros y por tanto en pocas particiones, a veces una sola.
# Spark parte la lectura por ficheros y por tamaño, no por número de filas.

# COMMAND ----------

display(filas_por_particion(lect.repartition(8)))               # 8 particiones parejas
# Unas 21.600 filas en cada una (172.800 / 8). Sin columna, repartition reparte en round-robin, como quien
# reparte cartas, y por eso salen parejas.

# COMMAND ----------

display(filas_por_particion(lect.repartition(8).coalesce(2)))   # junta las 8 en 2 sin volver a repartir
# Unas 86.400 en cada una. coalesce pega particiones vecinas en la misma tarea, sin shuffle.
# Uso típico: bajar particiones antes de escribir para no dejar cientos de ficheros pequeños.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Skew y broadcast
# MAGIC Hay skew cuando una clave tiene muchas más filas que las demás. Al repartir por esa clave, en un `groupBy` o en un `join`, todas sus filas van a la misma partición. Esa tarea tarda mucho más y el resto del clúster se queda esperando. Poner más particiones no lo arregla, porque una clave siempre cae entera en una sola.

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
# Como solo hay 6 claves, como mucho hay 6 particiones con datos, y dos parques pueden caer en la misma.
# Con 200 particiones pasaría lo mismo: P01 seguiría entero en una.

# COMMAND ----------

# MAGIC %md
# MAGIC Spark tiene dos formas principales de hacer un join.
# MAGIC
# MAGIC - **Sort-merge**: reparte las dos tablas por la clave (shuffle en los dos lados), ordena cada partición y las cruza. Sirve para dos tablas grandes, pero sufre con el skew porque todo P01 va a la misma tarea.
# MAGIC - **Broadcast**: copia la tabla pequeña entera a cada máquina y cruza ahí cada partición de la grande. La grande no se mueve, así que no hay shuffle ni skew. Solo vale si la pequeña cabe en memoria.
# MAGIC
# MAGIC Spark hace broadcast solo cuando ve que una tabla es pequeña. Aquí forzamos cada forma para comparar.

# COMMAND ----------

# Tarifas por parque: 6 filas
tarifas = spark.createDataFrame([(f"P0{i}", 50.0 + i) for i in range(1, 7)], "park_id string, precio double")
display(tarifas)

# COMMAND ----------

cronometrar("sort-merge", grande.join(tarifas.hint("merge"), "park_id"))   # hint("merge") obliga a hacer sort-merge
cronometrar("broadcast ", grande.join(F.broadcast(tarifas), "park_id"))     # broadcast() obliga a copiar tarifas
# Sin el hint, Spark haría broadcast él solo porque tarifas es diminuta. El hint está para poder ver el sort-merge.
# El sort-merge mueve los 10 millones de filas por la red y una tarea se come los 7 millones de P01.
# El broadcast manda 6 filas a cada máquina y cada partición de grande se cruza donde está.
# Si la diferencia sale pequeña, subir grande a 30 millones y repetir.
# Pregunta habitual: Spark hace broadcast solo por debajo de spark.sql.autoBroadcastJoinThreshold (10 MB por
# defecto), y la ejecución adaptativa (AQE) puede cambiar a broadcast a mitad de consulta si ve que un lado es pequeño.

# COMMAND ----------

# El porqué está en el plan: Exchange en los dos lados contra BroadcastExchange solo en tarifas
grande.join(tarifas.hint("merge"), "park_id").explain()
grande.join(F.broadcast(tarifas), "park_id").explain()
# Primer plan: SortMergeJoin con un Exchange hashpartitioning(park_id) y un Sort en cada lado.
# Segundo plan: BroadcastHashJoin. Solo tarifas tiene BroadcastExchange. Del lado de grande no hay Exchange.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. UDF o función de Spark
# MAGIC Una UDF es una función de Python normal que Spark aplica fila a fila. Para eso manda cada fila a un proceso de Python y trae el resultado de vuelta. Las funciones de `F` se ejecutan dentro del motor, sin salir de él, y el optimizador las entiende. Calculamos la misma potencia teórica de las dos formas sobre 2 millones de velocidades de viento.

# COMMAND ----------

from pyspark.sql.functions import udf

K = 0.5 * 1.225 * math.pi * 75 ** 2 * 0.45 / 1000   # kW por (m/s)^3 con un rotor de 150 m


def potencia_teorica(v):
    return 0.0 if v < 3 else min(K * v ** 3, 4200.0)


con_udf = udf(potencia_teorica, "double")
nativa = F.when(F.col("v") < 3, 0.0).otherwise(F.least(F.lit(K) * F.pow("v", 3), F.lit(4200.0)))

datos = spark.range(2_000_000).select((F.rand(1) * 20).alias("v"))
cronometrar("UDF               ", datos.select(con_udf("v").alias("p")).filter("p > 1000"))
cronometrar("Funciones de Spark", datos.select(nativa.alias("p")).filter("p > 1000"))
# Las dos calculan lo mismo: 0 por debajo de 3 m/s (la turbina no arranca) y como mucho 4200 kW.
# La UDF tarda varias veces más: cada fila sale del motor, se convierte a objeto de Python, se calcula y vuelve.
# La nativa se queda dentro del motor (con Photon, además, en código nativo) y Spark sabe lo que hace.
# El filter "p > 1000" está para que el count no se salte el cálculo: sin él, Spark ve que p no se usa y no la calcula.
# Regla: UDF solo cuando no haya forma de hacerlo con F. Si hace falta, mejor una pandas_udf, que procesa por bloques.
