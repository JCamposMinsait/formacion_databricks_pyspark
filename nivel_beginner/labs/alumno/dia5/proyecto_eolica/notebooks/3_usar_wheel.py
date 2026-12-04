# Databricks notebook source
# MAGIC %md
# MAGIC # 3 · Usar la wheel
# MAGIC
# MAGIC Instala una versión de la wheel en este notebook y usa sus funciones sobre tu Bronze. Aquí el código no se lee de `src`: viene del fichero `.whl` instalado, como cualquier librería.
# MAGIC
# MAGIC Si tu catálogo no es `formacion`, cámbialo en el cuadro de arriba.

# COMMAND ----------

import re

dbutils.widgets.text("catalogo", "formacion")
catalogo = dbutils.widgets.get("catalogo")
usuario = spark.sql("SELECT current_user()").first()[0]
esquema = "eolica_" + re.sub(r"[^a-z0-9]", "_", usuario.split("@")[0].lower())

print("Wheels en tu volume:")
for f in dbutils.fs.ls(f"/Volumes/{catalogo}/{esquema}/landing/wheels"):
    print(f.path.replace("dbfs:", ""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Ahora tú
# MAGIC Cambia `___` por la ruta completa de la versión que quieras instalar. Sale en la celda de arriba.

# COMMAND ----------

# MAGIC %pip install ___

# COMMAND ----------

dbutils.library.restartPython()      # para que Python cargue la versión recién instalada aunque ya tuviera otra

# COMMAND ----------

import re

import eolica
from eolica.limpieza import a_mw, limpiar_lecturas

print("eolica", eolica.__version__, "desde", eolica.__file__)

catalogo = dbutils.widgets.get("catalogo")
usuario = spark.sql("SELECT current_user()").first()[0]
esquema = "eolica_" + re.sub(r"[^a-z0-9]", "_", usuario.split("@")[0].lower())

lecturas = spark.table(f"{catalogo}.{esquema}.bronze_telemetria").filter("signal = 'power_kw'").limit(1000)
display(a_mw(limpiar_lecturas(lecturas)))
