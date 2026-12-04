# Databricks notebook source
# MAGIC %md
# MAGIC # 2 · Construir la wheel
# MAGIC
# MAGIC Construye la wheel del paquete `eolica` con la versión que pone `src/eolica/__init__.py` y la deja en tu volume, en `landing/wheels`. Antes pasa los tests con `1_probar`. Si alguno falla, o si esa versión ya existe, no construye nada.
# MAGIC
# MAGIC Si tu catálogo no es `formacion`, cámbialo en el cuadro de arriba.

# COMMAND ----------

import glob
import os
import re
import shutil
import subprocess
import sys

dbutils.widgets.text("catalogo", "formacion")
catalogo = dbutils.widgets.get("catalogo")
usuario = spark.sql("SELECT current_user()").first()[0]
esquema = "eolica_" + re.sub(r"[^a-z0-9]", "_", usuario.split("@")[0].lower())
destino = f"/Volumes/{catalogo}/{esquema}/landing/wheels"

dbutils.notebook.run("1_probar", 600)            # si algún test falla, la celda se para aquí
print("Tests superados")

proyecto = os.path.dirname(os.getcwd())
trabajo = "/tmp/construir_eolica"
shutil.rmtree(trabajo, ignore_errors=True)
shutil.copytree(proyecto, trabajo, ignore=shutil.ignore_patterns("notebooks", "tests", "__pycache__", ".databricks"))
r = subprocess.run([sys.executable, "-m", "pip", "wheel", trabajo, "--no-deps", "-w", f"{trabajo}/dist"],
                   capture_output=True, text=True)
if r.returncode != 0:
    print(r.stdout[-3000:], r.stderr[-3000:])
    raise RuntimeError("No se ha podido construir la wheel")

nombre = os.path.basename(glob.glob(f"{trabajo}/dist/*.whl")[0])
os.makedirs(destino, exist_ok=True)
if os.path.exists(f"{destino}/{nombre}"):
    raise RuntimeError(f"{nombre} ya está en el volume. Para una wheel nueva, sube la versión en src/eolica/__init__.py")
shutil.copy(f"{trabajo}/dist/{nombre}", destino)

print("Wheel construida:", f"{destino}/{nombre}")
print("Tu catálogo:", catalogo, "  Tu esquema:", esquema)
