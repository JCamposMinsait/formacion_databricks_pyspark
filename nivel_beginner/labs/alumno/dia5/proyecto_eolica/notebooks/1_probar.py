# Databricks notebook source
# MAGIC %md
# MAGIC # 1 · Probar el paquete
# MAGIC
# MAGIC Pasa con pytest los tests de la carpeta `tests` contra el código de `src`. Ejecútalo cada vez que cambies una función. El notebook `2_construir_wheel` también lo lanza antes de construir, y si algún test falla no construye nada.

# COMMAND ----------

# MAGIC %pip install pytest==8.3.4 -q

# COMMAND ----------

import importlib
import os
import sys

import pytest

proyecto = os.path.dirname(os.getcwd())          # la carpeta del repo, una por encima de notebooks
sys.dont_write_bytecode = True                   # que no deje carpetas __pycache__ en el repo

# Olvida lo que Python ya hubiera cargado del proyecto, para que lea siempre lo último que has guardado
for nombre, modulo in list(sys.modules.items()):
    if (getattr(modulo, "__file__", None) or "").startswith(proyecto):
        del sys.modules[nombre]
importlib.invalidate_caches()

resultado = pytest.main(["-v", "--capture=no", "-p", "no:cacheprovider", os.path.join(proyecto, "tests")])
if resultado != 0:
    raise AssertionError("Hay tests que fallan. Arriba sale cuál y por qué.")
print("Todos los tests pasan")
