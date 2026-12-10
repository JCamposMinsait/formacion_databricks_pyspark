# Lab 5a · Del módulo a la wheel y al bundle (~55 min)

Vas a trabajar como en un proyecto de verdad. Las funciones de limpieza van en un paquete de Python, con sus tests. Cada vez que el paquete cambia, pasas los tests, construyes una wheel con una versión nueva y la pruebas. Al final, un job desplegado con un bundle ejecuta la wheel sin ningún notebook por medio.

Todo el setup está en el `README.md` de `proyecto_eolica`.

## 1 · Tu repositorio (10 min)
Sigue los apartados 1 y 2 del README para crear tu repo `proyecto-eolica` en GitHub desde la plantilla y conectarlo como Git folder en Databricks.

Abre `src/eolica/__init__.py`: la versión del paquete es `0.1.0`. Después abre `pyproject.toml` y mira tres cosas: el nombre del paquete, que la versión se lee de `__init__.py` y el punto de entrada `limpiar`, que es lo que llamará el job.

## 2 · Versión 0.1.0: la primera función (15 min)
1. En `src/eolica/limpieza.py`, completa `a_mw`. Tiene que devolver el DataFrame con una columna nueva, `potencia_mw`, que es la columna indicada dividida entre 1000.
2. En `tests/test_limpieza.py`, completa `test_a_mw`. Una lectura de 4500 kW tiene que dar 4.5 MW.
3. Ejecuta `notebooks/1_probar`. Tienen que pasar los dos tests.
4. Ejecuta `notebooks/2_construir_wheel`. Vuelve a pasar los tests, construye `eolica-0.1.0-py3-none-any.whl` y la deja en tu volume. Al final imprime tu catálogo y tu esquema.
5. En `notebooks/3_usar_wheel`, pon en el `%pip install` la ruta de la wheel y ejecuta el notebook entero. Tiene que decir `eolica 0.1.0` y enseñar la potencia en MW.
6. Haz Commit & Push con el mensaje `Versión 0.1.0: a_mw` (apartado 3 del README).

## 3 · Versión 0.2.0: una función nueva (10 min)
Algunos sensores mandan potencias negativas pequeñas cuando la turbina está parada, y se quiere una función que las ponga a cero.

1. Primero el test. Añade `quitar_negativos` al import de `tests/test_limpieza.py` y este test al final, completando los `___`:

   ```python
   def test_quitar_negativos(spark):
       entrada = spark.createDataFrame([("WTG-0001", -10.0), ("WTG-0002", 500.0), ("WTG-0003", None)],
                                       "turbine_id string, value double")
       filas = {r.turbine_id: r.value for r in quitar_negativos(entrada).collect()}
       assert filas == {"WTG-0001": ___, "WTG-0002": ___, "WTG-0003": ___}
   ```

2. Ejecuta `1_probar`. Falla, porque la función todavía no existe.
3. Añade la función a `limpieza.py` y complétala hasta que el test pase:

   ```python
   def quitar_negativos(df: DataFrame, columna: str = "value") -> DataFrame:
       """Pone a cero las potencias negativas. Los nulos se quedan nulos."""
       return ___
   ```

4. Ejecuta `2_construir_wheel` sin cambiar nada más. Falla, porque la 0.1.0 ya existe y una versión publicada no se cambia.
5. Sube la versión en `__init__.py` a `0.2.0` y vuelve a construir. Es una versión menor: añade algo y lo que había sigue funcionando igual.
6. En `3_usar_wheel`, instala la 0.2.0 y comprueba que la versión ha cambiado. Añade una celda al final que use `quitar_negativos`.
7. Commit & Push: `Versión 0.2.0: quitar_negativos`.

## 4 · Versión 0.2.1: corregir un fallo (5 min)
En la Bronze hay lecturas sin turbina, con `turbine_id` nulo, y `limpiar_lecturas` las deja pasar. Es un fallo.

1. Añade este test, que lo demuestra, y comprueba con `1_probar` que falla:

   ```python
   def test_limpiar_lecturas_quita_sin_turbina(spark):
       entrada = spark.createDataFrame([
           (None, "2026-11-02 10:00:00", "power_kw", 3000.0),
           ("WTG-0001", "2026-11-02 10:00:00", "power_kw", 3200.0)], "turbine_id string, ts string, signal string, value double")
       assert limpiar_lecturas(entrada).count() == 1
   ```

2. Corrige `limpiar_lecturas` para que quite esas lecturas y vuelve a pasar los tests.
3. Sube la versión a `0.2.1`, construye y haz Commit & Push. Es un parche: corrige un fallo y todo lo demás sigue igual.

## 5 · El bundle (15 min)
1. Abre `databricks.yml` y completa los dos `___`: la versión de la wheel que ejecutará el job (`0.2.1`) y el `entry_point`, que es el nombre de la función en `[project.scripts]` de `pyproject.toml`. El esquema lo pone solo el target `dev`, con `eolica_` y tu usuario. Comprueba que coincide con el que imprimió `2_construir_wheel`.
2. Mira cómo encaja todo. La tarea es de tipo `python_wheel_task`, así que no ejecuta un notebook: llama a la función `limpiar` de `eolica/main.py`. La wheel se instala desde tu volume, con la versión de la variable, en el entorno de la tarea (`environments`), que es como se hace en serverless. Y `named_parameters` le pasa el catálogo y el esquema.
3. Despliégalo (apartado 4 del README) y ejecuta el job.
4. Cuando acabe, abre la ejecución de la tarea. En la salida sale `eolica 0.2.1: de ... a ...`, y en tu esquema está la tabla `silver_potencia_mw`.
5. Commit & Push: `Bundle con el job de la wheel`.

## 6 · Retos
Van de menos a más.

1. Cambia `version_eolica` a `0.1.0`, despliega y ejecuta el job. ¿Qué versión sale en la salida? ¿Por qué funciona aunque la 0.1.0 no tenga `quitar_negativos`?
2. Haz que el job también quite los negativos. Cambia `main.py`, decide qué versión le toca, constrúyela y despliega el job con ella.
3. Un cambio que rompe: haz que `a_mw` pida siempre la columna, sin valor por defecto. ¿Qué versión le toca? Arregla todo lo que la llamaba sin columna, pasa los tests y construye.
4. Añade al job una segunda tarea, `resumen`, que guarde en la tabla `resumen_potencia` la potencia media en MW de cada turbina. Los pasos están justo debajo.

### Reto 4 paso a paso
La tarea nueva lee `silver_potencia_mw`, que es la tabla que deja `limpiar`. Por eso tiene que esperar a que `limpiar` acabe.

1. En `main.py`, añade `from pyspark.sql import functions as F` con los demás imports. Después, debajo de `limpiar`, añade esta función y completa los `___`. El principio es igual que el de `limpiar`, porque recibe los mismos parámetros.

   ```python
   def resumir():
       parser = argparse.ArgumentParser()
       parser.add_argument("--catalogo", required=True)
       parser.add_argument("--esquema", required=True)
       args = parser.parse_args()

       spark = SparkSession.builder.getOrCreate()
       origen = f"{args.catalogo}.{args.esquema}.silver_potencia_mw"
       destino = f"{args.catalogo}.{args.esquema}.resumen_potencia"
       print(f"eolica {eolica.__version__}: de {origen} a {destino}")
       (spark.table(origen).groupBy(___)
           .agg(F.round(F.avg(___), 3).alias("mw_medio"))
           .write.mode("overwrite").saveAsTable(destino))
   ```

2. En `pyproject.toml`, en `[project.scripts]`, añade debajo de `limpiar` una línea igual para `resumir`, que apunte a `eolica.main:resumir`. Es el nombre que usará la tarea nueva.
3. Sube la versión en `__init__.py`. Añades una función sin romper nada, así que es una versión menor: sube el número del medio y pon el último a cero. De la 0.2.1 pasarías a la 0.3.0. Pasa los tests y construye la wheel con `2_construir_wheel`.
4. En `databricks.yml`, pon la versión nueva en `version_eolica` y añade la tarea debajo de la de `limpiar`, con el guion a la misma altura. Completa los `___`:

   ```yaml
           - task_key: resumen
             depends_on:
               - task_key: ___          # la tarea a la que espera
             environment_key: entorno
             python_wheel_task:
               package_name: eolica
               entry_point: ___         # el nombre que le has dado en [project.scripts]
               named_parameters:
                 catalogo: ${var.catalogo}
                 esquema: ${var.esquema}
   ```

5. Despliega y ejecuta el job. En la ejecución salen dos tareas, una detrás de otra, y en tu esquema aparece `resumen_potencia` con una fila por turbina.
6. Commit & Push con la versión en el mensaje.
