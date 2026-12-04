# proyecto_eolica

Es el proyecto del día 5. Tiene las funciones de limpieza de la telemetría en un paquete de Python, `eolica`, con sus tests, tres notebooks para probarlo, construir la wheel y usarla, y un bundle con el job que ejecuta la wheel.

```
proyecto_eolica/
├── src/eolica/
│   ├── __init__.py            la versión del paquete
│   ├── limpieza.py            las funciones
│   └── main.py                lo que ejecuta el job
├── tests/                      los tests de pytest
├── notebooks/
│   ├── 1_probar.py            pasa los tests
│   ├── 2_construir_wheel.py   construye la wheel y la deja en tu volume
│   └── 3_usar_wheel.py        instala una versión de la wheel y la usa
├── pyproject.toml              describe el paquete: nombre, versión y punto de entrada
└── databricks.yml              el bundle: el job que ejecuta la wheel
```

## 1 · Tu repositorio en GitHub

Abre https://github.com/JCamposMinsait/proyecto-eolica-plantilla, pulsa **Use this template → Create a new repository**, ponle de nombre `proyecto-eolica`, déjalo privado y créalo.

Es un repositorio tuyo, sin ningún enlace con el del curso. Lo que cambies se queda en él.

## 2 · Conectar Databricks con GitHub

1. En Databricks, arriba a la derecha, tu usuario → **Settings → Linked accounts → Add Git credential**.
2. Elige **GitHub**, pulsa **Link Git account** y autoriza la aplicación de Databricks en GitHub, dándole acceso a `proyecto-eolica`.
3. **Workspace → Create → Git folder**, pega la URL de tu repositorio y pulsa **Create Git folder**.

Ya tienes el repo dentro de Databricks: el Git folder es una copia, como un `git clone`. Lo que cambies ahí se sube a GitHub con un commit.

Si no consigues enlazar la cuenta, crea el Git folder con la URL de la plantilla. Puedes hacer todo el lab, pero no podrás subir los cambios a GitHub.

## 3 · Guardar los cambios en Git

1. Pulsa el botón de Git del Git folder, arriba, el que tiene el nombre de la rama (`main`).
2. Revisa los ficheros que has cambiado.
3. Escribe un mensaje que diga qué has hecho, por ejemplo `Versión 0.1.0: a_mw`, y pulsa **Commit & Push**.

Haz un commit con cada versión. Así el historial de GitHub cuenta cómo ha ido cambiando el paquete.

## 4 · Desplegar el bundle

1. Abre `databricks.yml` en el Git folder.
2. Abre el panel **Deployments** del bundle (el icono del cohete), elige el target `dev` y pulsa **Deploy**.
3. En **Jobs & Pipelines** sale el job `[dev tu_usuario] limpieza-eolica`. Ábrelo y pulsa **Run now**.

Si tienes la CLI de Databricks en tu ordenador, lo mismo se hace desde la carpeta del repo con `databricks bundle validate`, `databricks bundle deploy` y `databricks bundle run limpieza_eolica`.

## Pasar los tests en tu ordenador (opcional)

Con Python 3.11 y Java 17: `pip install -r requirements.txt` y `pytest -v`.
