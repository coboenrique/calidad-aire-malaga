# AGENTS.md

## 1. Descripción del proyecto

Proyecto académico de Big Data centrado en el análisis y la predicción de la calidad del aire en Málaga.

El proyecto utiliza Python, Apache Spark, SparkML y Spark Structured Streaming para desarrollar tres bloques:

1. Procesamiento y análisis exploratorio de datos históricos.
2. Entrenamiento y evaluación de modelos predictivos.
3. Simulación de ingesta progresiva de mediciones y detección de alertas.

Los datos proceden principalmente de la Junta de Andalucía.

## 2. Tecnologías y entorno

Entorno de desarrollo:

- Sistema operativo: Windows 11.
- Python: 3.14.2.
- Java: 17.
- PySpark: 4.3.0.
- Pandas: 2.3.3.
- PyArrow: 26.0.1.
- Matplotlib.
- Pytest.
- Visual Studio Code.

El proyecto utiliza un entorno virtual Python ubicado en `.venv`.

## 3. Estructura del proyecto

- `data/raw/`: datos originales descargados.
- `data/processed/`: datos históricos procesados.
- `data/streaming/`: datos preparados para las pruebas de streaming.
- `src/`: scripts de procesamiento, análisis, entrenamiento y streaming.
- `tests/`: pruebas automatizadas.
- `reports/`: informes, métricas, gráficos y resultados.
- `models/`: modelos entrenados mediante SparkML.
- `README.md`: documentación general.
- `requirements.txt`: dependencias del proyecto.

## 4. Descripción de las iteraciones

### Iteración 1: procesamiento y análisis

Se utilizan datos horarios históricos de 2024 correspondientes a los contaminantes NO2 y PM10.

Se realizan tareas de:

- Inspección y limpieza de datos.
- Selección de estaciones de Málaga capital.
- Transformación de formato ancho a formato largo.
- Identificación de valores ausentes.
- Análisis estadístico y temporal.
- Almacenamiento en formato Parquet.
- Generación de gráficos e informes.

Los valores ausentes no deben sustituirse automáticamente por cero.

### Iteración 2: Machine Learning

Se utiliza SparkML para entrenar modelos independientes para NO2 y PM10.

Modelos implementados:

- Modelo de referencia basado en la media.
- Regresión Lineal.
- Random Forest Regressor.

Las variables utilizadas son la estación de medición, el mes, el día de la semana y la hora.

La separación de los datos es cronológica:

- Entrenamiento: enero-septiembre de 2024.
- Evaluación: octubre-diciembre de 2024.

Las métricas utilizadas son MAE, RMSE y R2.

No se deben presentar los resultados de PM10 como satisfactorios, puesto que su capacidad predictiva obtenida es limitada.

### Iteración 3: Structured Streaming

Se utiliza Spark Structured Streaming para procesar progresivamente ficheros horarios.

El funcionamiento se basa en:

- Lectura mediante `readStream`.
- Esquema explícito.
- Procesamiento mediante `foreachBatch`.
- Control de progreso mediante checkpoint.
- Simulación de ingesta de ficheros.
- Almacenamiento de mediciones y alertas en Parquet.

La simulación utiliza datos descargados de la Junta de Andalucía correspondientes al 23 de noviembre de 2026.

No existe una conexión directa en tiempo real con las estaciones de medición.

Los umbrales configurados son exclusivamente demostrativos:

- NO2: 20 µg/m³.
- PM10: 15 µg/m³.

No deben presentarse como límites legales o valores normativos.

## 5. Convenciones de desarrollo Python

Al modificar el código:

- Mantener una organización clara y modular.
- Utilizar nombres descriptivos para variables y funciones.
- Evitar duplicar lógica entre scripts.
- Incorporar comentarios cuando ayuden a comprender operaciones relevantes.
- Mantener la compatibilidad con Windows.
- Utilizar `pathlib.Path` para gestionar rutas.
- Evitar rutas absolutas dependientes de un equipo concreto.
- Mantener las versiones de las dependencias documentadas.
- No modificar datos originales.

En los scripts que utilizan PySpark en Windows, respetar la configuración de las variables de entorno `PYSPARK_PYTHON` y `PYSPARK_DRIVER_PYTHON` antes de importar PySpark.

## 6. Tratamiento de los datos

- Conservar los datos originales.
- No sustituir valores ausentes por cero.
- No eliminar valores extremos sin justificación.
- Documentar cualquier transformación realizada.
- Diferenciar claramente los datos históricos de los datos utilizados en la simulación.
- No confundir ausencia de mediciones con ausencia de contaminación.
- No atribuir causas ambientales a determinados episodios sin evidencia suficiente.

## 7. Estructura y ejecución de Streaming

Para repetir una demostración desde cero:

1. Detener cualquier proceso de Structured Streaming que esté activo.
2. Ejecutar `src/reiniciar_streaming.py` cuando se quiera eliminar el checkpoint y los resultados de una ejecución anterior.
3. Iniciar `src/streaming_calidad_aire.py`.
4. Ejecutar `src/simular_ingesta.py` desde otra terminal.
5. Esperar a que se procesen los ficheros.
6. Ejecutar `src/resumir_streaming.py` para generar los informes.

No eliminar automáticamente los checkpoints al iniciar Streaming.

Los ficheros originales preparados en `data/streaming/lotes_preparados/` deben conservarse al reiniciar una simulación.

## 8. Pruebas automatizadas

El proyecto dispone de cinco pruebas automatizadas en `tests/test_funciones.py`.

Actualmente comprueban:

- Normalización de nombres de estaciones.
- Identificación de directorios de micro-lotes que contienen archivos Parquet.
- Detección de superaciones de los umbrales de NO2 y PM10.

Para ejecutar las pruebas:

```powershell
python -m pytest -v
```

Las pruebas que utilizan Spark deben ejecutarse en una sesión local y controlar correctamente el cierre de Spark.

Cuando se modifique una función existente, comprobar que sus pruebas siguen funcionando.

Cuando se incorpore una funcionalidad nueva, añadir pruebas cuando sea posible.

No afirmar que una prueba se ha ejecutado correctamente sin haber comprobado su resultado.

## 9. Documentación

Actualizar `README.md` cuando se produzcan cambios relevantes en:

- La estructura del proyecto.
- Las tecnologías utilizadas.
- Los procesos de tratamiento de datos.
- Los modelos implementados.
- Los resultados.
- Las pruebas automatizadas.

La documentación debe describir únicamente funcionalidades realmente implementadas.

## 10. Criterios generales de modificación

Antes de modificar una parte importante del proyecto:

1. Revisar el código existente y comprender su funcionamiento.
2. Reutilizar funciones y estructuras que ya estén implementadas.
3. Evitar reescrituras innecesarias.
4. Mantener los resultados previamente obtenidos.
5. Explicar los cambios realizados.
6. Indicar los comandos necesarios para comprobarlos.
7. Ejecutar las pruebas pertinentes y comunicar sus resultados.

El objetivo es mantener un proyecto reproducible, comprensible y técnicamente coherente.