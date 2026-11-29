# Datos del proyecto

Esta carpeta contiene los datos originales utilizados para el análisis histórico, el entrenamiento de modelos y la demostración de Structured Streaming.

## 1. Datos históricos de 2024

Procedencia: portal de datos abiertos de la Junta de Andalucía.

| Archivo | Descripción |
|---|---|
| `raw/NO2_HH_2024.csv` | Mediciones horarias históricas de NO2 durante 2024. |
| `raw/PM10_HH_2024.csv` | Mediciones horarias históricas de PM10 durante 2024. |

Los ficheros originales presentan una estructura diaria con 24 columnas de mediciones horarias (H01-H24).

Se utilizan para la primera iteración de análisis exploratorio y para el entrenamiento y evaluación de los modelos SparkML.

## 2. Datos maestros de referencia

Directorio: `raw/maestros/datos_maestros_referencia/`

| Archivo | Descripción |
|---|---|
| `Listado_estaciones.xlsx` | Referencia de estaciones de medición. |
| `Listado_parametros.xlsx` | Referencia de parámetros de calidad del aire. |
| `Listado_tecnicas_de_medida.xlsx` | Referencia de técnicas de medida. |

Estos ficheros permiten identificar las estaciones y los parámetros utilizados en el procesamiento histórico.

## 3. Datos para Structured Streaming

Archivo: `raw/actual/MA_20261123.csv`

Fuente: Junta de Andalucía.

[Descargar fichero original](https://www.juntadeandalucia.es/medioambiente/atmosfera/informes_siva/cuantitativo/2026/MA_20261123.csv)

Corresponde a mediciones horarias del 23 de noviembre de 2026.

Se utiliza para preparar los 24 ficheros horarios que alimentan la simulación de ingesta progresiva mediante Spark Structured Streaming.

Se seleccionan las cinco estaciones de Málaga capital y los contaminantes NO2 y PM10.

## 4. Tratamiento de los datos

Los ficheros originales se conservan sin modificar.

Los procesos de limpieza, filtrado y transformación se realizan mediante los scripts disponibles en `src/`.

Los datos procesados y los resultados generados durante las ejecuciones se almacenan en otras carpetas del proyecto y no se incluyen en este directorio.

Los CSV originales históricos se leen utilizando codificación `cp1252` debido a su formato de origen.