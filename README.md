
# Predicción de la calidad del aire en Málaga

## 1. Descripción del proyecto

Proyecto de análisis de la calidad del aire en Málaga mediante Apache Spark, SparkML y Structured Streaming.

El objetivo es estudiar la evolución de los principales contaminantes atmosféricos, identificar patrones temporales, desarrollar modelos predictivos y demostrar mecanismos de detección de posibles episodios de contaminación.

## 2. Alcance de la primera iteración

En esta primera iteración se ha realizado la recopilación, inspección, filtrado y análisis exploratorio de datos históricos de calidad del aire correspondientes a 2024.

Se han estudiado dos contaminantes:

- NO2: dióxido de nitrógeno.
- PM10: partículas en suspensión de diámetro aerodinámico inferior o igual a 10 micrómetros.

## 3. Fuentes de datos

Los datos proceden del portal de datos abiertos de la Junta de Andalucía.

Se han utilizado:

- Datos históricos horarios de NO2 de 2024.
- Datos históricos horarios de PM10 de 2024.
- Listado de estaciones de medición.
- Listado de parámetros.
- Listado de técnicas de medida.

## 4. Estaciones seleccionadas

Se han seleccionado cinco estaciones de Málaga capital pertenecientes a la Red de Vigilancia y Control de la Calidad del Aire:

| Estación | Código |
|----------|--------|
| Avenida Juan XXIII | 29067008 |
| Campanillas CIFA | 29067007 |
| Carranque | 29067006 |
| El Atabal | 29067005 |
| Málaga-Este | 29067009 |

Málaga-Este no presenta registros de PM10 en el fichero histórico utilizado para 2024.

## 5. Tecnologías utilizadas

- Python 3.14.2
- Java 17
- Apache Spark / PySpark 4.3.0
- Pandas 2.3.3
- PyArrow 26.0.1
- Matplotlib
- Visual Studio Code

## 6. Procesamiento realizado

Los ficheros originales presentan una estructura diaria con 24 columnas de mediciones horarias (H01-H24).

Se han realizado las siguientes operaciones:

1. Inspección de la estructura de los CSV.
2. Identificación de estaciones mediante los ficheros maestros.
3. Filtrado de las estaciones de Málaga capital.
4. Comprobación de la disponibilidad de mediciones.
5. Conversión de las 24 columnas horarias a registros individuales.
6. Construcción de fechas y variables de identificación.
7. Cálculo de estadísticas mediante Spark DataFrames.
8. Almacenamiento de los datos procesados en formato Parquet.

Los valores ausentes se han conservado como valores nulos, sin sustituirlos por cero.

## 7. Resultados iniciales

Se han obtenido:

- NO2: 41.520 registros horarios, de los cuales 40.720 son válidos.
- PM10: 33.288 registros horarios, de los cuales 32.576 son válidos.
- Resúmenes estadísticos por estación.
- Evolución mensual de los contaminantes.
- Patrones horarios.
- Comparativas entre estaciones.

Se ha observado que Avenida Juan XXIII presenta las mayores concentraciones medias de NO2 y PM10 entre las estaciones con mediciones disponibles.

También se ha detectado un incremento de PM10 durante noviembre en las cuatro estaciones con mediciones disponibles.

## 8. Calidad de los datos

Se han identificado diferencias importantes en la disponibilidad de mediciones.

En particular, la estación El Atabal presenta una cobertura de NO2 del 10,83 % en junio y del 28,36 % en julio de 2024.

Esta limitación debe tenerse en cuenta al interpretar los resultados.

No se han realizado imputaciones de valores ausentes ni se han eliminado automáticamente valores extremos.

## 9. Estructura del proyecto

```text
calidad-aire-malaga/
├── data/
│   ├── README.md
│   ├── raw/
│   │   ├── NO2_HH_2024.csv
│   │   ├── PM10_HH_2024.csv
│   │   ├── actual/
│   │   │   └── MA_20261123.csv
│   │   └── maestros/
│   │       └── datos_maestros_referencia/
│   │           ├── Listado_estaciones.xlsx
│   │           ├── Listado_parametros.xlsx
│   │           └── Listado_tecnicas_de_medida.xlsx
│   ├── processed/
│   └── streaming/
├── src/
├── tests/
│   └── test_funciones.py
├── reports/
│   ├── graficos/
│   └── graficos_sparkml/
├── models/
├── README.md
├── AGENTS.md
├── requirements.txt
└── .gitignore
```

## 10. Estado de las iteraciones

### Primera iteración: análisis y procesamiento
Completada. Se han procesado los datos históricos de 2024 mediante Apache Spark, realizando limpieza, transformación y análisis exploratorio.

### Segunda iteración: Machine Learning
Completada. Se han entrenado y evaluado modelos de regresión lineal y Random Forest mediante SparkML para NO2 y PM10.

### Tercera iteración: Structured Streaming
Completada. Se ha implementado una simulación de ingesta progresiva de mediciones mediante Spark Structured Streaming, con detección de alertas y almacenamiento en Parquet.

## 11. Ejecución

Para ejecutar el proyecto, activar el entorno virtual e instalar las dependencias:

```powershell
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

Los scripts del proyecto deben ejecutarse desde el directorio raíz del proyecto.

### 11.1. Ejecución de las pruebas automatizadas

Para ejecutar las pruebas unitarias implementadas, utilizar:

```powershell
python -m pytest -v
```

Actualmente se dispone de cinco pruebas automatizadas que comprueban la normalización de nombres de estaciones, la identificación de directorios de micro-lotes que contienen archivos Parquet y la detección de alertas.


# 12. Segunda iteración: Machine Learning con SparkML

## 12.1. Objetivo

Desarrollar modelos de Machine Learning capaces de estimar las concentraciones horarias de NO2 y PM10 en las estaciones de calidad del aire de Málaga.

Se utilizan características temporales y la estación de medición para estudiar los patrones de contaminación.

## 12.2. Preparación de características

Se han utilizado las siguientes variables:

- Estación de medición.
- Mes del año.
- Día de la semana.
- Hora del día.

Las variables temporales se han transformado mediante codificación cíclica utilizando funciones seno y coseno, mientras que la estación se ha codificado mediante One-Hot Encoding.

## 12.3. Modelos implementados

Se han entrenado dos modelos de regresión mediante SparkML:

- Regresión Lineal.
- Random Forest Regressor.

Adicionalmente, se ha utilizado un modelo de referencia basado en la media de las concentraciones del conjunto de entrenamiento.

Se han entrenado modelos independientes para NO2 y PM10.

## 12.4. Entrenamiento y evaluación

Se ha realizado una separación cronológica de los datos:

- Entrenamiento: enero-septiembre de 2024.
- Evaluación: octubre-diciembre de 2024.

Los modelos se han evaluado mediante:

- MAE: error absoluto medio.
- RMSE: raíz del error cuadrático medio.
- R2: coeficiente de determinación.

### Resultados obtenidos

| Contaminante | Modelo | MAE | RMSE | R2 |
|---|---|---:|---:|---:|
| NO2 | Media | 12.7099 | 16.6045 | -0.0052 |
| NO2 | Regresión Lineal | 11.6981 | 15.2075 | 0.1568 |
| NO2 | Random Forest | 9.9567 | 13.5888 | 0.3267 |
| PM10 | Media | 13.9375 | 19.4474 | -0.0056 |
| PM10 | Regresión Lineal | 13.7812 | 19.1179 | 0.0282 |
| PM10 | Random Forest | 13.4569 | 18.9134 | 0.0489 |

Los errores MAE y RMSE se expresan en µg/m³.

## 12.5. Conclusiones

Random Forest ha obtenido los mejores resultados para ambos contaminantes.

En NO2 se consigue una mejora apreciable respecto al modelo de referencia, con un R2 de 0.3267.

En PM10 la mejora es más reducida y el R2 obtenido es de 0.0489, lo que indica que las características utilizadas explican una parte limitada de la variabilidad observada.

El rendimiento también varía entre estaciones. Campanillas CIFA presenta los menores errores de predicción para ambos contaminantes.

Estos resultados indican que las variables temporales y la estación de medición proporcionan información útil, aunque sería interesante incorporar variables adicionales, como las condiciones meteorológicas y mediciones anteriores.

## 12.6. Artefactos generados

Se han guardado los siguientes elementos:

- Cuatro modelos entrenados mediante SparkML.
- Predicciones sobre el conjunto de evaluación.
- Tabla comparativa de métricas.
- Gráficos de comparación de modelos.
- Gráficos de valores reales frente a predicciones.
- Análisis de errores por estación.

## 12.7. Limitaciones

Los modelos utilizan únicamente variables temporales y la estación de medición.

Por tanto, se trata de una primera aproximación a la estimación de concentraciones según patrones temporales, no de un sistema completo de predicción basado en mediciones anteriores o variables meteorológicas.

La evaluación se ha realizado con datos de un único año, por lo que será interesante ampliar el análisis con nuevos periodos y características.

# 13. Tercera iteración: Structured Streaming

## 13.1. Objetivo

Implementar un sistema de procesamiento continuo de mediciones de calidad del aire mediante Apache Spark Structured Streaming.

El objetivo es procesar nuevas mediciones horarias de las estaciones de Málaga y detectar superaciones de determinados umbrales de concentración.

## 13.2. Fuente de datos

Se ha utilizado un fichero CSV de mediciones horarias de la Junta de Andalucía correspondiente al 23 de noviembre de 2026.

El fichero contiene información de distintas estaciones y contaminantes, incluyendo NO2 y PM10.

Se han seleccionado las cinco estaciones de Málaga capital.

## 13.3. Preparación de los datos

Se ha desarrollado un proceso para:

1. Inspeccionar el fichero original.
2. Normalizar nombres de columnas y valores.
3. Seleccionar las estaciones de Málaga capital.
4. Transformar los contaminantes NO2 y PM10 a formato largo.
5. Excluir mediciones ausentes.
6. Dividir los datos en 24 ficheros horarios.

Se han preparado 195 mediciones válidas.

## 13.4. Implementación de Structured Streaming

Se ha implementado Apache Spark Structured Streaming utilizando:

- spark.readStream para la ingesta.
- Esquema explícito mediante StructType.
- Procesamiento por micro-lotes.
- foreachBatch para procesar cada micro-lote.
- Checkpoint para controlar los ficheros procesados.
- Almacenamiento de resultados en formato Parquet.

La llegada de los ficheros se ha simulado mediante un programa que introduce un nuevo fichero cada tres segundos.

## 13.5. Detección de alertas

Se han definido los siguientes umbrales demostrativos:

| Contaminante | Umbral |
|---|---:|
| NO2 | 20 µg/m³ |
| PM10 | 15 µg/m³ |

Estos valores se utilizan exclusivamente para validar el funcionamiento del sistema y no representan límites legales de calidad del aire.

## 13.6. Resultados obtenidos

| Indicador | Resultado |
|---|---:|
| Ficheros recibidos | 24 |
| Micro-lotes procesados | 24 |
| Mediciones procesadas | 195 |
| Micro-lotes con alertas | 20 |
| Micro-lotes sin alertas | 4 |
| Alertas individuales generadas | 70 |

Distribución de alertas:

| Contaminante | Alertas |
|---|---:|
| NO2 | 44 |
| PM10 | 26 |
| Total | 70 |

## 13.7. Limitaciones

La demostración se ha realizado mediante simulación de llegada de ficheros horarios, utilizando datos oficiales descargados de la Junta de Andalucía.

No se ha implementado una conexión push en tiempo real.

Los umbrales utilizados son demostrativos y configurables, y no deben interpretarse como valores normativos.

## 13.8. Resultado de la iteración

Se ha comprobado el funcionamiento de Spark Structured Streaming mediante el procesamiento de 24 micro-lotes y la generación de alertas individuales.

Los resultados se han almacenado en formato Parquet para facilitar su consulta y análisis posterior.

# 14. Estado final del proyecto

Se han desarrollado las tres partes principales:

1. Análisis exploratorio y procesamiento de datos mediante Apache Spark.
2. Entrenamiento y evaluación de modelos de Machine Learning mediante SparkML.
3. Procesamiento continuo y detección de alertas mediante Structured Streaming.

El proyecto permite estudiar patrones históricos de contaminación, evaluar modelos predictivos y demostrar un sistema de procesamiento continuo de mediciones.
