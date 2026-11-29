
import os
import sys
import math
import csv

from pathlib import Path

os.environ["PYSPARK_PYTHON"] = "python"
os.environ["PYSPARK_DRIVER_PYTHON"] = "python"

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pyspark.ml import Pipeline
from pyspark.ml.feature import (StringIndexer, OneHotEncoder, VectorAssembler,)
from pyspark.ml.regression import (LinearRegression, RandomForestRegressor,)
from pyspark.ml.evaluation import RegressionEvaluator

ROOT_DIR = Path(__file__).resolve().parents[1]

PARQUET_DIR = (
    ROOT_DIR
    / "data"
    / "processed"
    / "mediciones_horarias_malaga_2024"
)

MODELS_DIR = ROOT_DIR / "models"
REPORTS_DIR = ROOT_DIR / "reports"

CONTAMINANTES = ["NO2", "PM10"]

FECHA_INICIO_TEST = "2024-10-01"
FECHA_FIN_TEST = "2025-01-01"

SEED = 42

def preparar_datos(df):

    df = (
        df
        .withColumn("mes", F.month("fecha"))
        .withColumn("dia_semana", F.dayofweek("fecha"))
    )

    df = (
        df
        .withColumn(
            "mes_sin",
            F.sin(
                2 * math.pi * (F.col("mes") - 1) / 12
            ),
        )
        .withColumn(
            "mes_cos",
            F.cos(
                2 * math.pi * (F.col("mes") - 1) / 12
            ),
        )
    )

    df = (
        df
        .withColumn(
            "dia_semana_sin",
            F.sin(
                2 * math.pi
                * (F.col("dia_semana") - 1) / 7
            ),
        )
        .withColumn(
            "dia_semana_cos",
            F.cos(
                2 * math.pi
                * (F.col("dia_semana") - 1) / 7
            ),
        )
    )

    df = (
        df
        .withColumn(
            "hora_sin",
            F.sin(
                2 * math.pi
                * (F.col("hora") - 1) / 24
            ),
        )
        .withColumn(
            "hora_cos",
            F.cos(
                2 * math.pi
                * (F.col("hora") - 1) / 24
            ),
        )
    )

    return df

def crear_pipeline(tipo_modelo):

    indexador = StringIndexer(
        inputCol="estacion",
        outputCol="estacion_idx",
        handleInvalid="keep",
    )

    codificador = OneHotEncoder(
        inputCols=["estacion_idx"],
        outputCols=["estacion_vec"],
        handleInvalid="keep",
        dropLast=False,
    )

    ensamblador = VectorAssembler(
        inputCols=[
            "estacion_vec",
            "mes_sin",
            "mes_cos",
            "dia_semana_sin",
            "dia_semana_cos",
            "hora_sin",
            "hora_cos",
        ],
        outputCol="features",
        handleInvalid="error",
    )

    if tipo_modelo == "regresion_lineal":

        modelo = LinearRegression(
            featuresCol="features",
            labelCol="concentracion",
            predictionCol="prediction",
            maxIter=100,
            regParam=0.1,
            elasticNetParam=0.0,
        )

    elif tipo_modelo == "random_forest":

        modelo = RandomForestRegressor(
            featuresCol="features",
            labelCol="concentracion",
            predictionCol="prediction",
            numTrees=100,
            maxDepth=8,
            seed=SEED,
        )

    else:
        raise ValueError(
            f"Modelo desconocido: {tipo_modelo}"
        )

    return Pipeline(
        stages=[
            indexador,
            codificador,
            ensamblador,
            modelo,
        ]
    )

def calcular_metricas(predicciones):

    resultados = {}

    for metrica in ["mae", "rmse", "r2"]:

        evaluador = RegressionEvaluator(
            labelCol="concentracion",
            predictionCol="prediction",
            metricName=metrica,
        )

        resultados[metrica.upper()] = (
            evaluador.evaluate(predicciones)
        )

    return resultados

def entrenar_contaminante(spark, datos, contaminante):

    print("\n" + "=" * 75)
    print(f"ENTRENAMIENTO DE MODELOS PARA {contaminante}")
    print("=" * 75)

    df = (datos.filter((F.col("contaminante") == contaminante) & F.col("concentracion").isNotNull()))
    df = preparar_datos(df)

    entrenamiento = df.filter(
        F.col("fecha") < F.lit(FECHA_INICIO_TEST)
    )

    evaluacion = df.filter(
        (F.col("fecha") >= F.lit(FECHA_INICIO_TEST))
        & (F.col("fecha") < F.lit(FECHA_FIN_TEST))
    )

    n_train = entrenamiento.count()
    n_test = evaluacion.count()

    print(f"\nRegistros de entrenamiento: {n_train}")
    print(f"Registros de evaluación: {n_test}")

    if n_train == 0 or n_test == 0:
        raise ValueError(
            f"No hay datos suficientes para {contaminante}"
        )

    resultados = []

    media_entrenamiento = (
        entrenamiento
        .agg(F.avg("concentracion"))
        .first()[0]
    )

    predicciones_base = evaluacion.withColumn(
        "prediction",
        F.lit(float(media_entrenamiento)),
    )

    metricas_base = calcular_metricas(
        predicciones_base
    )

    resultados.append({
        "contaminante": contaminante,
        "modelo": "media_entrenamiento",
        "registros_entrenamiento": n_train,
        "registros_evaluacion": n_test,
        **metricas_base,
    })

    print("\nMODELO DE REFERENCIA: MEDIA")
    print(metricas_base)

    tipos_modelos = [
        "regresion_lineal",
        "random_forest",
    ]

    for tipo_modelo in tipos_modelos:

        print("\n" + "-" * 60)
        print(f"Modelo: {tipo_modelo}")
        print("-" * 60)

        pipeline = crear_pipeline(tipo_modelo)

        modelo_ajustado = pipeline.fit(entrenamiento)

        predicciones = modelo_ajustado.transform(evaluacion)

        metricas = calcular_metricas(predicciones)

        print("\nMetricas obtenidas:")

        for nombre, valor in metricas.items():
            print(f"{nombre}: {valor:.4f}")

        resultados.append({
            "contaminante": contaminante,
            "modelo": tipo_modelo,
            "registros_entrenamiento": n_train,
            "registros_evaluacion": n_test,
            **metricas,
        })

        ruta_modelo = (
            MODELS_DIR
            / f"{contaminante}_{tipo_modelo}"
        )

        modelo_ajustado.write().overwrite().save(
            str(ruta_modelo)
        )

        print(f"Modelo guardado en: {ruta_modelo}")

        ruta_predicciones = (
            REPORTS_DIR
            / "predicciones_test"
            / f"{contaminante}_{tipo_modelo}"
        )

        (
            predicciones
            .select(
                "estacion",
                "fecha",
                "hora",
                "concentracion",
                "prediction",
            )
            .write
            .mode("overwrite")
            .parquet(str(ruta_predicciones))
        )

        print(
            f"Predicciones guardadas en: {ruta_predicciones}"
        )

    return resultados

def main():

    MODELS_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    REPORTS_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    spark = (
        SparkSession.builder
        .appName("SparkMLCalidadAireMalaga")
        .master("local[*]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:

        print("=" * 75)
        print("SEGUNDA ITERACION - MODELOS SPARKML")
        print("=" * 75)

        print("\nCargando datos Parquet...")

        datos = spark.read.parquet(str(PARQUET_DIR))

        resultados_totales = []

        for contaminante in CONTAMINANTES:

            resultados = entrenar_contaminante(
                spark,
                datos,
                contaminante,
            )

            resultados_totales.extend(
                resultados
            )

        ruta_resultados = (
            REPORTS_DIR
            / "resultados_sparkml.csv"
        )

        columnas = [
            "contaminante",
            "modelo",
            "registros_entrenamiento",
            "registros_evaluacion",
            "MAE",
            "RMSE",
            "R2",
        ]

        with open(
            ruta_resultados,
            "w",
            newline="",
            encoding="utf-8-sig",
        ) as archivo:

            escritor = csv.DictWriter(
                archivo,
                fieldnames=columnas,
            )

            escritor.writeheader()
            escritor.writerows(
                resultados_totales
            )

        print("\n" + "=" * 75)
        print("COMPARACION FINAL DE MODELOS")
        print("=" * 75)

        for resultado in resultados_totales:

            print(
                f"\n{resultado['contaminante']} - "
                f"{resultado['modelo']}"
            )

            print(
                f"MAE: {resultado['MAE']:.4f} | "
                f"RMSE: {resultado['RMSE']:.4f} | "
                f"R2: {resultado['R2']:.4f}"
            )

        print("\nResultados guardados en:")
        print(ruta_resultados)

        print("\nENTRENAMIENTO FINALIZADO")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
