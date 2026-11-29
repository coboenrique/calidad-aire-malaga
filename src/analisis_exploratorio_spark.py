
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

ROOT_DIR = Path(__file__).resolve().parents[1]

PROCESSED_DIR = ROOT_DIR / "data" / "processed"
REPORTS_DIR = ROOT_DIR / "reports"

FICHEROS = {
    "NO2": "NO2_Malaga_2024_filtrado.csv",
    "PM10": "PM10_Malaga_2024_filtrado.csv",
}

HORAS = [f"H{i:02d}" for i in range(1, 25)]

def cargar_y_transformar(spark, contaminante, fichero):

    ruta = PROCESSED_DIR / fichero

    print(f"\nCargando {contaminante}: {fichero}")

    df = (
        spark.read
        .option("header", "true")
        .option("sep", ";")
        .option("inferSchema", "true")
        .option("encoding", "UTF-8")
        .csv(str(ruta))
    )

    for columna in df.columns:
        nombre_limpio = columna.replace("\ufeff", "").strip()

        if nombre_limpio != columna:
            df = df.withColumnRenamed(
                columna,
                nombre_limpio
            )

    columnas_necesarias = [
        "NOMBRE",
        "COD_LOCAL_N",
        "COD_ESTACION_DEM",
        "AÑO",
        "MES",
        "DIA",
        *HORAS,
    ]

    faltantes = [
        columna
        for columna in columnas_necesarias
        if columna not in df.columns
    ]

    if faltantes:
        raise ValueError(
            f"Faltan columnas en {fichero}: {faltantes}"
        )

    fecha = F.to_date(
        F.concat_ws(
            "-",
            F.col("AÑO").cast("string"),
            F.lpad(F.col("MES").cast("string"), 2, "0"),
            F.lpad(F.col("DIA").cast("string"), 2, "0"),
        ),
        "yyyy-MM-dd",
    )

    argumentos_stack = []

    for hora in HORAS:
        argumentos_stack.extend([
            f"'{hora}'",
            f"CAST(`{hora}` AS DOUBLE)",
        ])

    expresion_stack = (
        f"stack(24, {', '.join(argumentos_stack)}) "
        "AS (hora_col, concentracion)"
    )

    df_largo = (
        df.select(
            F.col("NOMBRE").alias("estacion"),
            F.col("COD_LOCAL_N").alias("codigo_estacion"),
            F.col("COD_ESTACION_DEM").alias("codigo_oficial"),
            fecha.alias("fecha"),
            F.expr(expresion_stack),
        )
        .withColumn(
            "contaminante",
            F.lit(contaminante),
        )
        .withColumn(
            "hora",
            F.regexp_extract(
                F.col("hora_col"),
                r"(\d+)",
                1,
            ).cast("int"),
        )
        .drop("hora_col")
    )

    return df_largo

def generar_resumen_estaciones(df):

    return (
        df.groupBy(
            "contaminante",
            "estacion",
            "codigo_estacion",
        )
        .agg(
            F.count("*").alias("registros_totales"),
            F.count("concentracion").alias("mediciones_validas"),
            F.sum(
                F.when(
                    F.col("concentracion").isNull(),
                    1
                ).otherwise(0)
            ).alias("mediciones_ausentes"),
            F.round(
                F.avg("concentracion"), 2
            ).alias("media"),
            F.round(
                F.min("concentracion"), 2
            ).alias("minimo"),
            F.round(
                F.max("concentracion"), 2
            ).alias("maximo"),
            F.round(
                F.stddev("concentracion"), 2
            ).alias("desviacion_estandar"),
        )
        .orderBy(
            "contaminante",
            "estacion",
        )
    )


def generar_resumen_mensual(df):

    return (
        df.filter(F.col("concentracion").isNotNull())
        .groupBy(
            "contaminante",
            "estacion",
            F.year("fecha").alias("anio"),
            F.month("fecha").alias("mes"),
        )
        .agg(
            F.count("concentracion").alias("mediciones"),
            F.round(
                F.avg("concentracion"), 2
            ).alias("media"),
            F.round(
                F.max("concentracion"), 2
            ).alias("maximo"),
        )
        .orderBy(
            "contaminante",
            "estacion",
            "anio",
            "mes",
        )
    )


def generar_resumen_horario(df):

    return (
        df.filter(F.col("concentracion").isNotNull())
        .groupBy(
            "contaminante",
            "estacion",
            "hora",
        )
        .agg(
            F.count("concentracion").alias("mediciones"),
            F.round(
                F.avg("concentracion"), 2
            ).alias("media"),
        )
        .orderBy(
            "contaminante",
            "estacion",
            "hora",
        )
    )

def main():

    PROCESSED_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    REPORTS_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    spark = (
        SparkSession.builder
        .appName("AnalisisExploratorioCalidadAireMalaga")
        .master("local[*]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:

        datasets = []

        for contaminante, fichero in FICHEROS.items():

            df = cargar_y_transformar(
                spark,
                contaminante,
                fichero,
            )

            datasets.append(df)

            print(
                f"Registros horarios de {contaminante}: "
                f"{df.count()}"
            )

        datos = datasets[0].unionByName(datasets[1])

        print("\n--- ESQUEMA DE LOS DATOS ---")
        datos.printSchema()

        print("\n--- CINCO PRIMERAS MEDICIONES ---")
        datos.show(5, truncate=False)

        resumen_estaciones = generar_resumen_estaciones(datos)
        resumen_mensual = generar_resumen_mensual(datos)
        resumen_horario = generar_resumen_horario(datos)

        print("\n--- RESUMEN POR ESTACION ---")
        resumen_estaciones.show(20, truncate=False)

        print("\n--- RESUMEN MENSUAL ---")
        resumen_mensual.show(50, truncate=False)

        print("\n--- RESUMEN POR HORA ---")
        resumen_horario.show(50, truncate=False)

        ruta_parquet = (
            PROCESSED_DIR
            / "mediciones_horarias_malaga_2024"
        )

        (
            datos.write
            .mode("overwrite")
            .partitionBy("contaminante")
            .parquet(str(ruta_parquet))
        )

        resumen_estaciones.toPandas().to_csv(
            REPORTS_DIR / "resumen_estaciones_spark.csv",
            index=False,
            encoding="utf-8-sig",
        )

        resumen_mensual.toPandas().to_csv(
            REPORTS_DIR / "resumen_mensual_spark.csv",
            index=False,
            encoding="utf-8-sig",
        )

        resumen_horario.toPandas().to_csv(
            REPORTS_DIR / "resumen_horario_spark.csv",
            index=False,
            encoding="utf-8-sig",
        )

        print("\n" + "=" * 65)
        print("ANALISIS EXPLORATORIO FINALIZADO")
        print("=" * 65)

        print(f"\nDatos Parquet guardados en: {ruta_parquet}")

        print("\nInformes guardados en reports/")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
