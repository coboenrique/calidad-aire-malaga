
import os
import sys
from pathlib import Path

os.environ["PYSPARK_PYTHON"] = "python"
os.environ["PYSPARK_DRIVER_PYTHON"] = "python"

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
)

ROOT_DIR = Path(__file__).resolve().parents[1]

INPUT_DIR = (
    ROOT_DIR
    / "data"
    / "streaming"
    / "entrada"
)

CHECKPOINT_DIR = (
    ROOT_DIR
    / "data"
    / "streaming"
    / "checkpoint"
    / "consulta_principal"
)

OUTPUT_DIR = (
    ROOT_DIR
    / "reports"
    / "streaming"
)

MEDICIONES_DIR = OUTPUT_DIR / "mediciones"
ALERTAS_DIR = OUTPUT_DIR / "alertas"

UMBRALES = {
    "PM10": 15.0,
    "NO2": 20.0,
}

ESQUEMA = StructType([
    StructField("municipio", StringType(), True),
    StructField("estacion", StringType(), True),
    StructField("fecha_hora", StringType(), True),
    StructField("contaminante", StringType(), True),
    StructField("concentracion", DoubleType(), True),
])


def detectar_alertas(datos):
    alertas = datos.filter(
        (
            (F.col("contaminante") == "PM10")
            & (F.col("concentracion") > UMBRALES["PM10"])
        )
        |
        (
            (F.col("contaminante") == "NO2")
            & (F.col("concentracion") > UMBRALES["NO2"])
        )
    )

    alertas = alertas.withColumn(
        "umbral_demostrativo",
        F.when(
            F.col("contaminante") == "PM10",
            F.lit(UMBRALES["PM10"]),
        ).otherwise(
            F.lit(UMBRALES["NO2"])
        ),
    )

    alertas = alertas.withColumn(
        "tipo_alerta",
        F.lit("SUPERACION_UMBRAL_DEMOSTRATIVO"),
    )

    return alertas


def procesar_lote(batch_df, batch_id):

    print("\n" + "=" * 65)
    print(f"PROCESANDO MICRO-LOTE: {batch_id}")
    print("=" * 65)

    # Normalizar los datos recibidos
    datos = (
        batch_df
        .withColumn(
            "municipio",
            F.trim(F.col("municipio")),
        )
        .withColumn(
            "estacion",
            F.trim(F.col("estacion")),
        )
        .withColumn(
            "contaminante",
            F.upper(F.trim(F.col("contaminante"))),
        )
        .withColumn(
            "fecha_hora",
            F.to_timestamp(
                F.trim(F.col("fecha_hora")),
                "yyyy-MM-dd HH:mm:ss",
            ),
        )
        .filter(
            F.col("fecha_hora").isNotNull()
            & F.col("concentracion").isNotNull()
        )
    )

    if datos.isEmpty():
        print("Micro-lote vacío. No hay mediciones que procesar.")
        return

    numero_mediciones = datos.count()

    print(f"Mediciones recibidas: {numero_mediciones}")

    print("\n--- MEDICIONES RECIBIDAS ---")

    datos.orderBy(
        "fecha_hora",
        "estacion",
        "contaminante",
    ).show(30, truncate=False)

    ruta_mediciones = MEDICIONES_DIR / f"lote_{batch_id:05d}"

    (
        datos.write
        .mode("overwrite")
        .parquet(str(ruta_mediciones))
    )

    alertas = detectar_alertas(datos)

    numero_alertas = alertas.count()

    print("\n--- RESULTADO DE DETECCION ---")

    if numero_alertas > 0:

        print(f"ALERTAS DETECTADAS: {numero_alertas}")

        print("\n--- DETALLE DE ALERTAS ---")

        alertas.select(
            "fecha_hora",
            "estacion",
            "contaminante",
            "concentracion",
            "umbral_demostrativo",
            "tipo_alerta",
        ).show(50, truncate=False)

        ruta_alertas = ALERTAS_DIR / f"lote_{batch_id:05d}"

        (
            alertas.write
            .mode("overwrite")
            .parquet(str(ruta_alertas))
        )

        print(f"Alertas guardadas en: {ruta_alertas}")

    else:

        print("No se han detectado superaciones de los umbrales.")

    print(f"Mediciones guardadas en: {ruta_mediciones}")

def main():

    for directorio in [
        INPUT_DIR,
        CHECKPOINT_DIR,
        MEDICIONES_DIR,
        ALERTAS_DIR,
    ]:
        directorio.mkdir(
            parents=True,
            exist_ok=True,
        )

    spark = (
        SparkSession.builder
        .appName("StructuredStreamingCalidadAireMalaga")
        .master("local[*]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    print("=" * 65)
    print("STRUCTURED STREAMING - CALIDAD DEL AIRE DE MALAGA")
    print("=" * 65)

    print(f"\nDirectorio de entrada: {INPUT_DIR}")

    print("\nUmbrales demostrativos configurados:")

    for contaminante, umbral in UMBRALES.items():
        print(f"{contaminante}: {umbral} µg/m³")

    print("\nEsperando nuevos ficheros CSV...\n")

    try:

        flujo = (
            spark.readStream
            .schema(ESQUEMA)
            .option("header", "true")
            .option("sep", ",")
            .option("maxFilesPerTrigger", 1)
            .csv(str(INPUT_DIR))
        )

        consulta = (
            flujo.writeStream
            .queryName("CalidadAireMalaga")
            .foreachBatch(procesar_lote)
            .option(
                "checkpointLocation",
                str(CHECKPOINT_DIR),
            )
            .trigger(processingTime="2 seconds")
            .start()
        )

        print("Streaming iniciado correctamente.")
        print("Pulsa Ctrl+C para detenerlo.\n")

        consulta.awaitTermination()

    except KeyboardInterrupt:

        print("\nInterrupción solicitada por el usuario.")

    finally:

        spark.stop()

        print("Spark Structured Streaming detenido.")


if __name__ == "__main__":
    main()
