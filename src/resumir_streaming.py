
import os
from pathlib import Path

os.environ["PYSPARK_PYTHON"] = "python"
os.environ["PYSPARK_DRIVER_PYTHON"] = "python"

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


ROOT_DIR = Path(__file__).resolve().parents[1]

STREAMING_DIR = ROOT_DIR / "reports" / "streaming"

MEDICIONES_DIR = STREAMING_DIR / "mediciones"
ALERTAS_DIR = STREAMING_DIR / "alertas"

ENTRADA_DIR = ROOT_DIR / "data" / "streaming" / "entrada"


def encontrar_lotes(directorio):
    return sorted(
        [
            ruta
            for ruta in directorio.glob("lote_*")
            if ruta.is_dir()
            and any(ruta.glob("part-*.parquet"))
        ]
    )


def guardar_csv(df, nombre):

    ruta = STREAMING_DIR / nombre

    df.toPandas().to_csv(
        ruta,
        index=False,
        encoding="utf-8-sig",
    )

    print(f"Informe guardado: {ruta}")


def main():

    print("=" * 70)
    print("RESUMEN DE EJECUCION - STRUCTURED STREAMING")
    print("=" * 70)

    lotes_mediciones = encontrar_lotes(MEDICIONES_DIR)
    lotes_alertas = encontrar_lotes(ALERTAS_DIR)

    ficheros_entrada = list(
        ENTRADA_DIR.glob("*.csv")
    )

    if not lotes_mediciones:
        raise RuntimeError(
            "No se han encontrado micro-lotes procesados."
        )

    spark = (
        SparkSession.builder
        .appName("ResumenStreamingCalidadAireMalaga")
        .master("local[*]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:

        mediciones = spark.read.parquet(
            *[str(ruta) for ruta in lotes_mediciones]
        )

        if lotes_alertas:
            alertas = spark.read.parquet(
                *[str(ruta) for ruta in lotes_alertas]
            )
            total_alertas = alertas.count()
        else:
            alertas = None
            total_alertas = 0

        total_mediciones = mediciones.count()

        resumen_ejecucion = pd.DataFrame([{
            "ficheros_recibidos": len(ficheros_entrada),
            "micro_lotes_procesados": len(lotes_mediciones),
            "micro_lotes_con_alertas": len(lotes_alertas),
            "micro_lotes_sin_alertas": (
                len(lotes_mediciones) - len(lotes_alertas)
            ),
            "mediciones_procesadas": total_mediciones,
            "alertas_generadas": total_alertas,
        }])

        print("\n--- RESUMEN GENERAL ---")
        print(resumen_ejecucion.to_string(index=False))

        resumen_ejecucion.to_csv(
            STREAMING_DIR / "resumen_ejecucion.csv",
            index=False,
            encoding="utf-8-sig",
        )

        resumen_mediciones = (
            mediciones
            .groupBy("contaminante", "estacion")
            .agg(
                F.count("*").alias("mediciones"),
                F.round(
                    F.avg("concentracion"), 2
                ).alias("media"),
                F.round(
                    F.max("concentracion"), 2
                ).alias("maximo"),
            )
            .orderBy("contaminante", "estacion")
        )

        print("\n--- MEDICIONES POR ESTACION ---")
        resumen_mediciones.show(30, truncate=False)

        guardar_csv(
            resumen_mediciones,
            "resumen_mediciones_streaming.csv",
        )

        if alertas is not None:

            resumen_alertas = (
                alertas
                .groupBy(
                    "contaminante",
                    "estacion",
                    "umbral_demostrativo",
                )
                .agg(
                    F.count("*").alias("numero_alertas"),
                    F.round(
                        F.avg("concentracion"), 2
                    ).alias("media_concentracion"),
                    F.round(
                        F.max("concentracion"), 2
                    ).alias("maximo_concentracion"),
                )
                .orderBy(
                    F.desc("numero_alertas")
                )
            )

            print("\n--- ALERTAS POR ESTACION ---")
            resumen_alertas.show(30, truncate=False)

            guardar_csv(
                resumen_alertas,
                "resumen_alertas_streaming.csv",
            )

        print("\n" + "=" * 70)
        print("RESUMEN DE STREAMING FINALIZADO")
        print("=" * 70)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
