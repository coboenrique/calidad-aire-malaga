
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

ROOT_DIR = Path(__file__).resolve().parents[1]

PARQUET_DIR = (
    ROOT_DIR
    / "data"
    / "processed"
    / "mediciones_horarias_malaga_2024"
)

REPORTS_DIR = ROOT_DIR / "reports"

def guardar_informe(df, nombre):

    ruta = REPORTS_DIR / nombre

    (
        df.toPandas()
        .to_csv(
            ruta,
            index=False,
            encoding="utf-8-sig",
        )
    )

    print(f"Informe guardado: {ruta}")

def diagnosticar_pm10(spark, datos):

    print("\n" + "=" * 70)
    print("DIAGNOSTICO DE PM10")
    print("=" * 70)

    pm10 = datos.filter(
        (F.col("contaminante") == "PM10")
        & F.col("concentracion").isNotNull()
    )

    mensual = (
        pm10
        .groupBy(
            "estacion",
            F.month("fecha").alias("mes"),
        )
        .agg(
            F.count("*").alias("mediciones"),
            F.round(
                F.avg("concentracion"), 2
            ).alias("media"),
            F.round(
                F.expr(
                    "percentile_approx(concentracion, 0.5)"
                ), 2
            ).alias("mediana"),
            F.round(
                F.expr(
                    "percentile_approx(concentracion, 0.95)"
                ), 2
            ).alias("percentil_95"),
            F.round(
                F.max("concentracion"), 2
            ).alias("maximo"),
        )
        .orderBy("estacion", "mes")
    )

    print("\n--- EVOLUCION MENSUAL DEL PM10 ---")

    mensual.show(100, truncate=False)

    guardar_informe(
        mensual,
        "diagnostico_pm10_mensual.csv",
    )

    noviembre = pm10.filter(
        F.month("fecha") == 11
    )

    diario = (
        noviembre
        .groupBy("estacion", "fecha")
        .agg(
            F.count("*").alias("horas_validas"),
            F.round(
                F.avg("concentracion"), 2
            ).alias("media_diaria"),
            F.round(
                F.max("concentracion"), 2
            ).alias("maximo_diario"),
        )
        .orderBy(
            F.desc("media_diaria")
        )
    )

    print("\n--- DIAS DE NOVIEMBRE CON MAYORES MEDIAS ---")

    diario.show(30, truncate=False)

    guardar_informe(
        diario,
        "diagnostico_pm10_noviembre_diario.csv",
    )

    maximos = (
        noviembre
        .select(
            "estacion",
            "fecha",
            "hora",
            "concentracion",
        )
        .orderBy(
            F.desc("concentracion")
        )
        .limit(30)
    )

    print("\n--- 30 MAYORES MEDICIONES DE NOVIEMBRE ---")

    maximos.show(30, truncate=False)

    guardar_informe(
        maximos,
        "diagnostico_pm10_noviembre_maximos.csv",
    )


def diagnosticar_no2_atabal(spark, datos):

    print("\n" + "=" * 70)
    print("DIAGNOSTICO DE NO2 - EL ATABAL")
    print("=" * 70)

    atabal = datos.filter(
        (F.col("contaminante") == "NO2")
        & (F.col("estacion") == "EL ATABAL")
        & (F.month("fecha").isin(6, 7))
    )

    calendario = spark.sql("""
        SELECT explode(
            sequence(
                to_date('2024-06-01'),
                to_date('2024-07-31'),
                interval 1 day
            )
        ) AS fecha
    """)

    observado = (
        atabal
        .groupBy("fecha")
        .agg(
            F.count("*").alias(
                "horas_reportadas"
            ),
            F.count("concentracion").alias(
                "horas_validas"
            ),
        )
    )

    diario = (
        calendario
        .join(observado, on="fecha", how="left")
        .fillna(
            0,
            subset=[
                "horas_reportadas",
                "horas_validas",
            ],
        )
        .withColumn(
            "mes",
            F.month("fecha"),
        )
        .withColumn(
            "horas_esperadas",
            F.lit(24),
        )
        .withColumn(
            "dias_sin_registro",
            F.when(
                F.col("horas_reportadas") == 0,
                1
            ).otherwise(0),
        )
        .withColumn(
            "horas_no_reportadas",
            F.when(
                F.col("horas_reportadas") == 0,
                24
            ).otherwise(0),
        )
        .withColumn(
            "horas_ausentes_en_registros",
            F.col("horas_reportadas")
            - F.col("horas_validas"),
        )
        .withColumn(
            "horas_sin_medicion_total",
            F.lit(24) - F.col("horas_validas"),
        )
    )

    mensual = (
        diario
        .groupBy("mes")
        .agg(
            F.count("*").alias(
                "dias_calendario"
            ),
            F.sum(
                F.when(
                    F.col("horas_reportadas") > 0,
                    1
                ).otherwise(0)
            ).alias("dias_con_registro"),
            F.sum("dias_sin_registro").alias(
                "dias_sin_registro"
            ),
            F.sum("horas_esperadas").alias(
                "horas_esperadas"
            ),
            F.sum("horas_reportadas").alias(
                "horas_reportadas"
            ),
            F.sum("horas_validas").alias(
                "horas_validas"
            ),
            F.sum("horas_no_reportadas").alias(
                "horas_no_reportadas"
            ),
            F.sum(
                "horas_ausentes_en_registros"
            ).alias("horas_ausentes_en_registros"),
            F.sum(
                "horas_sin_medicion_total"
            ).alias("horas_sin_medicion_total"),
            F.round(
                100 * F.sum("horas_validas")
                / F.sum("horas_esperadas"),
                2,
            ).alias("completitud_pct"),
        )
        .orderBy("mes")
    )

    print("\n--- COBERTURA MENSUAL COMPLETA ---")
    mensual.show(truncate=False)

    guardar_informe(
        mensual,
        "diagnostico_no2_atabal_mensual_completo.csv",
    )

    print("\n--- DIAS SIN NINGUN REGISTRO ---")

    faltantes = (
        diario
        .filter(F.col("dias_sin_registro") == 1)
        .select("fecha", "mes")
        .orderBy("fecha")
    )

    faltantes.show(100, truncate=False)

    guardar_informe(
        faltantes,
        "diagnostico_no2_atabal_dias_sin_registro.csv",
    )

    print("\n--- COBERTURA DIARIA COMPLETA ---")

    diario.select(
        "fecha",
        "horas_esperadas",
        "horas_reportadas",
        "horas_validas",
        "horas_no_reportadas",
        "horas_ausentes_en_registros",
        "horas_sin_medicion_total",
    ).orderBy("fecha").show(100, truncate=False)

    print("\nDIAGNOSTICO DE COBERTURA FINALIZADO")


def main():

    REPORTS_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    spark = (
        SparkSession.builder
        .appName("DiagnosticoCalidadDatosMalaga")
        .master("local[*]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:

        print("CARGANDO DATOS PARQUET")

        datos = spark.read.parquet(
            str(PARQUET_DIR)
        )

        print(f"Registros totales: {datos.count()}")

        diagnosticar_pm10(
            spark,
            datos,
        )

        diagnosticar_no2_atabal(
            spark,
            datos
        )

        print("\n" + "=" * 70)
        print("DIAGNOSTICO FINALIZADO")
        print("=" * 70)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
