
from pathlib import Path

import pandas as pd
import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt

ROOT_DIR = Path(__file__).resolve().parents[1]

REPORTS_DIR = ROOT_DIR / "reports"
PREDICTIONS_DIR = REPORTS_DIR / "predicciones_test"

OUTPUT_DIR = REPORTS_DIR / "graficos_sparkml"

CONTAMINANTES = ["NO2", "PM10"]

MODELOS = [
    "media_entrenamiento",
    "regresion_lineal",
    "random_forest",
]

def generar_comparacion_metricas():

    ruta = REPORTS_DIR / "resultados_sparkml.csv"

    df = pd.read_csv(ruta)

    metricas = ["MAE", "RMSE", "R2"]

    etiquetas = {
        "media_entrenamiento": "Media",
        "regresion_lineal": "Regresión lineal",
        "random_forest": "Random Forest",
    }

    fig, axes = plt.subplots(
        1, 3,
        figsize=(17, 6),
    )

    for ax, metrica in zip(axes, metricas):

        tabla = df.pivot(
            index="modelo",
            columns="contaminante",
            values=metrica,
        )

        tabla = tabla.reindex(MODELOS)

        tabla.index = [
            etiquetas[modelo]
            for modelo in tabla.index
        ]

        tabla.plot(
            kind="bar",
            ax=ax,
        )

        ax.set_title(f"Comparación de {metrica}")
        ax.set_xlabel("Modelo")
        ax.set_ylabel(metrica)
        ax.tick_params(axis="x", rotation=25)
        ax.grid(axis="y", alpha=0.3)

        if metrica == "R2":
            ax.axhline(
                0,
                linestyle="--",
                linewidth=1,
            )

    fig.suptitle(
        "Comparación de modelos SparkML - Málaga 2024",
        fontsize=15,
    )

    fig.tight_layout()

    ruta_salida = (
        OUTPUT_DIR / "comparacion_metricas.png"
    )

    fig.savefig(
        ruta_salida,
        dpi=160,
        bbox_inches="tight",
    )

    plt.close(fig)

    print(f"Gráfico generado: {ruta_salida}")

def generar_grafico_predicciones():

    fig, axes = plt.subplots(
        1, 2,
        figsize=(14, 6),
    )

    for ax, contaminante in zip(
        axes,
        CONTAMINANTES,
    ):

        ruta = (
            PREDICTIONS_DIR
            / f"{contaminante}_random_forest"
        )

        df = pd.read_parquet(ruta)

        df = df.dropna(
            subset=[
                "concentracion",
                "prediction",
            ]
        )

        muestra = df.sample(
            n=min(4000, len(df)),
            random_state=42,
        )

        ax.scatter(
            muestra["concentracion"],
            muestra["prediction"],
            alpha=0.25,
            s=12,
        )

        minimo = min(
            muestra["concentracion"].min(),
            muestra["prediction"].min(),
        )

        maximo = max(
            muestra["concentracion"].max(),
            muestra["prediction"].max(),
        )

        ax.plot(
            [minimo, maximo],
            [minimo, maximo],
            linestyle="--",
            linewidth=2,
            label="Predicción ideal",
        )

        ax.set_title(
            f"{contaminante} - Random Forest"
        )

        ax.set_xlabel(
            "Concentración real (µg/m³)"
        )

        ax.set_ylabel(
            "Concentración predicha (µg/m³)"
        )

        ax.grid(alpha=0.3)
        ax.legend()

    fig.suptitle(
        "Valores reales frente a predicciones",
        fontsize=15,
    )

    fig.tight_layout()

    ruta_salida = (
        OUTPUT_DIR / "reales_vs_predichos.png"
    )

    fig.savefig(
        ruta_salida,
        dpi=160,
        bbox_inches="tight",
    )

    plt.close(fig)

    print(f"Gráfico generado: {ruta_salida}")

def analizar_errores_por_estacion():

    resultados = []

    for contaminante in CONTAMINANTES:

        ruta = (
            PREDICTIONS_DIR
            / f"{contaminante}_random_forest"
        )

        df = pd.read_parquet(ruta)

        df = df.dropna(
            subset=[
                "concentracion",
                "prediction",
            ]
        ).copy()

        df["error"] = (
            df["concentracion"]
            - df["prediction"]
        )

        df["error_absoluto"] = df["error"].abs()

        df["error_cuadrado"] = df["error"] ** 2

        resumen = (
            df.groupby("estacion")
            .agg(
                mediciones=("concentracion", "count"),
                MAE=("error_absoluto", "mean"),
                MSE=("error_cuadrado", "mean"),
                error_medio=("error", "mean"),
            )
            .reset_index()
        )

        resumen["RMSE"] = resumen["MSE"] ** 0.5

        resumen["contaminante"] = contaminante

        resumen = resumen.drop(columns=["MSE"])

        resultados.append(resumen)

    final = pd.concat(
        resultados,
        ignore_index=True,
    )

    ruta_salida = (
        REPORTS_DIR
        / "errores_random_forest_por_estacion.csv"
    )

    final.to_csv(
        ruta_salida,
        index=False,
        encoding="utf-8-sig",
    )

    print("\n--- ERRORES POR ESTACION ---")

    print(
        final.round(3).to_string(index=False)
    )

    print(f"\nInforme guardado: {ruta_salida}")

def main():

    OUTPUT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    print("=" * 65)
    print("EVALUACION DE MODELOS SPARKML")
    print("=" * 65)

    generar_comparacion_metricas()

    generar_grafico_predicciones()

    analizar_errores_por_estacion()

    print("\nEVALUACION FINALIZADA")


if __name__ == "__main__":
    main()
