
from pathlib import Path

import pandas as pd
import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt

ROOT_DIR = Path(__file__).resolve().parents[1]

REPORTS_DIR = ROOT_DIR / "reports"

GRAPH_DIR = REPORTS_DIR / "graficos"

ARCHIVOS = {
    "mensual": "resumen_mensual_spark.csv",
    "horario": "resumen_horario_spark.csv",
    "estaciones": "resumen_estaciones_spark.csv",
}

CONTAMINANTES = ["NO2", "PM10"]

def cargar_resumen(nombre_archivo):

    ruta = REPORTS_DIR / nombre_archivo

    if not ruta.exists():
        raise FileNotFoundError(
            f"No se encuentra el archivo: {ruta}. "
            "Ejecuta primero analisis_exploratorio_spark.py"
        )

    return pd.read_csv(
        ruta,
        encoding="utf-8-sig",
    )


def grafico_evolucion_mensual():

    df = cargar_resumen(ARCHIVOS["mensual"])

    fig, axes = plt.subplots(
        2, 1,
        figsize=(12, 10),
        sharex=True,
    )

    meses = [
        "Ene", "Feb", "Mar", "Abr",
        "May", "Jun", "Jul", "Ago",
        "Sep", "Oct", "Nov", "Dic"
    ]

    for ax, contaminante in zip(axes, CONTAMINANTES):

        datos = df[
            df["contaminante"] == contaminante
        ]

        for estacion, grupo in datos.groupby("estacion"):

            grupo = grupo.sort_values("mes")

            ax.plot(
                grupo["mes"],
                grupo["media"],
                marker="o",
                label=estacion,
            )

        ax.set_title(
            f"Evolución mensual de {contaminante}"
        )

        ax.set_ylabel("Concentración media (µg/m³)")
        ax.set_xticks(range(1, 13))
        ax.set_xticklabels(meses)

        ax.tick_params(
            axis="x",
            labelbottom=True,
            labelsize=9,
        )

        ax.set_xlabel("Mes")
        ax.grid(True, alpha=0.3)
        ax.legend(fontsize=8)

    fig.suptitle(
        "Calidad del aire en Málaga - 2024",
        fontsize=15,
    )

    fig.tight_layout()

    ruta = GRAPH_DIR / "evolucion_mensual.png"

    fig.savefig(ruta, dpi=160, bbox_inches="tight")
    plt.close(fig)

    print(f"Gráfico generado: {ruta}")



def grafico_patron_horario():

    df = cargar_resumen(ARCHIVOS["horario"])

    fig, axes = plt.subplots(
        2, 1,
        figsize=(14, 10),
        sharex=True,
    )

    horas = list(range(1, 25))

    etiquetas_horas = [
        f"H{hora:02d}" for hora in horas
    ]

    for ax, contaminante in zip(axes, CONTAMINANTES):

        datos = df[
            df["contaminante"] == contaminante
        ]

        for estacion, grupo in datos.groupby("estacion"):

            grupo = grupo.sort_values("hora")

            ax.plot(
                grupo["hora"],
                grupo["media"],
                marker=".",
                label=estacion,
            )

        ax.set_title(
            f"Patrón horario de {contaminante}"
        )

        ax.set_ylabel("Concentración media (µg/m³)")

        ax.set_xticks(horas)
        ax.set_xticklabels(
            etiquetas_horas,
            rotation=45,
            ha="right",
        )

        ax.tick_params(
            axis="x",
            labelbottom=True,
            labelsize=8,
        )

        ax.set_xlabel("Hora indicada en el fichero")

        ax.grid(True, alpha=0.3)
        ax.legend(fontsize=8)

    fig.suptitle(
        "Patrones horarios de contaminación - Málaga 2024",
        fontsize=15,
    )

    fig.tight_layout()

    ruta = GRAPH_DIR / "patron_horario.png"

    fig.savefig(ruta, dpi=160, bbox_inches="tight")
    plt.close(fig)

    print(f"Gráfico generado: {ruta}")


def grafico_comparacion_estaciones():

    df = cargar_resumen(ARCHIVOS["estaciones"])

    tabla = df.pivot(
        index="estacion",
        columns="contaminante",
        values="media",
    )

    tabla = tabla.reindex(
        columns=CONTAMINANTES
    )

    ax = tabla.plot(
        kind="bar",
        figsize=(12, 6),
    )

    ax.set_title(
        "Concentración media por estación - Málaga 2024"
    )

    ax.set_xlabel("Estación")
    ax.set_ylabel("Concentración media (µg/m³)")

    ax.grid(
        axis="y",
        alpha=0.3,
    )

    ax.tick_params(
        axis="x",
        rotation=25,
    )

    ax.legend(
        title="Contaminante"
    )

    fig = ax.get_figure()

    fig.tight_layout()

    ruta = GRAPH_DIR / "comparacion_estaciones.png"

    fig.savefig(ruta, dpi=160, bbox_inches="tight")
    plt.close(fig)

    print(f"Gráfico generado: {ruta}")

def main():

    GRAPH_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    print("=" * 60)
    print("GENERACION DE GRAFICOS - CALIDAD DEL AIRE MALAGA")
    print("=" * 60)

    grafico_evolucion_mensual()

    grafico_patron_horario()

    grafico_comparacion_estaciones()

    print("\nGENERACION FINALIZADA")
    print(f"Consulta los gráficos en: {GRAPH_DIR}")


if __name__ == "__main__":
    main()
