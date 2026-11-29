
from pathlib import Path
import pandas as pd


ROOT_DIR = Path(__file__).resolve().parents[1]

FILE_PATH = (
    ROOT_DIR
    / "data"
    / "raw"
    / "actual"
    / "MA_20261123.csv"
)

CONTAMINANTES = [
    "PM10",
    "PM25",
    "NO2",
    "O3",
    "SO2",
]


def main():

    print("=" * 65)
    print("INSPECCION DE MEDICIONES ACTUALES")
    print("=" * 65)

    if not FILE_PATH.exists():
        raise FileNotFoundError(FILE_PATH)

    df = pd.read_csv(
        FILE_PATH,
        sep=";",
        encoding="cp1252",
        dtype=str,
    )

    df.columns = [
        columna.strip().strip("'").strip()
        for columna in df.columns
    ]

    for columna in df.columns:
        df[columna] = df[columna].str.strip()

    for contaminante in CONTAMINANTES:
        df[contaminante] = pd.to_numeric(
            df[contaminante],
            errors="coerce",
        )

    fecha = df["F_FECHA"].str[:10]

    df["fecha_hora"] = pd.to_datetime(
        fecha + " " + df["D_HORA"],
        format="%Y/%m/%d %H:%M",
        errors="coerce",
    )

    print(f"\nTotal de registros: {len(df)}")

    print(
        f"Fecha inicial: {df['fecha_hora'].min()}"
    )

    print(
        f"Fecha final: {df['fecha_hora'].max()}"
    )

    print(
        f"Horas distintas: {df['fecha_hora'].nunique()}"
    )

    print("\n--- ESTACIONES ENCONTRADAS ---")

    print(
        df[
            ["D_MUNICIPIO", "D_ESTACION"]
        ]
        .drop_duplicates()
        .to_string(index=False)
    )

    print("\n--- MEDICIONES VALIDAS POR CONTAMINANTE ---")

    for contaminante in CONTAMINANTES:

        validas = df[contaminante].notna().sum()
        ausentes = df[contaminante].isna().sum()

        print(
            f"{contaminante}: "
            f"{validas} válidas, "
            f"{ausentes} ausentes"
        )

    print("\n--- REGISTROS POR ESTACION ---")

    resumen = (
        df.groupby("D_ESTACION")
        .agg(
            registros=("fecha_hora", "count"),
            PM10=("PM10", "count"),
            NO2=("NO2", "count"),
        )
    )

    print(resumen.to_string())

    duplicados = df.duplicated(
        subset=["D_MUNICIPIO", "D_ESTACION", "fecha_hora"]
    ).sum()

    print(f"\nRegistros duplicados: {duplicados}")

    print("\n--- EJEMPLO DE MEDICIONES ---")

    print(
        df[
            [
                "D_ESTACION",
                "fecha_hora",
                "PM10",
                "NO2",
            ]
        ].head(10).to_string(index=False)
    )

    print("\nINSPECCION FINALIZADA")


if __name__ == "__main__":
    main()
