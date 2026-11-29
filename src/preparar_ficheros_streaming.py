
from pathlib import Path

import pandas as pd

ROOT_DIR = Path(__file__).resolve().parents[1]

INPUT_FILE = (
    ROOT_DIR
    / "data"
    / "raw"
    / "actual"
    / "MA_20261123.csv"
)

OUTPUT_DIR = (
    ROOT_DIR
    / "data"
    / "streaming"
    / "lotes_preparados"
)

CONTAMINANTES = ["PM10", "NO2"]

COLUMNAS_SALIDA = [
    "municipio",
    "estacion",
    "fecha_hora",
    "contaminante",
    "concentracion",
]

def main():

    print("=" * 65)
    print("PREPARACION DE LOTES PARA STRUCTURED STREAMING")
    print("=" * 65)

    if not INPUT_FILE.exists():
        raise FileNotFoundError(INPUT_FILE)

    OUTPUT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    df = pd.read_csv(
        INPUT_FILE,
        sep=";",
        encoding="cp1252",
        dtype=str,
    )

    df.columns = [
        columna.strip().strip("'").strip()
        for columna in df.columns
    ]

    for columna in df.select_dtypes(
        include="object"
    ).columns:

        df[columna] = df[columna].str.strip()

    necesarias = [
        "D_MUNICIPIO",
        "D_ESTACION",
        "F_FECHA",
        "D_HORA",
        *CONTAMINANTES,
    ]

    faltantes = [
        columna
        for columna in necesarias
        if columna not in df.columns
    ]

    if faltantes:
        raise ValueError(
            f"Faltan columnas: {faltantes}"
        )

    df = df[
        df["D_MUNICIPIO"].str.upper() == "MÁLAGA"
    ].copy()

    if df.empty:
        raise ValueError(
            "No se han encontrado registros de Málaga capital"
        )

    df["fecha_hora"] = pd.to_datetime(
        df["F_FECHA"].str[:10]
        + " "
        + df["D_HORA"],
        format="%Y/%m/%d %H:%M",
        errors="coerce",
    )

    if df["fecha_hora"].isna().any():
        raise ValueError(
            "Hay fechas u horas que no se han podido interpretar"
        )

    datos = df.melt(
        id_vars=[
            "D_MUNICIPIO",
            "D_ESTACION",
            "fecha_hora",
        ],
        value_vars=CONTAMINANTES,
        var_name="contaminante",
        value_name="concentracion",
    )

    datos["concentracion"] = pd.to_numeric(
        datos["concentracion"],
        errors="coerce",
    )

    ausentes = datos["concentracion"].isna().sum()

    datos = datos.dropna(
        subset=["concentracion"]
    ).copy()

    datos = datos.rename(
        columns={
            "D_MUNICIPIO": "municipio",
            "D_ESTACION": "estacion",
        }
    )

    datos["fecha_hora"] = (
        datos["fecha_hora"]
        .dt.strftime("%Y-%m-%d %H:%M:%S")
    )

    datos = datos[COLUMNAS_SALIDA]

    duplicados = datos.duplicated(
        subset=[
            "estacion",
            "fecha_hora",
            "contaminante",
        ]
    ).sum()

    if duplicados:
        raise ValueError(
            f"Se han encontrado {duplicados} registros duplicados"
        )

    lotes = sorted(
        datos.groupby("fecha_hora"),
        key=lambda elemento: elemento[0],
    )

    for fecha_hora, grupo in lotes:

        fecha = pd.Timestamp(fecha_hora)

        nombre = (
            f"mediciones_{fecha:%Y%m%d_%H00}.csv"
        )

        ruta = OUTPUT_DIR / nombre

        if ruta.exists():
            raise FileExistsError(
                f"El fichero ya existe: {ruta}. "
                "Muévelo o bórralo antes de repetir la preparación."
            )

        grupo.to_csv(
            ruta,
            index=False,
            encoding="utf-8",
        )

        print(
            f"Generado: {nombre} "
            f"({len(grupo)} mediciones)"
        )

    print("\n" + "=" * 65)
    print("RESUMEN DE PREPARACION")
    print("=" * 65)

    print(f"Estaciones: {datos['estacion'].nunique()}")
    print(f"Horas: {datos['fecha_hora'].nunique()}")
    print(f"Mediciones válidas: {len(datos)}")
    print(f"Valores ausentes descartados: {ausentes}")
    print(f"Duplicados: {duplicados}")

    print("\nMediciones por contaminante:")

    print(
        datos.groupby("contaminante")
        .size()
        .to_string()
    )

    print(f"\nLotes guardados en: {OUTPUT_DIR}")
    print("PREPARACION FINALIZADA")


if __name__ == "__main__":
    main()
