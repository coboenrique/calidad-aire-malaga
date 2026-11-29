
from pathlib import Path
import pandas as pd


ROOT_DIR = Path(__file__).resolve().parents[1]

RAW_DIR = ROOT_DIR / "data" / "raw"

PROCESSED_DIR = ROOT_DIR / "data" / "processed"

REPORTS_DIR = ROOT_DIR / "reports"

EXCEL_PATH = (
    RAW_DIR
    / "maestros"
    / "datos_maestros_referencia"
    / "Listado_estaciones.xlsx"
)

COLUMNAS_CODIGO = [
    "PROVINCIA",
    "MUNICIPIO",
    "ESTACION",
]

COLUMNAS_HORAS = [
    f"H{i:02d}" for i in range(1, 25)
]

FICHEROS = {
    "NO2": "NO2_HH_2024.csv",
    "PM10": "PM10_HH_2024.csv",
}

def cargar_estaciones_malaga():

    df = pd.read_excel(EXCEL_PATH)

    for columna in COLUMNAS_CODIGO:
        df[columna] = pd.to_numeric(
            df[columna],
            errors="coerce"
        ).astype("Int64")

    df["FECHA_INI"] = pd.to_datetime(
        df["FECHA_INI"],
        errors="coerce"
    )

    df["FECHA_BAJA"] = pd.to_datetime(
        df["FECHA_BAJA"],
        errors="coerce"
    )

    df = df[
        (df["PROVINCIA"] == 29)
        & (df["MUNICIPIO"] == 67)
        & (df["RVCA"].astype(str).str.strip().str.upper() == "SI")
    ].copy()

    inicio_2024 = pd.Timestamp("2024-01-01")
    fin_2024 = pd.Timestamp("2024-12-31")

    df = df[
        (df["FECHA_INI"] <= fin_2024)
        & (
            df["FECHA_BAJA"].isna()
            | (df["FECHA_BAJA"] >= inicio_2024)
        )
    ].copy()

    return df

def analizar_contaminante(nombre, fichero, estaciones):

    ruta = RAW_DIR / fichero

    print("\n" + "=" * 75)
    print(f"ANALISIS DE {nombre}")
    print("=" * 75)

    df = pd.read_csv(
        ruta,
        sep=";",
        encoding="cp1252",
        na_values=["", " "],
        low_memory=False,
    )

    columnas_necesarias = (
        COLUMNAS_CODIGO
        + ["PARAMETRO", "TECNICA", "AÑO", "MES", "DIA"]
        + COLUMNAS_HORAS
    )

    faltantes = [
        columna
        for columna in columnas_necesarias
        if columna not in df.columns
    ]

    if faltantes:
        raise ValueError(
            f"Faltan columnas en {fichero}: {faltantes}"
        )

    for columna in COLUMNAS_CODIGO:
        df[columna] = pd.to_numeric(
            df[columna],
            errors="coerce"
        ).astype("Int64")

    referencia = estaciones[
        COLUMNAS_CODIGO
        + ["COD_LOCAL_N", "COD_ESTACION_DEM", "NOMBRE"]
    ]

    filtrado = df.merge(
        referencia,
        on=COLUMNAS_CODIGO,
        how="inner",
        validate="many_to_one",
    )

    print(f"Filas originales: {len(df)}")
    print(f"Filas correspondientes a Málaga: {len(filtrado)}")

    if filtrado.empty:
        print("No se han encontrado mediciones para Málaga.")
        return None

    filtrado["FECHA"] = pd.to_datetime(
        {
            "year": pd.to_numeric(
                filtrado["AÑO"], errors="coerce"
            ),
            "month": pd.to_numeric(
                filtrado["MES"], errors="coerce"
            ),
            "day": pd.to_numeric(
                filtrado["DIA"], errors="coerce"
            ),
        },
        errors="coerce",
    )

    valores_horarios = filtrado[
        COLUMNAS_HORAS
    ].apply(pd.to_numeric, errors="coerce")

    filtrado["HORAS_VALIDAS"] = (
        valores_horarios.notna().sum(axis=1)
    )

    filtrado["HORAS_AUSENTES"] = (
        24 - filtrado["HORAS_VALIDAS"]
    )

    claves_duplicados = (
        COLUMNAS_CODIGO
        + ["AÑO", "MES", "DIA", "PARAMETRO", "TECNICA"]
    )

    filtrado["ES_DUPLICADO"] = filtrado.duplicated(
        subset=claves_duplicados,
        keep="first",
    )

    resumen = (
        filtrado
        .groupby(
            [
                "COD_LOCAL_N",
                "COD_ESTACION_DEM",
                "NOMBRE",
            ],
            dropna=False,
        )
        .agg(
            filas_diarias=("FECHA", "size"),
            dias_distintos=("FECHA", "nunique"),
            primera_fecha=("FECHA", "min"),
            ultima_fecha=("FECHA", "max"),
            horas_validas=("HORAS_VALIDAS", "sum"),
            horas_ausentes=("HORAS_AUSENTES", "sum"),
            filas_duplicadas=("ES_DUPLICADO", "sum"),
        )
        .reset_index()
    )

    base = estaciones[
        ["COD_LOCAL_N", "COD_ESTACION_DEM", "NOMBRE"]
    ].copy()

    resumen = base.merge(
        resumen,
        on=["COD_LOCAL_N", "COD_ESTACION_DEM", "NOMBRE"],
        how="left",
    )

    columnas_numericas = [
        "filas_diarias",
        "dias_distintos",
        "horas_validas",
        "horas_ausentes",
        "filas_duplicadas",
    ]

    resumen[columnas_numericas] = (
        resumen[columnas_numericas]
        .fillna(0)
        .astype(int)
    )

    resumen.insert(0, "contaminante", nombre)

    print("\n--- DISPONIBILIDAD POR ESTACION ---")

    print(
        resumen.to_string(index=False)
    )

    print("\n--- PARAMETROS ENCONTRADOS ---")

    print(
        sorted(
            pd.to_numeric(
                filtrado["PARAMETRO"],
                errors="coerce"
            ).dropna().unique().tolist()
        )
    )

    columnas_auxiliares = [
        "FECHA",
        "HORAS_VALIDAS",
        "HORAS_AUSENTES",
        "ES_DUPLICADO",
    ]

    exportacion = filtrado.drop(
        columns=columnas_auxiliares
    )

    exportacion.to_csv(
        PROCESSED_DIR / f"{nombre}_Malaga_2024_filtrado.csv",
        sep=";",
        index=False,
        encoding="utf-8-sig",
    )

    return resumen

def main():

    PROCESSED_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    REPORTS_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    print("COMPROBACION DE COBERTURA - MALAGA 2024")

    estaciones = cargar_estaciones_malaga()

    print("\n--- ESTACIONES SELECCIONADAS ---")

    print(
        estaciones[
            [
                "COD_LOCAL_N",
                "COD_ESTACION_DEM",
                "NOMBRE",
            ]
        ].to_string(index=False)
    )

    resultados = []

    for nombre, fichero in FICHEROS.items():

        resumen = analizar_contaminante(
            nombre,
            fichero,
            estaciones,
        )

        if resumen is not None:
            resultados.append(resumen)

    if resultados:

        informe = pd.concat(
            resultados,
            ignore_index=True,
        )

        ruta_informe = (
            REPORTS_DIR
            / "cobertura_malaga_2024.csv"
        )

        informe.to_csv(
            ruta_informe,
            index=False,
            encoding="utf-8-sig",
        )

        print("\n--- INFORME GENERAL ---")
        print(f"Informe guardado en: {ruta_informe}")

    print("\nCOMPROBACION FINALIZADA")


if __name__ == "__main__":
    main()
