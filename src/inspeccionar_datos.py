
from pathlib import Path
import pandas as pd


ROOT_DIR = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT_DIR / "data" / "raw"

CSV_FILES = [
    "NO2_HH_2024.csv",
    "PM10_HH_2024.csv",
]

EXCEL_DIR = (
    RAW_DIR
    / "maestros"
    / "datos_maestros_referencia"
)


def inspeccionar_csv(nombre_archivo):
    ruta = RAW_DIR / nombre_archivo

    print("\n" + "=" * 70)
    print(f"ARCHIVO: {nombre_archivo}")
    print("=" * 70)

    if not ruta.exists():
        print(f"No se encuentra el archivo: {ruta}")
        return

    print(f"Tamaño: {ruta.stat().st_size / 1024:.2f} KB")

    encoding = None

    for candidato in ["utf-8-sig", "cp1252", "latin-1"]:
        try:
            with open(ruta, "r", encoding=candidato) as f:
                primera_linea = f.readline()

            encoding = candidato
            break

        except UnicodeDecodeError:
            continue

    if encoding is None:
        print("No se ha podido detectar la codificación.")
        return

    print(f"Codificación detectada: {encoding}")

    # Mostrar las primeras líneas originales
    print("\n--- PRIMERAS LINEAS DEL ARCHIVO ---")

    with open(ruta, "r", encoding=encoding) as f:
        for _ in range(6):
            linea = f.readline()

            if not linea:
                break

            print(linea.rstrip())

    try:
        df = pd.read_csv(
            ruta,
            sep=None,
            engine="python",
            encoding=encoding,
            dtype=str,
        )

        print("\n--- INFORMACION DEL DATASET ---")
        print(f"Filas: {len(df)}")
        print(f"Columnas: {len(df.columns)}")

        print("\n--- NOMBRES DE LAS COLUMNAS ---")
        for columna in df.columns:
            print(f"- {columna}")

        print("\n--- PRIMEROS 5 REGISTROS ---")
        print(df.head(5).to_string(index=False))

        print("\n--- VALORES AUSENTES POR COLUMNA ---")
        print(
            df.isna()
            .sum()
            .sort_values(ascending=False)
            .head(15)
            .to_string()
        )

    except Exception as error:
        print(f"Error al interpretar el CSV: {error}")


def inspeccionar_excel():
    print("\n" + "=" * 70)
    print("ARCHIVOS MAESTROS DE REFERENCIA")
    print("=" * 70)

    archivos = [
        "Listado_estaciones.xlsx",
        "Listado_parametros.xlsx",
        "Listado_tecnicas_de_medida.xlsx",
    ]

    for nombre in archivos:

        ruta = EXCEL_DIR / nombre

        print(f"\n--- {nombre} ---")

        if not ruta.exists():
            print(f"No se encuentra: {ruta}")
            continue

        try:
            excel = pd.ExcelFile(ruta)

            print(f"Hojas: {excel.sheet_names}")

            for hoja in excel.sheet_names:

                print(f"\nContenido de la hoja: {hoja}")

                df = pd.read_excel(
                    excel,
                    sheet_name=hoja,
                    header=None,
                    nrows=12,
                )

                print(df.to_string(index=False, header=False))

        except Exception as error:
            print(f"Error leyendo Excel: {error}")


def main():

    print("INSPECCION DE DATOS - CALIDAD DEL AIRE DE MALAGA")

    for archivo in CSV_FILES:
        inspeccionar_csv(archivo)

    inspeccionar_excel()

    print("\n" + "=" * 70)
    print("INSPECCION FINALIZADA")
    print("=" * 70)


if __name__ == "__main__":
    main()
