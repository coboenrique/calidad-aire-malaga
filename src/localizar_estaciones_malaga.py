
from pathlib import Path
import unicodedata
import pandas as pd


ROOT_DIR = Path(__file__).resolve().parents[1]

EXCEL_PATH = (
    ROOT_DIR
    / "data"
    / "raw"
    / "maestros"
    / "datos_maestros_referencia"
    / "Listado_estaciones.xlsx"
)

OUTPUT_DIR = ROOT_DIR / "reports"


def normalizar(texto):
    texto = str(texto).strip().upper()

    return "".join(
        caracter
        for caracter in unicodedata.normalize("NFD", texto)
        if unicodedata.category(caracter) != "Mn"
    )


def main():

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    print("LOCALIZANDO ESTACIONES DE MALAGA")

    df = pd.read_excel(EXCEL_PATH)

    df["PROVINCIA_NORMALIZADA"] = (
        df["N_PROVINCIA"].apply(normalizar)
    )

    df["MUNICIPIO_NORMALIZADO"] = (
        df["N_MUNICIPIO"].apply(normalizar)
    )

    malaga = df[
        df["PROVINCIA_NORMALIZADA"] == "MALAGA"
    ].copy()

    # Comprobar si cada estación estuvo operativa durante 2024
    malaga["FECHA_INI"] = pd.to_datetime(
        malaga["FECHA_INI"], errors="coerce"
    )

    malaga["FECHA_BAJA"] = pd.to_datetime(
        malaga["FECHA_BAJA"], errors="coerce"
    )

    inicio_2024 = pd.Timestamp("2024-01-01")
    fin_2024 = pd.Timestamp("2024-12-31")

    malaga["OPERATIVA_2024"] = (
        (malaga["FECHA_INI"] <= fin_2024)
        & (
            malaga["FECHA_BAJA"].isna()
            | (malaga["FECHA_BAJA"] >= inicio_2024)
        )
    )

    print("\n--- ESTACIONES DE LA PROVINCIA DE MALAGA ---")
    print(f"Total: {len(malaga)}")

    columnas = [
        "COD_LOCAL_N",
        "COD_ESTACION_DEM",
        "NOMBRE",
        "N_MUNICIPIO",
        "FECHA_INI",
        "FECHA_BAJA",
        "OPERATIVA_2024",
        "RVCA",
    ]

    print(
        malaga[columnas]
        .sort_values(["N_MUNICIPIO", "NOMBRE"])
        .to_string(index=False)
    )

    malaga_capital = malaga[
        malaga["MUNICIPIO_NORMALIZADO"] == "MALAGA"
    ].copy()

    print("\n--- ESTACIONES DE MALAGA CAPITAL ---")
    print(f"Total: {len(malaga_capital)}")

    print(
        malaga_capital[columnas]
        .sort_values("NOMBRE")
        .to_string(index=False)
    )

    print("\n--- ESTACIONES DE MALAGA CAPITAL OPERATIVAS EN 2024 ---")

    capital_activas = malaga_capital[
        malaga_capital["OPERATIVA_2024"]
    ]

    print(f"Total: {len(capital_activas)}")

    print(
        capital_activas[columnas]
        .to_string(index=False)
    )

    malaga.to_csv(
        OUTPUT_DIR / "estaciones_provincia_malaga.csv",
        index=False,
        encoding="utf-8-sig",
    )

    malaga_capital.to_csv(
        OUTPUT_DIR / "estaciones_capital_malaga.csv",
        index=False,
        encoding="utf-8-sig",
    )

    print("\nArchivos de estaciones guardados en reports/")
    print("INSPECCION FINALIZADA")


if __name__ == "__main__":
    main()
