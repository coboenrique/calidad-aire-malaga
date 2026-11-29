
from pathlib import Path
import shutil
import time
import sys
import os

ROOT_DIR = Path(__file__).resolve().parents[1]

ORIGEN = (
    ROOT_DIR
    / "data"
    / "streaming"
    / "lotes_preparados"
)

DESTINO = (
    ROOT_DIR
    / "data"
    / "streaming"
    / "entrada"
)

INTERVALO_SEGUNDOS = 3


def main():

    print("=" * 65)
    print("SIMULADOR DE INGESTA DE MEDICIONES")
    print("=" * 65)

    DESTINO.mkdir(
        parents=True,
        exist_ok=True,
    )

    archivos = sorted(
        ORIGEN.glob("*.csv")
    )

    if not archivos:
        raise FileNotFoundError(
            f"No hay ficheros CSV en {ORIGEN}"
        )

    if any(DESTINO.glob("*.csv")):
        raise FileExistsError(
            "La carpeta de entrada contiene CSV de una ejecución anterior. "
            "Límpiala antes de iniciar una nueva simulación."
        )

    print(f"\nFicheros preparados: {len(archivos)}")
    print(f"Intervalo: {INTERVALO_SEGUNDOS} segundos")
    print("\nComenzando simulación...\n")

    for numero, archivo in enumerate(archivos, start=1):

        destino_final = DESTINO / archivo.name

        destino_temporal = (
            DESTINO / f".{archivo.name}.tmp"
        )

        shutil.copy2(
            archivo,
            destino_temporal,
        )

        os.replace(
            destino_temporal,
            destino_final,
        )

        print(
            f"[{numero}/{len(archivos)}] "
            f"Mediciones recibidas: {archivo.name}"
        )

        if numero < len(archivos):
            time.sleep(INTERVALO_SEGUNDOS)

    print("\n" + "=" * 65)
    print("SIMULACION FINALIZADA")
    print("=" * 65)

    print(f"Ficheros enviados: {len(archivos)}")


if __name__ == "__main__":
    main()
