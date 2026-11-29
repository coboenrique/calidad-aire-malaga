
import shutil
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]

DIRECTORIOS_A_LIMPIAR = [
    ROOT_DIR / "data" / "streaming" / "entrada",
    ROOT_DIR / "data" / "streaming" / "checkpoint" / "consulta_principal",
    ROOT_DIR / "reports" / "streaming" / "mediciones",
    ROOT_DIR / "reports" / "streaming" / "alertas",
]

ARCHIVOS_A_LIMPIAR = [
    ROOT_DIR / "reports" / "streaming" / "resumen_ejecucion.csv",
    ROOT_DIR / "reports" / "streaming" / "resumen_mediciones_streaming.csv",
    ROOT_DIR / "reports" / "streaming" / "resumen_alertas_streaming.csv",
]


def main():
    print("=" * 65)
    print("REINICIO DE STRUCTURED STREAMING")
    print("=" * 65)

    print(
        "\nIMPORTANTE: detén primero cualquier proceso de "
        "Spark Structured Streaming."
    )

    print("\nSe eliminarán estos directorios:")

    for directorio in DIRECTORIOS_A_LIMPIAR:
        print(f" - {directorio}")

    print("\nY estos informes generados:")

    for archivo in ARCHIVOS_A_LIMPIAR:
        print(f" - {archivo}")

    print(
        "\nLos ficheros originales preparados en "
        "data/streaming/lotes_preparados NO se eliminarán."
    )

    confirmacion = input(
        "\nEscribe REINICIAR para confirmar: "
    )

    if confirmacion != "REINICIAR":
        print("\nOperación cancelada. No se ha eliminado nada.")
        return

    for directorio in DIRECTORIOS_A_LIMPIAR:
        if directorio.exists():
            shutil.rmtree(directorio)
            print(f"Eliminado: {directorio}")

    for archivo in ARCHIVOS_A_LIMPIAR:
        if archivo.exists():
            archivo.unlink()
            print(f"Eliminado: {archivo}")

    print("\n" + "=" * 65)
    print("REINICIO COMPLETADO")
    print("=" * 65)
    print("Ya puedes iniciar una nueva simulación.")


if __name__ == "__main__":
    main()
