
import pytest

from src.localizar_estaciones_malaga import normalizar
from src.resumir_streaming import encontrar_lotes
from src.streaming_calidad_aire import detectar_alertas


@pytest.mark.parametrize(
    "texto, esperado",
    [
        ("Málaga", "MALAGA"),
        ("  Córdoba  ", "CORDOBA"),
        ("CAMPANILLAS CIFA", "CAMPANILLAS CIFA"),
    ],
)
def test_normalizar(texto, esperado):
    assert normalizar(texto) == esperado


def test_encontrar_lotes_solo_devuelve_lotes_con_parquet(tmp_path):
    lote_1 = tmp_path / "lote_00001"
    lote_2 = tmp_path / "lote_00002"

    lote_1.mkdir()
    lote_2.mkdir()

    (lote_1 / "part-00000.parquet").touch()
    (lote_2 / "part-00000.parquet").touch()

    lote_vacio = tmp_path / "lote_00003"
    lote_vacio.mkdir()

    resultado = encontrar_lotes(tmp_path)

    assert [ruta.name for ruta in resultado] == [
        "lote_00001",
        "lote_00002",
    ]


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("test-alertas-calidad-aire")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


def test_detectar_alertas_aplica_umbrales_correctamente(spark):

    datos = spark.createDataFrame(
        [
            ("NO2_igual", "NO2", 20.0),
            ("NO2_supera", "NO2", 20.01),
            ("NO2_inferior", "NO2", 19.99),
            ("PM10_igual", "PM10", 15.0),
            ("PM10_supera", "PM10", 15.01),
            ("PM10_inferior", "PM10", 14.99),
            ("O3_no_objetivo", "O3", 50.0),
        ],
        [
            "estacion",
            "contaminante",
            "concentracion",
        ],
    )

    resultado = detectar_alertas(datos).collect()

    alertas_obtenidas = {
        fila.estacion for fila in resultado
    }

    assert alertas_obtenidas == {
        "NO2_supera",
        "PM10_supera",
    }

