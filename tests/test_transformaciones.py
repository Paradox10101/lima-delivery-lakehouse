from datetime import UTC, datetime

import pytest
from logica_delivery import transformaciones as t


@pytest.fixture
def clientes(spark):
    return spark.createDataFrame(
        [
            (1, "Miraflores", "frecuente", datetime(2026, 12, 5, 10), datetime(2026, 12, 5, 12)),
            (1, "Surco", "premium", datetime(2026, 12, 5, 12), None),
            (2, "Barranco", "nuevo", datetime(2026, 12, 5, 10), None),
        ],
        "cliente_id int, distrito string, segmento string, updated_at timestamp, __END_AT timestamp",
    )


@pytest.fixture
def repartidores(spark):
    return spark.createDataFrame([(7, "moto"), (8, "bicicleta")], "repartidor_id int, vehiculo string")


@pytest.fixture
def pedidos(spark):
    return spark.createDataFrame(
        [
            (100, 1, 7, "Surco", 50.0, "entregado", datetime(2026, 12, 5, 11)),
            (101, 2, 8, "Barranco", 30.0, "cancelado", datetime(2026, 12, 5, 11)),
        ],
        "pedido_id int, cliente_id int, repartidor_id int, distrito string, monto double, estado string, creado_en timestamp",
    )


@pytest.fixture
def eventos(spark):
    return spark.createDataFrame(
        [
            ("a", 100, "creado", datetime(2026, 12, 5, 11, 0)),
            ("b", 100, "entregado", datetime(2026, 12, 5, 11, 40)),
            ("c", 101, "creado", datetime(2026, 12, 5, 11, 0)),
            ("d", 101, "cancelado", datetime(2026, 12, 5, 11, 5)),
        ],
        "evento_id string, pedido_id int, estado string, ts_evento timestamp",
    )


def a_utc(valor):
    return valor.astimezone(UTC).replace(tzinfo=None)


def test_tipar_seguimiento_convierte_tipos(spark):
    crudo = spark.createDataFrame(
        [("e1", "100", 7, "Surco", "creado", "2026-12-05T11:00:00.000Z", 1796468400, "carga=1/x.parquet")],
        "evento_id string, pedido_id string, repartidor_id long, distrito string, estado string, ts_evento string, "
        "ts_cosmos long, archivo_origen string",
    )
    fila = t.tipar_seguimiento(crudo).first()
    assert fila.pedido_id == 100
    assert a_utc(fila.ts_evento) == datetime(2026, 12, 5, 11, 0)
    assert a_utc(fila.ts_cosmos) == datetime(2026, 12, 5, 11, 0)


def test_reglas_de_calidad_rechazan_estados_desconocidos(spark):
    filas = spark.createDataFrame(
        [("e1", 1, "creado", datetime(2026, 12, 5)), ("e2", 1, "perdido", datetime(2026, 12, 5))],
        "evento_id string, pedido_id int, estado string, ts_evento timestamp",
    )
    validas = filas
    for regla in t.REGLAS_SEGUIMIENTO.values():
        validas = validas.where(regla)
    assert [f.evento_id for f in validas.collect()] == ["e1"]


def test_pedidos_enriquecidos_usa_la_version_vigente(clientes, repartidores, pedidos):
    filas = {f.pedido_id: f for f in t.pedidos_enriquecidos(pedidos, clientes, repartidores).collect()}
    assert filas[100].segmento == "premium"
    assert filas[100].vehiculo == "moto"
    assert len(filas) == 2


def test_tiempos_entrega(eventos):
    filas = {f.pedido_id: f for f in t.tiempos_entrega(eventos).collect()}
    assert filas[100].minutos_entrega == 40
    assert filas[100].cancelado == 0
    assert filas[101].entregado is None
    assert filas[101].cancelado == 1


def test_entregas_por_distrito(clientes, repartidores, pedidos, eventos):
    enriquecidos = t.pedidos_enriquecidos(pedidos, clientes, repartidores)
    filas = {f.distrito: f for f in t.entregas_por_distrito(enriquecidos, t.tiempos_entrega(eventos)).collect()}
    assert filas["Surco"].pedidos == 1
    assert filas["Surco"].ventas_soles == 50.0
    assert filas["Surco"].minutos_entrega_promedio == 40.0
    assert filas["Barranco"].cancelados == 1


def test_desempeno_solo_cuenta_entregas(clientes, repartidores, pedidos, eventos):
    enriquecidos = t.pedidos_enriquecidos(pedidos, clientes, repartidores)
    filas = t.desempeno_repartidores(enriquecidos, t.tiempos_entrega(eventos)).collect()
    assert [(f.repartidor_id, f.entregas) for f in filas] == [(7, 1)]


def test_historial_cuenta_versiones(clientes):
    filas = {f.cliente_id: f.versiones for f in t.historial_clientes(clientes).collect()}
    assert filas == {1: 2, 2: 1}
