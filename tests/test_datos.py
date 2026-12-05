from datetime import datetime

from lima_delivery import datos

AHORA = datetime(2026, 12, 5, 15, 0, 0)


def generar():
    return datos.generar(semilla=11, ahora=AHORA)


def test_volumen_por_defecto():
    generado = generar()
    assert len(generado["clientes"]) == 200
    assert len(generado["repartidores"]) == 20
    assert len(generado["pedidos"]) == 1000
    assert len(generado["eventos"]) > 3 * len(generado["pedidos"])


def test_misma_semilla_mismos_datos():
    uno, dos = generar(), generar()
    assert uno["pedidos"] == dos["pedidos"]
    assert [e["evento_id"] for e in uno["eventos"]] == [e["evento_id"] for e in dos["eventos"]]


def test_datos_sinteticos_sin_personas_reales():
    for cliente in generar()["clientes"]:
        assert cliente["nombre"].startswith("Cliente ")
        assert cliente["email"].endswith("@example.com")
        assert cliente["telefono"].startswith("000-")


def test_pedidos_apuntan_a_clientes_y_repartidores_existentes():
    generado = generar()
    clientes = {c["cliente_id"]: c for c in generado["clientes"]}
    repartidores = {r["repartidor_id"] for r in generado["repartidores"]}
    for pedido in generado["pedidos"]:
        assert pedido["cliente_id"] in clientes
        assert pedido["repartidor_id"] in repartidores
        assert pedido["distrito"] == clientes[pedido["cliente_id"]]["distrito"]
        assert pedido["updated_at"] <= AHORA


def test_eventos_unicos_y_ordenados_por_pedido():
    eventos = generar()["eventos"]
    assert len({e["evento_id"] for e in eventos}) == len(eventos)
    assert all(e["id"] == e["evento_id"] for e in eventos)
    por_pedido = {}
    for evento in eventos:
        por_pedido.setdefault(evento["pedido_id"], []).append(evento)
    for lista in por_pedido.values():
        assert lista[0]["estado"] == "creado"
        assert lista[-1]["estado"] in ("entregado", "cancelado")
        horas = [e["ts_evento"] for e in lista]
        assert horas == sorted(horas)


def test_estados_finales_coinciden_con_el_ultimo_evento():
    generado = generar()
    finales = datos.estados_finales(generado["eventos"])
    assert len(finales) == len(generado["pedidos"])
    assert set(finales.values()) <= {"entregado", "cancelado"}


def test_cambios_de_clientes_mueven_el_cursor():
    generado = generar()
    momento = datetime(2026, 12, 5, 16, 0, 0)
    cambios = datos.cambios_clientes(generado["azar"], generado["clientes"], 30, momento)
    originales = {c["cliente_id"]: c for c in generado["clientes"]}
    assert len(cambios) == 30
    assert len({c["cliente_id"] for c in cambios}) == 30
    for cambio in cambios:
        original = originales[cambio["cliente_id"]]
        assert cambio["updated_at"] > original["updated_at"]
        assert (cambio["distrito"], cambio["segmento"]) != (original["distrito"], original["segmento"])


def test_lote_de_fallas_rompe_una_regla_por_evento():
    fallas = generar()["fallas"]
    assert len(fallas) == 20
    desconocidos = [f for f in fallas if f["estado"] == "extraviado"]
    sin_hora = [f for f in fallas if f["ts_evento"] is None]
    assert len(desconocidos) == 10
    assert len(sin_hora) == 10
    assert not set(f["evento_id"] for f in desconocidos) & set(f["evento_id"] for f in sin_hora)
