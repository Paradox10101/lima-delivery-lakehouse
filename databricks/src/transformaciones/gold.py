from logica_delivery import transformaciones as t
from pyspark import pipelines as dp

CATALOGO = spark.conf.get("lima.catalogo")


def tabla(esquema, nombre):
    return spark.read.table(f"{CATALOGO}.{esquema}.{nombre}")


@dp.materialized_view(
    name=f"{CATALOGO}.silver.pedidos_enriquecidos",
    comment="Pedidos con el segmento vigente del cliente y el vehículo del repartidor",
)
def pedidos_enriquecidos():
    return t.pedidos_enriquecidos(tabla("bronze", "pedidos"), tabla("bronze", "clientes"), tabla("bronze", "repartidores"))


@dp.materialized_view(
    name=f"{CATALOGO}.silver.tiempos_entrega",
    comment="Minutos entre la creación y la entrega de cada pedido, según los eventos de seguimiento",
)
def tiempos_entrega():
    return t.tiempos_entrega(tabla("silver", "seguimiento"))


@dp.materialized_view(
    name=f"{CATALOGO}.gold.entregas_por_distrito",
    comment="Pedidos, ventas, cancelaciones y tiempo de entrega por distrito",
    cluster_by=["distrito"],
)
def entregas_por_distrito():
    return t.entregas_por_distrito(tabla("silver", "pedidos_enriquecidos"), tabla("silver", "tiempos_entrega"))


@dp.materialized_view(
    name=f"{CATALOGO}.gold.desempeno_repartidores",
    comment="Entregas y tiempo promedio por repartidor y tipo de vehículo",
)
def desempeno_repartidores():
    return t.desempeno_repartidores(tabla("silver", "pedidos_enriquecidos"), tabla("silver", "tiempos_entrega"))


@dp.materialized_view(
    name=f"{CATALOGO}.gold.historial_clientes",
    comment="Versiones de cada cliente según el historial SCD tipo 2 de la réplica",
)
def historial_clientes():
    return t.historial_clientes(tabla("bronze", "clientes"))
