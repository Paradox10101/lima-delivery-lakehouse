from pyspark.sql import DataFrame
from pyspark.sql import functions as F

ESTADOS = ("creado", "asignado", "recogido", "en_camino", "entregado", "cancelado")
REGLAS_SEGUIMIENTO = {
    "evento_presente": "evento_id IS NOT NULL",
    "pedido_presente": "pedido_id IS NOT NULL",
    "estado_conocido": "estado IN ({})".format(", ".join(f"'{e}'" for e in ESTADOS)),
    "hora_presente": "ts_evento IS NOT NULL",
}


def tipar_seguimiento(crudo: DataFrame) -> DataFrame:
    return crudo.select(
        "evento_id",
        F.col("pedido_id").cast("int").alias("pedido_id"),
        F.col("repartidor_id").cast("int").alias("repartidor_id"),
        "distrito",
        "estado",
        F.to_timestamp("ts_evento").alias("ts_evento"),
        F.timestamp_seconds(F.col("ts_cosmos").cast("long")).alias("ts_cosmos"),
        "archivo_origen",
    )


def pedidos_enriquecidos(pedidos: DataFrame, clientes: DataFrame, repartidores: DataFrame) -> DataFrame:
    vigentes = clientes.where(F.col("__END_AT").isNull()).select("cliente_id", "segmento")
    return (
        pedidos.join(vigentes, "cliente_id", "left")
        .join(repartidores.select("repartidor_id", "vehiculo"), "repartidor_id", "left")
        .select("pedido_id", "cliente_id", "repartidor_id", "distrito", "monto", "estado", "segmento", "vehiculo", "creado_en")
    )


def tiempos_entrega(eventos: DataFrame) -> DataFrame:
    return (
        eventos.groupBy("pedido_id")
        .agg(
            F.min(F.when(F.col("estado") == "creado", F.col("ts_evento"))).alias("creado"),
            F.max(F.when(F.col("estado") == "entregado", F.col("ts_evento"))).alias("entregado"),
            F.max(F.when(F.col("estado") == "cancelado", F.lit(1)).otherwise(F.lit(0))).alias("cancelado"),
        )
        .withColumn("minutos_entrega", (F.col("entregado").cast("long") - F.col("creado").cast("long")) / 60)
    )


def entregas_por_distrito(enriquecidos: DataFrame, tiempos: DataFrame) -> DataFrame:
    return (
        enriquecidos.join(tiempos, "pedido_id", "left")
        .groupBy("distrito")
        .agg(
            F.count("*").alias("pedidos"),
            F.round(F.sum("monto"), 2).alias("ventas_soles"),
            F.round(F.avg("monto"), 2).alias("ticket_promedio_soles"),
            F.sum("cancelado").alias("cancelados"),
            F.round(F.avg("minutos_entrega"), 1).alias("minutos_entrega_promedio"),
        )
    )


def desempeno_repartidores(enriquecidos: DataFrame, tiempos: DataFrame) -> DataFrame:
    return (
        enriquecidos.join(tiempos, "pedido_id", "inner")
        .where(F.col("entregado").isNotNull())
        .groupBy("repartidor_id", "vehiculo")
        .agg(F.count("*").alias("entregas"), F.round(F.avg("minutos_entrega"), 1).alias("minutos_entrega_promedio"))
    )


def historial_clientes(clientes: DataFrame) -> DataFrame:
    return clientes.groupBy("cliente_id").agg(F.count("*").alias("versiones"), F.max("updated_at").alias("ultimo_cambio"))
