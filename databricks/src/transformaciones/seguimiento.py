from logica_delivery.transformaciones import REGLAS_SEGUIMIENTO, tipar_seguimiento
from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOGO = spark.conf.get("lima.catalogo")
RUTA_SEGUIMIENTO = spark.conf.get("lima.ruta_seguimiento")


@dp.table(
    name=f"{CATALOGO}.bronze.seguimiento_crudo",
    comment="Eventos de seguimiento tal como los deja Data Factory en la zona de aterrizaje, leídos con Auto Loader",
)
def seguimiento_crudo():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .load(RUTA_SEGUIMIENTO)
        .withColumn("archivo_origen", F.col("_metadata.file_path"))
        .withColumn("ts_carga", F.current_timestamp())
    )


@dp.table(
    name=f"{CATALOGO}.silver.seguimiento",
    comment="Eventos de seguimiento válidos y sin duplicados, con tipos corregidos",
)
@dp.expect_all_or_drop(REGLAS_SEGUIMIENTO)
def seguimiento():
    return (
        tipar_seguimiento(spark.readStream.table(f"{CATALOGO}.bronze.seguimiento_crudo"))
        .withWatermark("ts_evento", "1 day")
        .dropDuplicatesWithinWatermark(["evento_id"])
    )
