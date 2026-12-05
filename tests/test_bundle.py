from pathlib import Path

import yaml

CARPETA = Path(__file__).resolve().parent.parent / "databricks"


def cargar(nombre):
    return yaml.safe_load((CARPETA / nombre).read_text(encoding="utf-8"))


def test_ingesta_desde_catalogo_federado_con_cursor_y_llaves():
    ingesta = cargar("resources/ingesta.yml")["resources"]["pipelines"]["ingesta_sql"]["ingestion_definition"]
    assert ingesta["ingest_from_uc_foreign_catalog"] is True
    for objeto in ingesta["objects"]:
        configuracion = objeto["table"]["table_configuration"]
        assert configuracion["primary_keys"]
        assert configuracion["query_based_connector_config"]["cursor_columns"] == ["updated_at"]
        assert configuracion["scd_type"] in ("SCD_TYPE_1", "SCD_TYPE_2")


def test_clientes_guarda_historial():
    objetos = cargar("resources/ingesta.yml")["resources"]["pipelines"]["ingesta_sql"]["ingestion_definition"]["objects"]
    tipos = {o["table"]["source_table"]: o["table"]["table_configuration"]["scd_type"] for o in objetos}
    assert tipos == {"clientes": "SCD_TYPE_2", "repartidores": "SCD_TYPE_1", "pedidos": "SCD_TYPE_1"}


def test_disparador_por_archivo_nace_pausado():
    variables = cargar("databricks.yml")["variables"]
    assert variables["estado_disparador"]["default"] == "PAUSED"
    trabajo = cargar("resources/transformacion.yml")["resources"]["jobs"]["seguimiento_por_archivo"]
    assert trabajo["trigger"]["pause_status"] == "${var.estado_disparador}"
    assert trabajo["max_concurrent_runs"] == 1


def test_transformacion_serverless():
    pipeline = cargar("resources/transformacion.yml")["resources"]["pipelines"]["transformacion"]
    assert pipeline["serverless"] is True
    assert pipeline["continuous"] is False
