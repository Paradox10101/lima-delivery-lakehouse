from pathlib import Path
from string import Template

import pytest

CARPETA = Path(__file__).resolve().parent.parent / "databricks" / "sql"
VALORES = {
    "catalogo": "lima_delivery",
    "catalogo_federado": "sql_pedidos_federado",
    "conexion": "sql_pedidos",
    "scope": "kv-delivery",
    "servidor": "servidor.database.windows.net",
    "base": "pedidos",
    "ubicacion_externa": "ext_aterrizaje",
    "ubicacion_lago": "ext_lago",
    "credencial": "cred_aterrizaje",
    "ruta_aterrizaje": "abfss://aterrizaje@cuenta.dfs.core.windows.net/",
    "ruta_lago": "abfss://lago@cuenta.dfs.core.windows.net/",
}


def sentencias(nombre):
    texto = Template((CARPETA / nombre).read_text(encoding="utf-8")).substitute(VALORES)
    return [s.strip() for s in texto.split(";\n") if s.strip()]


@pytest.mark.parametrize("archivo", sorted(p.name for p in CARPETA.glob("*.sql")))
def test_plantillas_sin_marcadores_pendientes(archivo):
    for sentencia in sentencias(archivo):
        assert "${" not in sentencia
        assert sentencia.rstrip().endswith(";") is False


def test_catalogo_en_almacenamiento_propio():
    base = " ".join(sentencias("01_base.sql"))
    assert "MANAGED LOCATION 'abfss://lago@cuenta.dfs.core.windows.net/lima_delivery'" in base
    assert base.index("CREATE EXTERNAL LOCATION") < base.index("CREATE CATALOG")


def test_credenciales_solo_desde_secretos():
    conexion = " ".join(sentencias("02_conexiones.sql"))
    assert "secret('kv-delivery', 'sql-usuario')" in conexion
    assert "secret('kv-delivery', 'sql-clave')" in conexion


def test_borrado_cubre_todo_lo_creado():
    creado = " ".join(sentencias("01_base.sql") + sentencias("02_conexiones.sql") + sentencias("04_compartir.sql"))
    borrado = " ".join(sentencias("99_borrar.sql"))
    for objeto in (
        "ext_lago",
        "ext_aterrizaje",
        "lima_delivery",
        "sql_pedidos_federado",
        "sql_pedidos",
        "lima_delivery_socios",
        "socio_logistica",
    ):
        assert objeto in creado
        assert objeto in borrado


def test_gobierno_protege_columnas_personales():
    gobierno = " ".join(sentencias("03_gobierno.sql"))
    assert "ALTER COLUMN email SET MASK" in gobierno
    assert "ALTER COLUMN telefono SET MASK" in gobierno
    assert "SET ROW FILTER" in gobierno


def test_share_no_expone_datos_personales():
    compartir = " ".join(sentencias("04_compartir.sql"))
    assert "clientes_contacto" not in compartir
    assert "ADD TABLE lima_delivery.gold.kpi_distrito_publico" in compartir
