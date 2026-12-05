import json
import os
import shutil
import subprocess
import time
from pathlib import Path
from string import Template

RAIZ = Path(__file__).resolve().parent.parent
GRUPO = os.getenv("GRUPO", "rg-lima-delivery")
UBICACION = os.getenv("UBICACION", "westus2")
DESPLIEGUE = "lima-delivery"
CATALOGO = "lima_delivery"
CATALOGO_FEDERADO = "sql_pedidos_federado"
CONEXION = "sql_pedidos"
SCOPE = "kv-delivery"
WAREHOUSE = "lima-delivery-wh"
CREDENCIAL = "cred_aterrizaje"
UBICACION_EXTERNA = "ext_aterrizaje"
UBICACION_LAGO = "ext_lago"
ESTADOS_FINALES = {"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"}


class ErrorDeComando(RuntimeError):
    pass


def ejecutable(nombre):
    ruta = shutil.which(nombre)
    if not ruta:
        raise SystemExit(f"No se encontró {nombre} en el PATH")
    return ruta


def correr(argumentos, entrada=None, silencioso=False):
    resultado = subprocess.run(
        [ejecutable(argumentos[0]), *argumentos[1:]],
        capture_output=True,
        text=True,
        encoding="utf-8",
        input=entrada,
        env=os.environ.copy(),
    )
    if resultado.returncode != 0:
        mensaje = (resultado.stderr or resultado.stdout).strip()
        raise ErrorDeComando(mensaje if not silencioso else f"Falló {argumentos[0]} {argumentos[1]}")
    return resultado.stdout


def json_de(argumentos):
    salida = correr(argumentos)
    return json.loads(salida) if salida.strip() else None


def paso(titulo):
    print(f"\n== {titulo}", flush=True)


def salidas():
    return json_de(
        [
            "az",
            "deployment",
            "group",
            "show",
            "--resource-group",
            GRUPO,
            "--name",
            DESPLIEGUE,
            "--query",
            "properties.outputs",
            "--output",
            "json",
        ]
    )


def salida(nombre):
    return salidas()[nombre]["value"]


def preparar_databricks():
    os.environ["DATABRICKS_HOST"] = "https://" + salida("workspaceUrl")
    os.environ["DATABRICKS_AUTH_TYPE"] = "azure-cli"


def id_warehouse():
    for warehouse in json_de(["databricks", "warehouses", "list", "--output", "json"]) or []:
        if warehouse.get("name") == WAREHOUSE:
            return warehouse["id"]
    return None


def ejecutar_sql(sentencia, warehouse=None, espera_s=600):
    warehouse = warehouse or id_warehouse()
    pedido = {
        "warehouse_id": warehouse,
        "statement": sentencia,
        "wait_timeout": "30s",
        "on_wait_timeout": "CONTINUE",
        "format": "JSON_ARRAY",
        "disposition": "INLINE",
    }
    respuesta = json.loads(correr(["databricks", "api", "post", "/api/2.0/sql/statements", "--json", json.dumps(pedido)]))
    limite = time.monotonic() + espera_s
    while respuesta["status"]["state"] not in ESTADOS_FINALES:
        if time.monotonic() > limite:
            raise ErrorDeComando("La sentencia no terminó a tiempo")
        time.sleep(3)
        respuesta = json.loads(correr(["databricks", "api", "get", f"/api/2.0/sql/statements/{respuesta['statement_id']}"]))
    if respuesta["status"]["state"] != "SUCCEEDED":
        raise ErrorDeComando(respuesta["status"].get("error", {}).get("message", respuesta["status"]["state"]))
    columnas = [c["name"] for c in respuesta.get("manifest", {}).get("schema", {}).get("columns", [])]
    return columnas, respuesta.get("result", {}).get("data_array", []) or []


def sentencias_de(archivo, valores):
    texto = Template((RAIZ / "databricks" / "sql" / archivo).read_text(encoding="utf-8")).substitute(valores)
    return [s.strip() for s in texto.split(";\n") if s.strip()]


def ejecutar_archivo_sql(archivo, valores):
    warehouse = id_warehouse()
    for sentencia in sentencias_de(archivo, valores):
        primera_linea = sentencia.splitlines()[0][:90]
        ejecutar_sql(sentencia, warehouse)
        print(f"   ok: {primera_linea}", flush=True)


def valores_sql():
    return {
        "catalogo": CATALOGO,
        "catalogo_federado": CATALOGO_FEDERADO,
        "conexion": CONEXION,
        "scope": SCOPE,
        "servidor": salida("servidorSql"),
        "base": salida("baseSql"),
        "ubicacion_externa": UBICACION_EXTERNA,
        "ubicacion_lago": UBICACION_LAGO,
        "credencial": CREDENCIAL,
        "ruta_aterrizaje": salida("rutaAterrizaje"),
        "ruta_lago": salida("rutaLago"),
    }


def bundle(*argumentos, variables=None):
    entorno = os.environ.copy()
    for clave, valor in (variables or {}).items():
        entorno[f"BUNDLE_VAR_{clave}"] = valor
    resultado = subprocess.run(
        [ejecutable("databricks"), "bundle", *argumentos, "-t", "dev"],
        capture_output=True,
        text=True,
        encoding="utf-8",
        cwd=RAIZ / "databricks",
        env=entorno,
    )
    if resultado.returncode != 0:
        raise ErrorDeComando((resultado.stderr or resultado.stdout).strip())
    return resultado.stdout + resultado.stderr
