import json
import os
import secrets
import string
import sys
import tempfile
import time
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit

import plataforma as p

PROVEEDORES = (
    "Microsoft.Databricks",
    "Microsoft.Sql",
    "Microsoft.KeyVault",
    "Microsoft.DocumentDB",
    "Microsoft.DataFactory",
    "Microsoft.Storage",
    "Microsoft.OperationalInsights",
    "Microsoft.Insights",
)
RANGOS_DATABRICKS = "https://www.databricks.com/networking/v1/ip-ranges.json"
APLICACION_DATABRICKS = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d"
REGIONES_SQL_ALTERNAS = ("westus3", "centralus")
CATEGORIAS_DATABRICKS = ("accounts", "jobs", "deltaPipelines", "Ingestion", "unityCatalog", "databrickssql", "secrets")
CATEGORIAS_FABRICA = ("PipelineRuns", "ActivityRuns", "TriggerRuns")
PRESUPUESTO = "presupuesto-lmdlv"
GENERADOR = p.RAIZ / "generador"
ESTADO = p.RAIZ / ".estado"


def clave_sql():
    alfabeto = string.ascii_letters + string.digits
    while True:
        clave = "".join(secrets.choice(alfabeto) for _ in range(24)) + "!a9"
        if any(c.isupper() for c in clave) and any(c.isdigit() for c in clave):
            return clave


def rangos_databricks():
    with urllib.request.urlopen(RANGOS_DATABRICKS, timeout=60) as respuesta:
        datos = json.load(respuesta)
    rangos = []
    for prefijo in datos["prefixes"]:
        if prefijo["platform"] == "azure" and prefijo["region"] == p.UBICACION and prefijo["type"] == "outbound":
            rangos.extend(prefijo["ipv4Prefixes"])
    if not rangos:
        raise SystemExit("No se encontraron rangos de salida de Databricks para la región")
    return rangos


def region_sql():
    suscripcion = p.correr(["az", "account", "show", "--query", "id", "--output", "tsv"]).strip()
    for region in (p.UBICACION, *REGIONES_SQL_ALTERNAS):
        url = (
            f"https://management.azure.com/subscriptions/{suscripcion}/providers/Microsoft.Sql/locations/{region}"
            "/capabilities?api-version=2023-08-01"
        )
        estado = p.correr(["az", "rest", "--method", "get", "--url", url, "--query", "status", "--output", "tsv"]).strip()
        print(f"   Azure SQL en {region}: {estado}", flush=True)
        if estado == "Available":
            return region
    raise SystemExit("Ninguna región candidata acepta servidores nuevos de Azure SQL")


def ip_publica():
    with urllib.request.urlopen("https://api.ipify.org", timeout=30) as respuesta:
        return respuesta.read().decode().strip()


def infraestructura():
    p.paso("Proveedores de recursos")
    for proveedor in PROVEEDORES:
        estado = p.correr(["az", "provider", "show", "--namespace", proveedor, "--query", "registrationState", "--output", "tsv"]).strip()
        if estado != "Registered":
            p.correr(["az", "provider", "register", "--namespace", proveedor, "--wait", "--output", "none"])
            estado = "registrado ahora"
        print(f"   {proveedor}: {estado}", flush=True)
    p.paso(f"Grupo de recursos {p.GRUPO} en {p.UBICACION}")
    p.correr(["az", "group", "create", "--name", p.GRUPO, "--location", p.UBICACION, "--output", "none"])
    p.paso("Parámetros: contraseña nueva, IP pública, rangos de Databricks, usuario y correo")
    clave = os.getenv("SQL_CLAVE") or clave_existente() or clave_sql()
    rangos = rangos_databricks()
    usuario = p.correr(["az", "ad", "signed-in-user", "show", "--query", "id", "--output", "tsv"]).strip()
    databricks = p.correr(["az", "ad", "sp", "show", "--id", APLICACION_DATABRICKS, "--query", "id", "--output", "tsv"]).strip()
    correo = p.correr(["az", "account", "show", "--query", "user.name", "--output", "tsv"]).strip()
    inicio = datetime.now(UTC).strftime("%Y-%m-01")
    parametros = {
        "sqlClave": {"value": clave},
        "ubicacionSql": {"value": region_sql()},
        "ipCliente": {"value": ip_publica()},
        "rangosDatabricks": {"value": rangos},
        "usuarioObjectId": {"value": usuario},
        "databricksObjectId": {"value": databricks},
        "correoAvisos": {"value": correo},
        "inicioPresupuesto": {"value": inicio},
    }
    print(f"   {len(rangos)} rangos de salida de Databricks en {p.UBICACION}", flush=True)
    with tempfile.TemporaryDirectory() as carpeta:
        archivo = Path(carpeta) / "parametros.json"
        archivo.write_text(json.dumps({"parameters": parametros}), encoding="utf-8")
        p.paso("Validación del Bicep")
        p.correr(
            [
                "az",
                "deployment",
                "group",
                "validate",
                "--resource-group",
                p.GRUPO,
                "--template-file",
                str(p.RAIZ / "infra" / "main.bicep"),
                "--parameters",
                f"@{archivo}",
                "--output",
                "none",
            ]
        )
        p.paso("Despliegue del Bicep (Databricks, Azure SQL, Key Vault, ADLS, Access Connector, Cosmos DB, Data Factory, Monitor)")
        p.correr(
            [
                "az",
                "deployment",
                "group",
                "create",
                "--resource-group",
                p.GRUPO,
                "--name",
                p.DESPLIEGUE,
                "--template-file",
                str(p.RAIZ / "infra" / "main.bicep"),
                "--parameters",
                f"@{archivo}",
                "--output",
                "none",
            ]
        )
    for nombre, valor in p.salidas().items():
        if nombre not in ("workspaceId", "bovedaId", "registrosId", "grupoAccionesId", "baseSqlId", "conectorAccesoId"):
            print(f"   {nombre}: {valor['value']}", flush=True)


def clave_existente():
    servidores = p.json_de(["az", "sql", "server", "list", "--resource-group", p.GRUPO, "--output", "json"]) or []
    if not servidores:
        return None
    return leer_secreto("sql-clave")


def leer_secreto(nombre):
    boveda = p.correr(["az", "keyvault", "list", "--resource-group", p.GRUPO, "--query", "[0].name", "--output", "tsv"]).strip()
    return p.correr(
        ["az", "keyvault", "secret", "show", "--vault-name", boveda, "--name", nombre, "--query", "value", "--output", "tsv"],
        silencioso=True,
    ).strip()


def databricks_base():
    p.preparar_databricks()
    p.paso("Unity Catalog del workspace")
    actual = p.json_de(["databricks", "metastores", "current", "--output", "json"])
    print(f"   metastore asignado: {actual.get('metastore_id', 'ninguno')}", flush=True)
    p.paso(f"SQL warehouse {p.WAREHOUSE}")
    if not p.id_warehouse():
        p.correr(
            [
                "databricks",
                "warehouses",
                "create",
                "--name",
                p.WAREHOUSE,
                "--cluster-size",
                "2X-Small",
                "--auto-stop-mins",
                "5",
                "--max-num-clusters",
                "1",
                "--enable-serverless-compute",
                "--warehouse-type",
                "PRO",
                "--no-wait",
                "--output",
                "json",
            ]
        )
    print(f"   id: {p.id_warehouse()}", flush=True)
    p.paso("Credencial de almacenamiento con el Access Connector (identidad administrada)")
    credenciales = [c["name"] for c in p.json_de(["databricks", "storage-credentials", "list", "--output", "json"]) or []]
    if p.CREDENCIAL not in credenciales:
        cuerpo = {
            "name": p.CREDENCIAL,
            "azure_managed_identity": {"access_connector_id": p.salida("conectorAccesoId")},
            "comment": "Identidad administrada del Access Connector sobre los contenedores lago y aterrizaje",
        }
        p.correr(["databricks", "storage-credentials", "create", "--json", json.dumps(cuerpo)])
    print(f"   credencial: {p.CREDENCIAL}", flush=True)
    p.paso("Ubicaciones externas, catálogo con almacenamiento administrado propio y schemas")
    valores = p.valores_sql()
    p.ejecutar_archivo_sql("01_base.sql", valores)
    p.paso(f"Secret scope {p.SCOPE} respaldado por Key Vault")
    scopes = [s["name"] for s in p.json_de(["databricks", "secrets", "list-scopes", "--output", "json"]) or []]
    if p.SCOPE not in scopes:
        cuerpo = {
            "scope": p.SCOPE,
            "scope_backend_type": "AZURE_KEYVAULT",
            "backend_azure_keyvault": {"resource_id": p.salida("bovedaId"), "dns_name": p.salida("bovedaUri")},
        }
        p.correr(["databricks", "secrets", "create-scope", "--json", json.dumps(cuerpo)])
    secretos = [s["key"] for s in p.json_de(["databricks", "secrets", "list-secrets", p.SCOPE, "--output", "json"]) or []]
    print(f"   secretos visibles: {', '.join(sorted(secretos))}", flush=True)
    p.paso("Conexión a Azure SQL y catálogo federado")
    p.ejecutar_archivo_sql("02_conexiones.sql", valores)


def verificar_federacion():
    p.preparar_databricks()
    p.paso("Consulta federada a Azure SQL desde Databricks")
    columnas, filas = p.ejecutar_sql(
        f"SELECT (SELECT count(*) FROM {p.CATALOGO_FEDERADO}.dbo.clientes) AS clientes, "
        f"(SELECT count(*) FROM {p.CATALOGO_FEDERADO}.dbo.repartidores) AS repartidores, "
        f"(SELECT count(*) FROM {p.CATALOGO_FEDERADO}.dbo.pedidos) AS pedidos"
    )
    print(f"   {dict(zip(columnas, filas[0], strict=True))}", flush=True)


def generador(*argumentos):
    entorno = os.environ.copy()
    entorno["PYTHONPATH"] = str(GENERADOR)
    import subprocess

    resultado = subprocess.run(
        [sys.executable, "-m", "lima_delivery", *argumentos], capture_output=True, text=True, encoding="utf-8", env=entorno
    )
    if resultado.returncode != 0:
        raise p.ErrorDeComando(resultado.stderr.strip()[-2000:])
    return resultado.stdout.strip()


def credenciales_fuentes():
    os.environ["SQL_SERVIDOR"] = p.salida("servidorSql")
    os.environ["SQL_BASE"] = p.salida("baseSql")
    os.environ["SQL_USUARIO"] = leer_secreto("sql-usuario")
    os.environ["SQL_CLAVE"] = leer_secreto("sql-clave")
    cuenta = p.salida("cosmosCuenta")
    if cuenta:
        os.environ["COSMOS_PUNTO"] = p.correr(
            ["az", "cosmosdb", "show", "--resource-group", p.GRUPO, "--name", cuenta, "--query", "documentEndpoint", "--output", "tsv"]
        ).strip()
        os.environ["COSMOS_CLAVE"] = p.correr(
            [
                "az",
                "cosmosdb",
                "keys",
                "list",
                "--resource-group",
                p.GRUPO,
                "--name",
                cuenta,
                "--query",
                "primaryMasterKey",
                "--output",
                "tsv",
            ],
            silencioso=True,
        ).strip()


def cargar_sql():
    credenciales_fuentes()
    p.paso("Carga inicial de Azure SQL")
    print("   " + generador("cargar-sql"), flush=True)


def cargar_cosmos(lote, semilla=11):
    credenciales_fuentes()
    p.paso(f"Eventos de seguimiento en Cosmos DB, lote {lote}, semilla {semilla}")
    print("   " + generador("cargar-cosmos", "--lote", str(lote), "--semilla", str(semilla)), flush=True)


def correr_fabrica(desde):
    p.paso(f"Data Factory: copia incremental desde _ts > {desde}")
    p.correr(["az", "extension", "add", "--name", "datafactory", "--upgrade", "--only-show-errors"])
    corrida = p.json_de(
        [
            "az",
            "datafactory",
            "pipeline",
            "create-run",
            "--resource-group",
            p.GRUPO,
            "--factory-name",
            p.salida("fabrica"),
            "--name",
            "pl_seguimiento_incremental",
            "--parameters",
            json.dumps({"desde": desde}),
            "--output",
            "json",
        ]
    )
    while True:
        estado = p.json_de(
            [
                "az",
                "datafactory",
                "pipeline-run",
                "show",
                "--resource-group",
                p.GRUPO,
                "--factory-name",
                p.salida("fabrica"),
                "--run-id",
                corrida["runId"],
                "--output",
                "json",
            ]
        )
        if estado["status"] not in ("Queued", "InProgress"):
            break
        time.sleep(10)
    print(f"   corrida {corrida['runId']}: {estado['status']}", flush=True)
    if estado["status"] != "Succeeded":
        raise p.ErrorDeComando(estado.get("message", "La copia de Data Factory falló"))


def variables_bundle(estado_disparador="PAUSED"):
    return {
        "ruta_aterrizaje": p.salida("rutaAterrizaje"),
        "correo_avisos": p.correr(["az", "account", "show", "--query", "user.name", "--output", "tsv"]).strip(),
        "estado_disparador": estado_disparador,
    }


def desplegar_bundle(estado_disparador="PAUSED"):
    p.preparar_databricks()
    p.paso(f"Bundle: Lakeflow Connect, pipeline de transformación y jobs (disparador {estado_disparador})")
    variables = variables_bundle(estado_disparador)
    p.bundle("validate", variables=variables)
    salida = p.bundle("deploy", variables=variables)
    print("   " + salida.strip().splitlines()[-1], flush=True)


def correr_job(clave):
    p.preparar_databricks()
    p.paso(f"Job {clave}")
    salida = p.bundle("run", clave, variables=variables_bundle())
    print("   " + "\n   ".join(salida.strip().splitlines()[-4:]), flush=True)


def gobierno():
    p.preparar_databricks()
    p.paso("Gobierno: máscaras, filtro de filas, etiquetas, comentarios y liquid clustering")
    p.ejecutar_archivo_sql("03_gobierno.sql", p.valores_sql())


def compartir():
    p.preparar_databricks()
    p.paso("OpenSharing en el metastore")
    metastore = p.json_de(["databricks", "metastores", "get", id_metastore(), "--output", "json"])
    estado = ESTADO / "metastore.json"
    if not estado.exists():
        ESTADO.mkdir(exist_ok=True)
        estado.write_text(json.dumps({"delta_sharing_scope": metastore.get("delta_sharing_scope", "INTERNAL")}), encoding="utf-8")
    print(f"   alcance previo: {json.loads(estado.read_text(encoding='utf-8'))['delta_sharing_scope']}", flush=True)
    p.correr(
        [
            "databricks",
            "metastores",
            "update",
            id_metastore(),
            "--delta-sharing-scope",
            "INTERNAL_AND_EXTERNAL",
            "--delta-sharing-recipient-token-lifetime-in-seconds",
            "86400",
        ]
    )
    print("   alcance actual: INTERNAL_AND_EXTERNAL, token de 24 horas", flush=True)
    p.paso("Share y destinatario")
    p.ejecutar_archivo_sql("04_compartir.sql", p.valores_sql())


def leer_share():
    import delta_sharing

    p.preparar_databricks()
    p.paso("Lectura del share como lo haría el socio, con el cliente abierto delta-sharing")
    destinatario = p.json_de(["databricks", "recipients", "get", "socio_logistica", "--output", "json"])
    token = urlsplit(destinatario["tokens"][0]["activation_url"]).query
    with tempfile.TemporaryDirectory() as carpeta:
        perfil = Path(carpeta) / "socio.share"
        try:
            perfil.write_text(
                p.correr(["databricks", "recipient-activation", "retrieve-token", token, "--output", "json"]), encoding="utf-8"
            )
        except p.ErrorDeComando as error:
            raise p.ErrorDeComando(str(error).replace(token, "[REDACTADO]").splitlines()[0]) from None
        cliente = delta_sharing.SharingClient(str(perfil))
        tablas = [f"{t.share}.{t.schema}.{t.name}" for t in cliente.list_all_tables()]
        print(f"   tablas visibles para el socio: {tablas}", flush=True)
        datos = delta_sharing.load_as_pandas(f"{perfil}#{tablas[0]}")
    print(f"   filas leídas: {len(datos)}; columnas: {list(datos.columns)}", flush=True)
    print(datos.sort_values("pedidos", ascending=False).head(3).to_string(index=False), flush=True)
    print("   el perfil con el token se borró al terminar; nunca se guarda en el repositorio", flush=True)


def id_metastore():
    return p.json_de(["databricks", "metastores", "current", "--output", "json"])["metastore_id"]


def grupos():
    p.preparar_databricks()
    p.paso("Grupos del workspace para demostrar las máscaras y el filtro de filas")
    existentes = {g["displayName"] for g in p.json_de(["databricks", "groups", "list", "--output", "json"]) or []}
    for grupo in ("analistas_lima", "lectores_pii"):
        if grupo in existentes:
            print(f"   {grupo}: ya existe", flush=True)
            continue
        try:
            p.correr(["databricks", "groups", "create", "--display-name", grupo])
            print(f"   {grupo}: creado", flush=True)
        except p.ErrorDeComando as error:
            print(f"   {grupo}: no se pudo crear ({str(error)[:160]})", flush=True)


def ver_gobierno(etiqueta):
    p.preparar_databricks()
    p.paso(f"Vista gobernada de gold.clientes_contacto ({etiqueta})")
    columnas, filas = p.ejecutar_sql(
        f"SELECT is_member('lectores_pii') AS lector_pii, is_member('analistas_lima') AS analista, "
        f"count(*) AS filas_visibles, count(DISTINCT distrito) AS distritos, min(email) AS ejemplo_email, "
        f"min(telefono) AS ejemplo_telefono FROM {p.CATALOGO}.gold.clientes_contacto"
    )
    print(f"   {dict(zip(columnas, filas[0], strict=True))}", flush=True)


def id_usuario_databricks():
    return p.json_de(["databricks", "current-user", "me", "--output", "json"])["id"]


def id_grupo(nombre):
    for grupo in p.json_de(["databricks", "groups", "list", "--output", "json"]) or []:
        if grupo["displayName"] == nombre:
            return grupo["id"]
    raise p.ErrorDeComando(f"No existe el grupo {nombre}")


def membresia(nombre, agregar):
    p.preparar_databricks()
    operacion = (
        {"op": "add", "path": "members", "value": [{"value": id_usuario_databricks()}]}
        if agregar
        else {"op": "remove", "path": f'members[value eq "{id_usuario_databricks()}"]'}
    )
    cuerpo = {"schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"], "Operations": [operacion]}
    p.correr(["databricks", "groups", "patch", id_grupo(nombre), "--json", json.dumps(cuerpo)])
    print(f"   usuario actual {'agregado a' if agregar else 'retirado de'} {nombre}", flush=True)


def esperar_corrida_por_archivo(desde_ms, espera_s=1800):
    p.preparar_databricks()
    p.paso("Esperando la corrida que dispara la llegada del archivo")
    trabajos = p.json_de(["databricks", "jobs", "list", "--name", "lima_delivery_seguimiento_por_archivo", "--output", "json"])
    trabajo = trabajos[0]["job_id"]
    limite = time.monotonic() + espera_s
    while time.monotonic() < limite:
        corridas = p.json_de(["databricks", "jobs", "list-runs", "--job-id", str(trabajo), "--output", "json"]) or []
        nuevas = [c for c in corridas if c.get("start_time", 0) >= desde_ms]
        if nuevas:
            corrida = nuevas[0]
            ciclo = corrida["state"]["life_cycle_state"]
            if ciclo in ("TERMINATED", "INTERNAL_ERROR", "SKIPPED"):
                resultado = corrida["state"].get("result_state", ciclo)
                print(f"   corrida {corrida['run_id']} disparada por archivo: {resultado}", flush=True)
                if resultado != "SUCCESS":
                    raise p.ErrorDeComando(f"La corrida por archivo terminó en {resultado}")
                return
        time.sleep(30)
    raise p.ErrorDeComando("No llegó la corrida por archivo a tiempo")


def activar_disparador_y_copiar(desde, espera_lectura_s=180, espera_disparo_s=300):
    desplegar_bundle("UNPAUSED")
    try:
        p.paso(f"Pausa de {espera_lectura_s} s para que el disparador haga su primera lectura de la carpeta")
        time.sleep(espera_lectura_s)
        inicio_ms = int(time.time() * 1000)
        correr_fabrica(desde)
        try:
            esperar_corrida_por_archivo(inicio_ms, espera_s=espera_disparo_s)
        except p.ErrorDeComando as error:
            print(f"   {error} en {espera_disparo_s} s; se corre el mismo job a mano", flush=True)
            correr_job("seguimiento_por_archivo")
    finally:
        desplegar_bundle("PAUSED")


def incremental():
    p.paso("Corrida incremental: cambios en Azure SQL y eventos nuevos en Cosmos DB")
    credenciales_fuentes()
    print("   " + generador("cambiar-sql"), flush=True)
    correr_job("replica_y_transformacion")
    desde = int(time.time()) - 5
    ESTADO.mkdir(exist_ok=True)
    (ESTADO / "incremental.json").write_text(json.dumps({"desde": desde}), encoding="utf-8")
    cargar_cosmos(2)
    activar_disparador_y_copiar(desde)


def fallas():
    p.paso("Lote con eventos defectuosos para probar las expectativas de calidad")
    desde = int(time.time()) - 5
    cargar_cosmos(3)
    activar_disparador_y_copiar(desde, espera_lectura_s=30)


def fallas_con_mapeo():
    p.paso("Lote de fallas con otros evento_id, copiado con el mapeo explícito de Data Factory")
    desde = int(time.time()) - 5
    cargar_cosmos(3, semilla=12)
    correr_fabrica(desde)
    correr_job("seguimiento_por_archivo")


def reenvio():
    desde = json.loads((ESTADO / "incremental.json").read_text(encoding="utf-8"))["desde"]
    p.paso(f"Reenvío de la misma ventana de Cosmos DB (_ts > {desde}) para probar la deduplicación")
    activar_disparador_y_copiar(desde, espera_lectura_s=30)


def borrar_unity_catalog():
    p.preparar_databricks()
    p.paso("Unity Catalog: destinatario, share, catálogos, conexión y ubicaciones externas")
    p.ejecutar_archivo_sql("99_borrar.sql", p.valores_sql())
    p.correr(["databricks", "storage-credentials", "delete", p.CREDENCIAL, "--force"])
    estado = ESTADO / "metastore.json"
    alcance = json.loads(estado.read_text(encoding="utf-8"))["delta_sharing_scope"] if estado.exists() else "INTERNAL"
    p.correr(["databricks", "metastores", "update", id_metastore(), "--delta-sharing-scope", alcance])
    print(f"   alcance de OpenSharing devuelto a {alcance}", flush=True)


def id_recurso(nombre, tipo):
    return p.correr(
        [
            "az",
            "resource",
            "show",
            "--resource-group",
            p.GRUPO,
            "--name",
            nombre,
            "--resource-type",
            tipo,
            "--query",
            "id",
            "--output",
            "tsv",
        ]
    ).strip()


def diagnostico(recurso, nombre, elegidas, tablas_por_recurso=False):
    respuesta = p.json_de(["az", "monitor", "diagnostic-settings", "categories", "list", "--resource", recurso, "--output", "json"])
    disponibles = {c["name"] for c in (respuesta["value"] if isinstance(respuesta, dict) else respuesta)}
    faltan = [c for c in elegidas if c not in disponibles]
    if faltan:
        raise p.ErrorDeComando(f"Categorías no disponibles en {nombre}: {faltan}")
    argumentos = [
        "az",
        "monitor",
        "diagnostic-settings",
        "create",
        "--name",
        nombre,
        "--resource",
        recurso,
        "--workspace",
        p.salida("registrosId"),
        "--logs",
        json.dumps([{"category": c, "enabled": True} for c in elegidas]),
        "--output",
        "none",
    ]
    if tablas_por_recurso:
        argumentos += ["--export-to-resource-specific", "true"]
    p.correr(argumentos)
    print(f"   {nombre}: {', '.join(elegidas)}", flush=True)


def alerta_metrica(nombre, recurso, condicion, descripcion):
    p.correr(
        [
            "az",
            "monitor",
            "metrics",
            "alert",
            "create",
            "--name",
            nombre,
            "--resource-group",
            p.GRUPO,
            "--scopes",
            recurso,
            "--condition",
            condicion,
            "--window-size",
            "1h",
            "--evaluation-frequency",
            "15m",
            "--severity",
            "2",
            "--action",
            p.salida("grupoAccionesId"),
            "--description",
            descripcion,
            "--output",
            "none",
        ]
    )
    print(f"   alerta {nombre}: {condicion}", flush=True)


def monitoreo():
    p.paso("Diagnóstico hacia Log Analytics")
    workspace = p.salida("workspaceId")
    fabrica = id_recurso(p.salida("fabrica"), "Microsoft.DataFactory/factories")
    diagnostico(workspace, "diag-databricks", CATEGORIAS_DATABRICKS)
    diagnostico(fabrica, "diag-data-factory", CATEGORIAS_FABRICA, tablas_por_recurso=True)
    p.paso("Alertas por métrica con el grupo de acciones del proyecto")
    alerta_metrica(
        "alerta-adf-corridas-fallidas", fabrica, "total PipelineFailedRuns > 0", "Alguna corrida de Data Factory falló en la última hora"
    )
    metricas = p.json_de(
        [
            "az",
            "monitor",
            "metrics",
            "list-definitions",
            "--resource",
            p.salida("baseSqlId"),
            "--query",
            "[].name.value",
            "--output",
            "json",
        ]
    )
    if "free_amount_remaining" in metricas:
        alerta_metrica(
            "alerta-sql-cuota-gratis",
            p.salida("baseSqlId"),
            "min free_amount_remaining < 20000",
            "Quedan menos de 20 000 segundos de vCore gratis este mes en la base de pedidos",
        )
    else:
        print("   la base no expone free_amount_remaining; no se crea la alerta de cuota gratis", flush=True)


def borrar_azure(espera_s=3600):
    p.paso(f"Grupo de recursos {p.GRUPO}")
    boveda = p.correr(["az", "keyvault", "list", "--resource-group", p.GRUPO, "--query", "[0].name", "--output", "tsv"]).strip()
    p.correr(["az", "group", "delete", "--name", p.GRUPO, "--yes", "--no-wait"])
    limite = time.monotonic() + espera_s
    while p.correr(["az", "group", "exists", "--name", p.GRUPO]).strip() == "true":
        if time.monotonic() > limite:
            raise p.ErrorDeComando("El grupo sigue borrándose; vuelva a correr este paso más tarde")
        time.sleep(30)
    print("   grupo borrado", flush=True)
    if boveda:
        p.correr(["az", "keyvault", "purge", "--name", boveda])
        print(f"   Key Vault {boveda} purgado; el nombre queda libre", flush=True)
    restantes = p.correr(["az", "keyvault", "list-deleted", "--query", f"[?name=='{boveda}'].name", "--output", "tsv"]).strip()
    print(f"   bóvedas en borrado suave con ese nombre: {restantes or 'ninguna'}", flush=True)
    suscripcion = p.correr(["az", "account", "show", "--query", "id", "--output", "tsv"]).strip()
    presupuesto = (
        f"https://management.azure.com/subscriptions/{suscripcion}/resourceGroups/{p.GRUPO}"
        f"/providers/Microsoft.Consumption/budgets/{PRESUPUESTO}?api-version=2024-08-01"
    )
    p.correr(["az", "rest", "--method", "delete", "--url", presupuesto])
    print(f"   presupuesto {PRESUPUESTO} borrado; no se elimina solo con el grupo de recursos", flush=True)


PASOS = {
    "infraestructura": infraestructura,
    "databricks": databricks_base,
    "bundle": desplegar_bundle,
    "cargar-sql": cargar_sql,
    "federacion": verificar_federacion,
    "cosmos-1": lambda: cargar_cosmos(1),
    "fabrica-1": lambda: correr_fabrica(0),
    "job-replica": lambda: correr_job("replica_y_transformacion"),
    "grupos": grupos,
    "gobierno": gobierno,
    "ver-gobierno": lambda: ver_gobierno("usuario sin grupos"),
    "unirse-pii": lambda: membresia("lectores_pii", True),
    "ver-gobierno-pii": lambda: ver_gobierno("usuario en lectores_pii"),
    "salir-pii": lambda: membresia("lectores_pii", False),
    "unirse-analistas": lambda: membresia("analistas_lima", True),
    "ver-gobierno-ambos": lambda: ver_gobierno("usuario en lectores_pii y analistas_lima"),
    "salir-analistas": lambda: membresia("analistas_lima", False),
    "compartir": compartir,
    "leer-share": leer_share,
    "incremental": incremental,
    "reenvio": reenvio,
    "fallas": fallas,
    "fallas-mapeo": fallas_con_mapeo,
    "monitoreo": monitoreo,
    "borrar-uc": borrar_unity_catalog,
    "borrar-azure": borrar_azure,
}


if __name__ == "__main__":
    for nombre in sys.argv[1:]:
        PASOS[nombre]()
