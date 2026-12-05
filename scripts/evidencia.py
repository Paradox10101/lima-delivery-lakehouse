import sys
import time
from datetime import UTC, datetime

import plataforma as p

C = p.CATALOGO
COLUMNAS_DE_IDENTIDAD = {"added_by", "owner", "created_by", "updated_by", "run_as", "creator_user_name"}
REINTENTOS = 3
TRABAJOS = ("lima_delivery_replica_y_transformacion", "lima_delivery_seguimiento_por_archivo")
F = p.CATALOGO_FEDERADO

CONSULTAS = (
    (
        "Fuente viva en Azure SQL, leída con Lakehouse Federation",
        f"SELECT (SELECT count(*) FROM {F}.dbo.clientes) AS clientes, (SELECT count(*) FROM {F}.dbo.repartidores) AS repartidores, "
        f"(SELECT count(*) FROM {F}.dbo.pedidos) AS pedidos",
    ),
    (
        "Bronze: réplica con Lakeflow Connect y eventos crudos",
        f"SELECT 'clientes' AS tabla, count(*) AS filas, count_if(__END_AT IS NULL) AS vigentes FROM {C}.bronze.clientes "
        f"UNION ALL SELECT 'repartidores', count(*), count(*) FROM {C}.bronze.repartidores "
        f"UNION ALL SELECT 'pedidos', count(*), count(*) FROM {C}.bronze.pedidos "
        f"UNION ALL SELECT 'seguimiento_crudo', count(*), count(DISTINCT evento_id) FROM {C}.bronze.seguimiento_crudo",
    ),
    (
        "Historial SCD tipo 2: clientes con más de una versión",
        f"SELECT versiones, count(*) AS clientes FROM {C}.gold.historial_clientes GROUP BY versiones ORDER BY versiones",
    ),
    (
        "Ejemplo de historial de un cliente que cambió de distrito o segmento",
        f"WITH cambiado AS (SELECT min(cliente_id) AS id FROM {C}.gold.historial_clientes WHERE versiones > 1) "
        f"SELECT cliente_id, distrito, segmento, updated_at, __END_AT IS NULL AS vigente FROM {C}.bronze.clientes "
        f"WHERE cliente_id = (SELECT id FROM cambiado) ORDER BY updated_at",
    ),
    (
        "Cargas de Data Factory: lo que llegó a bronze y lo que pasó a silver",
        f"SELECT split(split(b.archivo_origen, 'carga=')[1], '/')[0] AS carga, count(*) AS eventos_en_bronze, "
        f"count(b._rescued_data) AS con_datos_rescatados, "
        f"count(s.evento_id) AS eventos_en_silver FROM {C}.bronze.seguimiento_crudo b LEFT JOIN {C}.silver.seguimiento s "
        f"ON b.evento_id = s.evento_id AND b.archivo_origen = s.archivo_origen GROUP BY 1 ORDER BY 1",
    ),
    (
        "Silver: eventos válidos y sin duplicados",
        f"SELECT count(*) AS eventos, count(DISTINCT evento_id) AS eventos_unicos, count(DISTINCT pedido_id) AS pedidos "
        f"FROM {C}.silver.seguimiento",
    ),
    (
        "Calidad de datos: expectativas del pipeline sobre silver.seguimiento",
        "SELECT e.name AS regla, sum(e.passed_records) AS pasaron, sum(e.failed_records) AS fallaron FROM ("
        "SELECT explode(from_json(details:flow_progress:data_quality:expectations, "
        "'array<struct<name:string,dataset:string,passed_records:bigint,failed_records:bigint>>')) AS e "
        f"FROM event_log(TABLE({C}.silver.seguimiento)) WHERE event_type = 'flow_progress') GROUP BY 1 ORDER BY 1",
    ),
    (
        "Gold: entregas por distrito",
        f"SELECT * FROM {C}.gold.entregas_por_distrito ORDER BY pedidos DESC",
    ),
    (
        "Gold: los cinco repartidores con más entregas",
        f"SELECT * FROM {C}.gold.desempeno_repartidores ORDER BY entregas DESC, repartidor_id LIMIT 5",
    ),
    (
        "Gobierno: lo que ve el usuario actual en gold.clientes_contacto",
        f"SELECT is_member('lectores_pii') AS lector_pii, is_member('analistas_lima') AS analista, count(*) AS filas_visibles, "
        f"count(DISTINCT distrito) AS distritos, min(email) AS ejemplo_email, min(telefono) AS ejemplo_telefono "
        f"FROM {C}.gold.clientes_contacto",
    ),
    (
        "Gobierno: etiquetas de las columnas con datos personales",
        f"SELECT column_name, tag_name, tag_value FROM {C}.information_schema.column_tags "
        f"WHERE table_name = 'clientes_contacto' ORDER BY column_name",
    ),
    (
        "OpenSharing: contenido del share",
        "SHOW ALL IN SHARE lima_delivery_socios",
    ),
)


def sin_identidades(columnas, filas):
    visibles = [i for i, c in enumerate(columnas) if c not in COLUMNAS_DE_IDENTIDAD]
    return [columnas[i] for i in visibles], [[fila[i] for i in visibles] for fila in filas]


def tabla_md(columnas, filas):
    if not filas:
        return "_Sin filas._\n"
    lineas = ["| " + " | ".join(columnas) + " |", "|" + "---|" * len(columnas)]
    for fila in filas:
        lineas.append("| " + " | ".join("" if v is None else str(v) for v in fila) + " |")
    return "\n".join(lineas) + "\n"


def hora_utc(milisegundos):
    return datetime.fromtimestamp(milisegundos / 1000, UTC).strftime("%Y-%m-%d %H:%M:%S")


def corridas_de_jobs():
    filas = []
    for nombre in TRABAJOS:
        trabajos = p.json_de(["databricks", "jobs", "list", "--name", nombre, "--output", "json"]) or []
        if not trabajos:
            continue
        corridas = p.json_de(["databricks", "jobs", "list-runs", "--job-id", str(trabajos[0]["job_id"]), "--output", "json"]) or []
        for corrida in sorted(corridas, key=lambda c: c["start_time"]):
            fin = corrida.get("end_time") or 0
            duracion = round((fin - corrida["start_time"]) / 60000, 1) if fin else ""
            filas.append(
                [
                    nombre.removeprefix("lima_delivery_"),
                    hora_utc(corrida["start_time"]),
                    duracion,
                    corrida.get("trigger", ""),
                    corrida["state"].get("result_state", corrida["state"].get("life_cycle_state")),
                ]
            )
    return ["job", "inicio_utc", "minutos", "disparo", "resultado"], filas


def corridas_de_fabrica():
    fabrica = p.salida("fabrica")
    desde = datetime.now(UTC).strftime("%Y-%m-%dT00:00:00Z")
    hasta = datetime.fromtimestamp(time.time() + 86400, UTC).strftime("%Y-%m-%dT00:00:00Z")
    corridas = p.json_de(
        [
            "az",
            "datafactory",
            "pipeline-run",
            "query-by-factory",
            "--resource-group",
            p.GRUPO,
            "--factory-name",
            fabrica,
            "--last-updated-after",
            desde,
            "--last-updated-before",
            hasta,
            "--output",
            "json",
        ]
    )["value"]
    filas = []
    for corrida in sorted(corridas, key=lambda c: c["runStart"]):
        actividades = p.json_de(
            [
                "az",
                "datafactory",
                "activity-run",
                "query-by-pipeline-run",
                "--resource-group",
                p.GRUPO,
                "--factory-name",
                fabrica,
                "--run-id",
                corrida["runId"],
                "--last-updated-after",
                desde,
                "--last-updated-before",
                hasta,
                "--output",
                "json",
            ]
        )["value"]
        salida = actividades[0].get("output", {}) if actividades else {}
        filas.append(
            [
                corrida["runStart"][:19].replace("T", " "),
                corrida["parameters"].get("desde", ""),
                round(corrida["durationInMs"] / 1000),
                salida.get("rowsRead", ""),
                salida.get("rowsCopied", ""),
                corrida["status"],
            ]
        )
    return ["inicio_utc", "desde_ts", "segundos", "leidas", "copiadas", "estado"], filas


def main(nombre):
    p.preparar_databricks()
    warehouse = p.id_warehouse()
    ahora = datetime.now(UTC).strftime("%Y-%m-%d %H:%M UTC")
    partes = [f"# Evidencia: {nombre}\n", f"Generada el {ahora} con `scripts/evidencia.py` sobre el SQL warehouse serverless.\n"]
    partes.append(f"## Corridas de los jobs de Databricks\n\n{tabla_md(*corridas_de_jobs())}")
    print("   ok: corridas de los jobs", flush=True)
    partes.append(f"## Copias de Data Factory\n\n{tabla_md(*corridas_de_fabrica())}")
    print("   ok: copias de Data Factory", flush=True)
    for titulo, consulta in CONSULTAS:
        for intento in range(1, REINTENTOS + 1):
            try:
                columnas, filas = sin_identidades(*p.ejecutar_sql(consulta, warehouse))
                partes.append(f"## {titulo}\n\n{tabla_md(columnas, filas)}")
                break
            except p.ErrorDeComando as error:
                if intento == REINTENTOS:
                    partes.append(f"## {titulo}\n\n_No disponible: {str(error).splitlines()[0][:200]}_\n")
                else:
                    time.sleep(60)
        print(f"   ok: {titulo}", flush=True)
    destino = p.RAIZ / "docs" / "evidencia" / f"{nombre}.md"
    destino.parent.mkdir(parents=True, exist_ok=True)
    destino.write_text("\n".join(partes), encoding="utf-8")
    print(f"   escrito: {destino.relative_to(p.RAIZ)}", flush=True)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "corrida")
