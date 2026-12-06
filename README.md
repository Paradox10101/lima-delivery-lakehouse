# Lima Delivery Lakehouse

![Azure Databricks](https://img.shields.io/badge/Azure_Databricks-serverless-FF3621?logo=databricks&logoColor=white)
![Lakeflow Connect](https://img.shields.io/badge/Lakeflow_Connect-query--based-1B3139)
![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-gobierno-1B3139)
![Azure Data Factory](https://img.shields.io/badge/Azure_Data_Factory-copia_incremental-0078D4)
![Cosmos DB](https://img.shields.io/badge/Azure_Cosmos_DB-NoSQL-0078D4)
![Azure SQL](https://img.shields.io/badge/Azure_SQL_Database-free_tier-0078D4)
![Bicep](https://img.shields.io/badge/IaC-Bicep-2E7D32)
[![Calidad](https://github.com/Paradox10101/lima-delivery-lakehouse/actions/workflows/calidad.yml/badge.svg)](https://github.com/Paradox10101/lima-delivery-lakehouse/actions/workflows/calidad.yml)
![Licencia MIT](https://img.shields.io/badge/licencia-MIT-lightgrey)

Lakehouse de una empresa de delivery en Lima, construido en Azure Databricks con Unity Catalog:
- **Fuentes:** una base transaccional en Azure SQL Database (clientes, repartidores y pedidos) y una base NoSQL en Azure Cosmos DB (eventos de seguimiento de cada pedido).
- **Ingesta:** Lakeflow Connect replica Azure SQL de forma incremental, con historial SCD tipo 2 de los clientes; Azure Data Factory copia los eventos nuevos de Cosmos DB a una zona de aterrizaje en ADLS Gen2, y Auto Loader los toma desde allí.
- **Transformación:** un pipeline declarativo de Lakeflow limpia, valida y deduplica los eventos, y arma las capas silver y gold.
- **Gobierno:** correo y teléfono enmascarados, filas filtradas por distrito según el grupo del usuario, etiquetas de datos personales y comentarios en el catálogo.
- **Compartir:** un socio externo lee los indicadores por distrito con OpenSharing, sin cuenta de Databricks.
- **Operación:** todo se despliega y se borra con un script; presupuesto, alertas y registros de auditoría incluidos.

<table>
<tr>
<td width="50%"><a href="docs/img/01_pipeline_transformacion.png"><img src="docs/img/01_pipeline_transformacion.png" alt="Pipeline de transformación de bronze a gold"></a></td>
<td width="50%"><a href="docs/img/06_linaje.png"><img src="docs/img/06_linaje.png" alt="Linaje de Unity Catalog hasta la tabla compartida"></a></td>
</tr>
<tr>
<td>El pipeline declarativo, de la zona de aterrizaje a gold</td>
<td>El linaje en Unity Catalog, de bronze a la tabla que se comparte</td>
</tr>
</table>

**Resultados en Azure** (desplegado y probado el 5 de diciembre de 2026; detalle en la [sección 12](#12-evidencia-de-ejecución)):

| Qué se probó | Resultado |
|---|---|
| Réplica incremental de Azure SQL con Lakeflow Connect | 1.000 pedidos, 20 repartidores y 200 clientes; tras cambiar 30 clientes en la fuente, bronze guarda 230 versiones y 200 vigentes (SCD tipo 2) |
| Consulta federada en vivo a Azure SQL | Las 1.220 filas de la fuente, leídas desde Databricks sin copiarlas |
| Copia incremental de Cosmos DB con Data Factory | 2.718 eventos en 21 segundos en la primera carga; cada carga siguiente copia solo lo nuevo (`_ts` mayor que la última marca) |
| Deduplicación | Se reenvió a propósito una carga de 1.848 eventos: bronze tiene las dos copias y silver se queda con una sola |
| Expectativas de calidad | Se cargaron 40 eventos defectuosos (estado inexistente o sin hora): llegaron a bronze y ninguno pasó a silver |
| Defecto encontrado y corregido | Sin mapeo explícito, Data Factory cambió el tipo de una columna según la primera fila de la carga; con el mapeo declarado en el Bicep, el tipo queda fijo (sección 13) |
| Máscaras y filtro de filas | Sin grupos: 59 filas de 3 distritos, correo y teléfono enmascarados. Con los grupos `lectores_pii` y `analistas_lima`: 200 filas de 12 distritos, en claro |
| OpenSharing | El cliente abierto `delta-sharing`, fuera de Azure, leyó las 12 filas de indicadores por distrito |
| Pruebas | 29 pruebas en GitHub Actions: generador, SQL, bundle y transformaciones con Spark |
| Costo | USD 4,02 en Azure por toda la corrida, según Cost Management; Cosmos DB y Azure SQL, en sus niveles gratuitos, no costaron nada (sección 10) |

## Contenido

1. [Qué resuelve](#1-qué-resuelve)
2. [Arquitectura](#2-arquitectura)
3. [Estructura del repositorio](#3-estructura-del-repositorio)
4. [Datos de prueba](#4-datos-de-prueba)
5. [Ingesta](#5-ingesta)
6. [Transformación](#6-transformación)
7. [Gobierno con Unity Catalog](#7-gobierno-con-unity-catalog)
8. [OpenSharing](#8-opensharing)
9. [Seguridad](#9-seguridad)
10. [Monitoreo y costos](#10-monitoreo-y-costos)
11. [Despliegue paso a paso](#11-despliegue-paso-a-paso)
12. [Evidencia de ejecución](#12-evidencia-de-ejecución)
13. [Problemas encontrados y cómo se resolvieron](#13-problemas-encontrados-y-cómo-se-resolvieron)
14. [Decisiones de diseño](#14-decisiones-de-diseño)
15. [Pruebas y CI](#15-pruebas-y-ci)
16. [Límites conocidos](#16-límites-conocidos)
17. [Borrado](#17-borrado)
18. [Licencias](#18-licencias)

## 1. Qué resuelve

Una empresa de delivery tiene sus datos repartidos en dos sistemas:
- **Azure SQL Database:** el sistema transaccional. Guarda clientes, repartidores y pedidos, y los actualiza (un cliente se muda de distrito, un pedido cambia de estado).
- **Azure Cosmos DB:** la aplicación de seguimiento. Guarda un documento por cada evento de un pedido: creado, asignado, recogido, en camino, entregado o cancelado.

El negocio necesita:
- indicadores por distrito y por repartidor que crucen ambos sistemas;
- el historial de cambios de cada cliente, no solo su estado actual;
- proteger los datos personales: no todos los analistas deben ver correos, teléfonos ni todos los distritos;
- compartir indicadores con un socio logístico que no usa Databricks.

## 2. Arquitectura

```mermaid
%%{init: {'flowchart': {'curve': 'basis'}}}%%
flowchart LR
    A("Azure SQL Database<br/>clientes, repartidores,<br/>pedidos") -->|Lakehouse Federation| B("Catálogo federado<br/>sql_pedidos_federado")
    B -->|Lakeflow Connect<br/>cursor updated_at| C("Bronze<br/>réplica SCD 1 y 2")
    D("Azure Cosmos DB<br/>eventos de seguimiento") -->|Data Factory<br/>_ts incremental| E("ADLS Gen2<br/>zona de aterrizaje")
    E -->|Auto Loader| F("Bronze<br/>seguimiento_crudo")
    F -->|expectativas,<br/>sin duplicados| G("Silver<br/>seguimiento")
    C --> H("Silver<br/>pedidos_enriquecidos")
    G --> I("Silver<br/>tiempos_entrega")
    H --> J("Gold<br/>indicadores")
    I --> J
    J --> K("Gold<br/>clientes_contacto<br/>máscaras y filtro")
    J --> L("OpenSharing<br/>socio externo")
    classDef fuente fill:#e3f4e8,stroke:#1f8a4c,color:#000
    classDef capa fill:#dbe9f6,stroke:#1b5e9b,color:#000
    classDef salida fill:#fff4d6,stroke:#b7791f,color:#000
    class A,D,E fuente
    class B,C,F,G,H,I,J capa
    class K,L salida
```

| Componente | Servicio | Cómo se despliega |
|---|---|---|
| Base transaccional | Azure SQL Database, oferta gratuita (serverless, pausa automática) | Bicep |
| Base de seguimiento | Azure Cosmos DB for NoSQL, nivel gratuito, 400 RU/s compartidas | Bicep |
| Copia de Cosmos DB | Azure Data Factory: actividad Copy con consulta por `_ts` y salida en Parquet | Bicep |
| Lago | ADLS Gen2 con dos contenedores: `lago` (almacenamiento administrado del catálogo) y `aterrizaje` | Bicep |
| Acceso al lago | Access Connector con identidad administrada; credencial de almacenamiento y ubicaciones externas en Unity Catalog | Bicep y CLI de Databricks |
| Secretos | Azure Key Vault y un secret scope de Databricks respaldado por esa bóveda | Bicep y CLI de Databricks |
| Réplica de Azure SQL | Lakeflow Connect, conector basado en consultas, sobre el catálogo federado | Declarative Automation Bundle |
| Transformación | Lakeflow Spark Declarative Pipelines, serverless | Declarative Automation Bundle |
| Orquestación | Dos jobs: réplica más transformación, y transformación al llegar archivos | Declarative Automation Bundle |
| Gobierno y OpenSharing | Unity Catalog | SQL ejecutado con la Statement Execution API |
| Costos y alertas | Presupuesto de Azure, grupo de acciones, alertas por métrica, Log Analytics | Bicep y CLI de Azure |

## 3. Estructura del repositorio

```
infra/main.bicep                  Toda la infraestructura de Azure
databricks/
  databricks.yml                  Bundle: variables y target
  resources/ingesta.yml           Lakeflow Connect y job de réplica más transformación
  resources/transformacion.yml    Pipeline declarativo y job por llegada de archivos
  src/transformaciones/           Tablas del pipeline (seguimiento.py, gold.py)
  src/logica_delivery/            Lógica de transformación en funciones puras, probadas con Spark
  sql/                            Catálogo, conexión, gobierno, OpenSharing y borrado
generador/lima_delivery/          Datos de prueba y carga a Azure SQL y Cosmos DB
scripts/
  plataforma.py                   Ayudantes: CLI de Azure y de Databricks, SQL, bundle
  desplegar.py                    Pasos del despliegue, la corrida y el borrado
  evidencia.py                    Consultas de evidencia; escribe docs/evidencia/
tests/                            Pruebas del generador, los SQL, el bundle y las transformaciones
docs/evidencia/                   Resultados de la corrida en Azure
```

## 4. Datos de prueba

`generador/lima_delivery` crea datos **sintéticos** con semilla fija, de modo que dos corridas dan los mismos datos:
- **200 clientes** en 12 distritos de Lima, con segmento (nuevo, frecuente o premium). No hay personas reales: los nombres son «Cliente 0001», los correos usan el dominio reservado `example.com` y los teléfonos empiezan con `000-`.
- **20 repartidores** con su vehículo (moto, bicicleta o auto).
- **1.000 pedidos** con monto, distrito y fecha de creación.
- **4.566 eventos de seguimiento**: cada pedido recorre creado, asignado, recogido, en camino y entregado, o termina cancelado.

La corrida tiene tres lotes de eventos:

| Lote | Contenido | Para qué |
|---|---|---|
| 1 | Eventos de los pedidos 1 a 600 | Carga inicial |
| 2 | Eventos de los pedidos 601 a 1.000 | Carga incremental |
| 3 | 20 eventos defectuosos: 10 con un estado que no existe y 10 sin hora | Probar las expectativas de calidad |

Además, `cambiar-sql` mueve a 30 clientes de distrito y de segmento, y actualiza el estado final de los pedidos, siempre con un `updated_at` nuevo.

## 5. Ingesta

### 5.1 Azure SQL con Lakeflow Connect

- La base se registra en Unity Catalog como **catálogo federado** (`sql_pedidos_federado`), con una conexión que toma el usuario y la contraseña del secret scope respaldado por Key Vault ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/databricks/query-federation/sql-server)).
- Lakeflow Connect lee ese catálogo con un **conector basado en consultas**: en cada corrida trae solo las filas con `updated_at` mayor que la última marca, sin CDC ni gateway ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/databricks/ingestion/lakeflow-connect/query-based-overview)).
- `clientes` usa **SCD tipo 2**: cada cambio agrega una versión, y la vigente tiene `__END_AT` nulo ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/databricks/ingestion/lakeflow-connect/scd)). `repartidores` y `pedidos` usan SCD tipo 1.
- El pipeline de ingesta se define en el bundle con `ingest_from_uc_foreign_catalog: true`, la opción documentada para ingerir desde un catálogo federado ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/databricks/ingestion/lakeflow-connect/query-based-pipeline)).

### 5.2 Cosmos DB con Data Factory y Auto Loader

- Data Factory ejecuta `pl_seguimiento_incremental` con el parámetro `desde`: copia los documentos con `_ts` mayor que `desde` ([conector de Cosmos DB](https://learn.microsoft.com/en-us/azure/data-factory/connector-azure-cosmos-db)). `_ts` es la marca de la última modificación de cada documento, en segundos desde 1970 ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/cosmos-db/nosql/query/working-with-dates)).
- La actividad Copy tiene un **mapeo explícito** con el tipo de cada columna, para que el esquema del Parquet no dependa de la primera fila ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/data-factory/copy-activity-schema-and-type-mapping)).
- Cada corrida deja un Parquet en `aterrizaje/seguimiento/carga=AAAAMMDDhhmmss/`.
- La fábrica entra al lago con su identidad administrada; no hay claves de almacenamiento en la configuración.
- En Databricks, Auto Loader lee esa carpeta de forma incremental y anota el archivo de origen de cada evento.
- El job `seguimiento_por_archivo` tiene un **disparador por llegada de archivos** sobre esa carpeta ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/databricks/jobs/file-arrival-triggers)). Ver el [problema 6](#13-problemas-encontrados-y-cómo-se-resolvieron) de la sección 13.

### 5.3 Consulta federada

El mismo catálogo federado permite consultar Azure SQL en vivo desde Databricks, sin copiar datos. Sirve para verificar la fuente o para consultas puntuales; los indicadores salen de la réplica.

## 6. Transformación

El pipeline `lima_delivery_transformacion` es serverless y se ejecuta por demanda:

| Tabla | Tipo | Qué hace |
|---|---|---|
| `bronze.seguimiento_crudo` | Streaming table | Auto Loader sobre la zona de aterrizaje, con el archivo de origen y la hora de carga |
| `silver.seguimiento` | Streaming table | Tipos corregidos, 4 expectativas que descartan filas inválidas y deduplicación por `evento_id` con watermark de 1 día |
| `silver.pedidos_enriquecidos` | Materialized view | Pedidos con el segmento vigente del cliente (versión con `__END_AT` nulo) y el vehículo del repartidor |
| `silver.tiempos_entrega` | Materialized view | Minutos entre la creación y la entrega de cada pedido, y si se canceló |
| `gold.entregas_por_distrito` | Materialized view, liquid clustering por distrito | Pedidos, ventas, ticket promedio, cancelaciones y minutos de entrega |
| `gold.desempeno_repartidores` | Materialized view | Entregas y minutos promedio por repartidor y vehículo |
| `gold.historial_clientes` | Materialized view | Versiones de cada cliente según el SCD tipo 2 |

**Expectativas de silver** (`expect_all_or_drop`): `evento_id` presente, `pedido_id` presente, estado dentro de los seis conocidos y hora presente.

**Lógica separada:** las funciones de transformación viven en `src/logica_delivery/transformaciones.py`, sin dependencias de Databricks. Los archivos del pipeline solo declaran las tablas y llaman a esas funciones. Así se prueban con Spark local (sección 15). El pipeline las importa porque su `root_path` queda en `sys.path` ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/databricks/ldp/import-workspace-files)).

## 7. Gobierno con Unity Catalog

Sobre `gold.clientes_contacto` (contacto vigente de cada cliente):

| Control | Implementación |
|---|---|
| Máscara de columna | `email` y `telefono` se ven enmascarados, salvo para el grupo `lectores_pii` |
| Filtro de filas | Solo Miraflores, San Isidro y Barranco, salvo para el grupo `analistas_lima` |
| Etiquetas | Tabla: `dominio = clientes`, `contiene_pii = si`. Columnas: `pii = correo` y `pii = telefono` |
| Comentarios | En el catálogo, los schemas, las tablas y las columnas sensibles |
| Organización | Funciones de máscara y filtro en su propio schema, `gobierno` |
| Rendimiento | Liquid clustering por distrito y `OPTIMIZE` |

Las funciones usan `is_member()` sobre grupos del workspace ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/filters-and-masks/)). La prueba se hizo con el mismo usuario, antes y después de agregarlo a los grupos (sección 12).

## 8. OpenSharing

- `gold.kpi_distrito_publico` tiene solo indicadores agregados, sin datos personales.
- El share `lima_delivery_socios` la publica para el destinatario `socio_logistica`, de tipo abierto (por token).
- El script lee el share con el cliente abierto `delta-sharing` de Python, como lo haría el socio.
- El archivo con el token se guarda en una carpeta temporal y se borra al terminar; nunca llega al repositorio.
- El metastore se cambia a `INTERNAL_AND_EXTERNAL` para permitir destinatarios externos, y el borrado lo devuelve al valor que tenía.

**Por qué el catálogo vive en ADLS propio:** en `westus2`, OpenSharing no permite compartir con destinatarios abiertos las tablas guardadas en el almacenamiento por defecto de Databricks ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/databricks/storage/default-storage#limitations)). Por eso el catálogo se crea con `MANAGED LOCATION` en el contenedor `lago`.

**Por qué la tabla compartida es aparte:** OpenSharing no puede compartir tablas que tengan filtros de filas o máscaras a nivel de tabla ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/filters-and-masks/#limitations)). Además, el socio solo necesita indicadores agregados.

## 9. Seguridad

- **Sin secretos en el código ni en el repositorio:**
  - la contraseña de Azure SQL se genera en cada despliegue y va directo a Key Vault;
  - Databricks la lee con `secret()` desde el secret scope;
  - el generador la toma de Key Vault en tiempo de ejecución.
- **Identidades administradas:** Data Factory y el Access Connector entran al lago con identidad administrada y el rol Storage Blob Data Contributor.
- **Key Vault:**
  - modelo de políticas de acceso, el único que admiten los secret scopes respaldados por Key Vault ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/databricks/security/secrets/workspace-secret-scopes));
  - la aplicación de Azure Databricks tiene solo Get y List.
- **Firewall de Azure SQL:** se abre solo a la IP de quien despliega y a los 26 rangos de salida de Databricks serverless en `westus2`, publicados en el [archivo oficial de rangos](https://www.databricks.com/networking/v1/ip-ranges.json).
- **Datos sintéticos:** ningún dato corresponde a personas reales (sección 4).

## 10. Monitoreo y costos

| Control | Detalle |
|---|---|
| Presupuesto | USD 80 al mes sobre el grupo de recursos, con avisos por correo al 50 % y al 90 % del gasto real |
| Alerta de Data Factory | Si alguna corrida falla en la última hora |
| Alerta de Azure SQL | Si quedan menos de 20.000 segundos de vCore gratis en el mes (20 % de los 100.000 de la [oferta gratuita](https://learn.microsoft.com/en-us/azure/azure-sql/database/free-offer)) |
| Auditoría | Diagnóstico de Databricks (accesos, jobs, pipelines, ingesta, Unity Catalog, SQL y secretos) y de Data Factory (corridas de pipeline, actividad y disparador) hacia Log Analytics |
| Jobs | Aviso por correo si un job falla |

**Cómo se mantiene bajo el costo:**
- Azure SQL usa la oferta gratuita y se pausa al agotarla, sin cobrar excedentes.
- Cosmos DB usa el nivel gratuito: hasta 1.000 RU/s y 25 GB sin costo ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/cosmos-db/free-tier)); el proyecto usa 400 RU/s.
- Todo el cómputo de Databricks es serverless y por demanda: los pipelines son triggered y el SQL warehouse 2X-Small se apaga a los 5 minutos.
- El diagnóstico envía solo las categorías elegidas, no las 53 que ofrece Databricks.
- `desplegar.py borrar-uc borrar-azure` deja la suscripción y el metastore como estaban.

**Costo real de la corrida,** de Azure Cost Management para el grupo `rg-lima-delivery`, del 30 de noviembre al 6 de diciembre de 2026 ([captura](docs/img/15_costo.png)):

| Servicio | Costo (USD) |
|---|---|
| Azure Databricks: SQL warehouse serverless 2,83; jobs, pipelines y Lakeflow Connect serverless 1,04 | 3,87 |
| Azure Data Factory | 0,09 |
| Storage (ADLS Gen2) | 0,06 |
| Key Vault, Log Analytics, NAT Gateway y Bandwidth | menos de 0,01 |
| Cosmos DB y Azure SQL | 0,00 (niveles gratuitos) |
| **Total** | **4,02** |

- **Lo más caro fue el SQL warehouse,** más que los pipelines: ejecutó el SQL de gobierno y de OpenSharing con la Statement Execution API, y las consultas de evidencia.
- **Es un estimado:** en suscripciones de pago por uso, los datos de Cost Management pueden tardar hasta 72 horas en completarse y son estimados hasta que se emite la factura ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/cost-management-billing/costs/understand-cost-mgt-data)).

## 11. Despliegue paso a paso

**Requisitos:**
- CLI de Azure con sesión iniciada (`az login`) y permiso de Owner sobre la suscripción;
- CLI de Databricks 1.x;
- Python 3.12 o superior.

El usuario debe ser **admin del metastore** de la región, por OpenSharing y por la credencial de almacenamiento.

```bash
python -m venv .venv
.venv/Scripts/python -m pip install -r generador/requirements.txt
cd scripts
```

Cada paso es idempotente y se puede repetir:

| Paso | Comando | Qué hace |
|---|---|---|
| 1 | `python desplegar.py infraestructura` | Registra proveedores, elige una región que acepte Azure SQL, genera la contraseña y despliega el Bicep |
| 2 | `python desplegar.py databricks` | SQL warehouse, credencial de almacenamiento, ubicaciones externas, catálogo, secret scope, conexión y catálogo federado |
| 3 | `python desplegar.py cargar-sql federacion` | Carga Azure SQL y la consulta desde Databricks |
| 4 | `python desplegar.py cosmos-1 fabrica-1` | Carga el lote 1 en Cosmos DB y lo copia con Data Factory |
| 5 | `python desplegar.py bundle job-replica` | Despliega el bundle y corre la réplica más la transformación |
| 6 | `python desplegar.py monitoreo` | Diagnóstico y alertas por métrica |
| 7 | `python desplegar.py grupos gobierno ver-gobierno` | Grupos, máscaras, filtro de filas y etiquetas; muestra lo que ve un usuario sin grupos |
| 8 | `python desplegar.py compartir leer-share` | Share, destinatario y lectura como socio externo |
| 9 | `python desplegar.py incremental reenvio fallas` | Cambios en Azure SQL, lote 2, reenvío duplicado y lote defectuoso |
| 10 | `python evidencia.py corrida_AAAA-MM-DD` | Escribe la evidencia en `docs/evidencia/` |
| 11 | `python desplegar.py borrar-uc borrar-azure` | Borra todo (sección 17) |

## 12. Evidencia de ejecución

La evidencia completa está en [docs/evidencia/corrida_2026-12-05.md](docs/evidencia/corrida_2026-12-05.md). La generó `scripts/evidencia.py` con consultas sobre el SQL warehouse, y oculta las columnas de identidad (por ejemplo, quién agregó una tabla al share).

**Tiempos medidos** (de las APIs de Databricks y de Data Factory):

| Proceso | Duración |
|---|---|
| Job de réplica más transformación (Lakeflow Connect y el pipeline completo) | 3,5 minutos en la carga inicial y 3,4 en la incremental |
| Job de seguimiento (Auto Loader, silver y gold) | Entre 1,5 y 1,9 minutos por corrida |
| Copia de Data Factory de 2.718 documentos | 33 segundos de corrida, de los que 21 son de copia |
| Copias incrementales de Data Factory | Entre 26 y 62 segundos, con 20 a 1.848 documentos |

**Qué llegó a cada capa en cada carga de Data Factory:**

| Carga | Contenido | En bronze | Con datos rescatados | En silver |
|---|---|---|---|---|
| 1 | Lote 1 | 2.718 | 0 | 2.718 |
| 2 | Lote 2 | 1.848 | 0 | 1.848 |
| 3 | Reenvío del lote 2 | 1.848 | 0 | 0 (duplicados) |
| 4 | 20 eventos defectuosos, sin mapeo explícito | 20 | 20 | 0 |
| 5 | 20 eventos defectuosos nuevos, con mapeo explícito | 20 | 0 | 0 |

**Expectativas de silver** (registro de eventos del pipeline):

| Regla | Pasaron | Fallaron |
|---|---|---|
| `estado_conocido` | 4.586 | 20 |
| `hora_presente` | 4.576 | 30 |
| `evento_presente` | 4.606 | 0 |
| `pedido_presente` | 4.606 | 0 |

Las 30 fallas de hora son los 20 eventos sin hora de ambos lotes, más los 10 de la carga 4 que perdieron su hora por el defecto de tipos del problema 7. Silver termina con 4.566 eventos, todos únicos, de los 1.000 pedidos.

**Gobierno, el mismo usuario en tres momentos:**

| Momento | Filas visibles | Distritos | Correo | Teléfono |
|---|---|---|---|---|
| Sin grupos | 59 | 3 | `cl***@***` | `***-***-***` |
| En `lectores_pii` y `analistas_lima` | 200 | 12 | `cliente0001@example.com` | `000-000-001` |
| Retirado de ambos grupos | 59 | 3 | `cl***@***` | `***-***-***` |

**OpenSharing:** el cliente `delta-sharing` vio la tabla `lima_delivery_socios.gold.kpi_distrito_publico` y leyó sus 12 filas.

### Capturas

Tomadas el 5 de diciembre de 2026, antes del borrado; la 15, el 6 de diciembre. Están tapados la URL, la cuenta, los correos, el ID de suscripción y el nombre de la cuenta de almacenamiento.

| Captura | Qué muestra |
|---|---|
| [01_pipeline_transformacion](docs/img/01_pipeline_transformacion.png) | Grafo del pipeline: Auto Loader, silver y las vistas materializadas de gold |
| [02_calidad](docs/img/02_calidad.png) | Expectativas de `silver.seguimiento` en la corrida del último lote de fallas: 10 descartes por estado y 10 por hora |
| [03_ingesta_lakeflow](docs/img/03_ingesta_lakeflow.png) | Pipeline de Lakeflow Connect con `clientes`, `pedidos` y `repartidores` |
| [04_job_replica](docs/img/04_job_replica.png) | Job de réplica más transformación: 2 corridas de unos 3,5 minutos |
| [05_catalogo](docs/img/05_catalogo.png) | Catálogo `lima_delivery` con sus schemas y el catálogo federado `sql_pedidos_federado` |
| [06_linaje](docs/img/06_linaje.png) | Linaje de `gold.entregas_por_distrito` hasta `kpi_distrito_publico` |
| [07_mascaras](docs/img/07_mascaras.png) | `gold.clientes_contacto` vista por un usuario sin grupos: datos enmascarados y filas filtradas |
| [08_scd2](docs/img/08_scd2.png) | Las dos versiones de un cliente en bronze, con `__START_AT` y `__END_AT` |
| [09a_share](docs/img/09a_share.png) | Share `lima_delivery_socios` con la tabla de indicadores |
| [09b_destinatario](docs/img/09b_destinatario.png) | Destinatario `socio_logistica` con autenticación por token |
| [10_disparador](docs/img/10_disparador.png) | Job gestionado por el bundle, disparador por llegada de archivos en pausa y corridas manuales (problema 6) |
| [11_adf_monitor](docs/img/11_adf_monitor.png) | Las 5 copias de Data Factory, todas correctas |
| [12_grupo_recursos](docs/img/12_grupo_recursos.png) | Los 12 recursos del grupo, con Azure SQL en West US 3 |
| [13_presupuesto](docs/img/13_presupuesto.png) | Presupuesto de USD 80 sobre el grupo de recursos |
| [14_alertas](docs/img/14_alertas.png) | Las dos reglas de alerta por métrica, habilitadas |
| [15_costo](docs/img/15_costo.png) | El costo del grupo de recursos en Azure Cost Management, por servicio: USD 4,02 |

## 13. Problemas encontrados y cómo se resolvieron

| # | Problema | Causa | Solución |
|---|---|---|---|
| 1 | El despliegue falló al crear el servidor de Azure SQL en `westus2` | La suscripción tiene restringida la creación de servidores en esa región («Provisioning is restricted in this region») | `desplegar.py` consulta la API de capacidades de Azure SQL (`Microsoft.Sql/locations/{region}/capabilities`) y elige la primera región con estado `Available`: `westus3`, vecina de `westus2`. Databricks sigue en `westus2`, junto a su metastore |
| 2 | Al reintentar, Azure rechazó el mismo nombre de servidor en `westus3` | El intento fallido dejó un registro con ese nombre en `westus2` | El nombre del servidor incluye un sufijo que depende también de la región; el registro fallido se borra con el grupo de recursos |
| 3 | `mssql-python` rechazó la cadena de conexión | No admite la palabra clave `Connection Timeout` | Se quitó; la espera ante una base en pausa la cubren 8 reintentos de 20 segundos |
| 4 | `az rest` falló en Windows con una URL que tenía `&` | En Windows, `az` es un archivo `.cmd` y `cmd.exe` interpreta el `&` | La consulta de capacidades no necesita ese parámetro; se quitó |
| 5 | `databricks recipient-activation retrieve-token` falló con la URL de activación completa | El comando acepta la URL o el token; en esta corrida solo funcionó con el token | El script extrae el token de la URL con `urllib.parse` y nunca lo imprime |
| 6 | El disparador por llegada de archivos no inició ninguna corrida en tres pruebas | En la primera, Data Factory dejó los archivos 20 segundos después de activarlo; según la documentación, el disparador revisa cada minuto y solo cuenta los archivos que llegan después. En las otras dos, con el disparador activo más de 30 minutos, la API del job no mostró estado del disparador y la auditoría no registró evaluaciones. La causa no quedó confirmada | El flujo espera la primera lectura y, si en 5 minutos no hay corrida, ejecuta el mismo job a mano y lo anota en el registro. El disparador queda en el bundle, pausado. Mejora pendiente: activar *file events* en la ubicación externa, como recomienda Databricks |
| 7 | Diez eventos que tenían hora llegaron a bronze sin ella | Sin mapeo explícito, Data Factory toma el esquema de la primera fila. En esa carga, la primera fila tenía la hora nula y la columna salió como texto con formato regional («12/5/2026 9:17:25 PM») en lugar de fecha y hora. Auto Loader vio el cambio de tipo y apartó los valores en `_rescued_data` | Mapeo explícito con el tipo de cada columna en la actividad Copy, declarado en el Bicep. La carga siguiente, con el mismo tipo de datos, llegó con todas las horas y sin datos rescatados |
| 8 | `is_member()` siguió en falso unos minutos después de agregar al usuario a un grupo | La membresía tarda en propagarse a la sesión del warehouse | Se repitió la consulta minutos después; la evidencia muestra los tres estados |
| 9 | Una consulta federada falló por conexión en una corrida posterior | La base gratuita se pausa sola tras 15 minutos sin uso | `evidencia.py` reintenta cada consulta hasta tres veces, con un minuto de espera |
| 10 | Tras borrar el grupo de recursos, el presupuesto seguía listado en la suscripción | El presupuesto se crea con alcance en el grupo y Azure no lo elimina junto con el grupo | `borrar-azure` lo borra por la API de ARM y la verificación final confirma 0 presupuestos |

## 14. Decisiones de diseño

| Decisión | Motivo |
|---|---|
| Conector basado en consultas y no CDC | Azure SQL gratuito no necesita CDC ni gateway; con `updated_at` como cursor basta para una réplica incremental con SCD tipo 2 |
| Ingesta desde el catálogo federado | Un solo objeto de Unity Catalog sirve para consultar en vivo y para replicar. Además, `CREATE CONNECTION` está documentado para federación, y las conexiones de ingesta administrada se crean por API ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/sql-ref-syntax-ddl-create-connection)) |
| Data Factory para Cosmos DB | Copia incremental por `_ts` sin código, con identidad administrada; deja archivos que Auto Loader procesa una sola vez |
| Mapeo explícito en la actividad Copy | El esquema del Parquet no depende de la primera fila (problema 7) |
| Zona de aterrizaje en Parquet | Conserva los tipos y es el formato nativo de la actividad Copy |
| Deduplicación en silver por `evento_id` | La copia es al menos una vez: un reintento de Data Factory puede repetir eventos |
| Catálogo en ADLS propio | Requisito de OpenSharing con destinatarios abiertos en `westus2`, y control del almacenamiento (sección 8) |
| Tabla compartida aparte, sin datos personales | OpenSharing no comparte tablas con máscaras o filtros a nivel de tabla |
| Política de Key Vault de Azure Databricks declarada en el Bicep | `accessPolicies` es una lista completa: si solo la agregara el secret scope, el siguiente despliegue la borraría |
| Siete categorías de diagnóstico de Databricks, no las 53 | Auditoría de lo que el proyecto usa, sin volumen innecesario en Log Analytics |
| Lógica en funciones puras | Se prueba con Spark local sin el runtime de Databricks |
| SQL de gobierno fuera del bundle | Máscaras, filtros, shares y destinatarios son objetos de Unity Catalog; se aplican con la Statement Execution API y se borran con `99_borrar.sql` |
| Un script con pasos idempotentes | Cada paso se puede repetir tras un error, sin rehacer lo anterior |
| Azure SQL en otra región si hace falta | La región de Databricks la fija su metastore; la de Azure SQL, la capacidad de la suscripción |

## 15. Pruebas y CI

```bash
python -m venv .venv
.venv/Scripts/python -m pip install -r requirements-dev.txt -r requirements-pipeline.txt
.venv/Scripts/python -m pytest
```

| Archivo | Pruebas | Qué comprueba |
|---|---|---|
| `test_datos.py` | 8 | Volúmenes, determinismo con semilla, datos sin personas reales, integridad entre tablas, eventos únicos y ordenados, estados finales, cambios de clientes que mueven el cursor y el lote de fallas |
| `test_sql.py` | 10 | Que las plantillas no dejen marcadores, que el catálogo use almacenamiento propio, que las credenciales salgan de secretos, que el borrado cubra todo lo creado, las máscaras y que el share no exponga datos personales |
| `test_bundle.py` | 4 | Ingesta desde el catálogo federado con cursor y llaves, SCD tipo 2 solo en clientes, disparador que nace pausado y pipeline serverless |
| `test_transformaciones.py` | 7 | Con Spark 4.3.0: tipos de silver, reglas de calidad, versión vigente del cliente, minutos de entrega, indicadores por distrito y por repartidor, e historial |

GitHub Actions corre en cada cambio: Ruff (lint y formato), compilación del Bicep y las 29 pruebas.

## 16. Límites conocidos

- **Datos sintéticos:** los distritos son reales; los clientes, pedidos y eventos no.
- **Cursor por `updated_at`:** el conector basado en consultas no ve las filas borradas en la fuente sin una condición de borrado lógico, ni los estados intermedios entre dos corridas.
- **Watermark de 1 día en silver:** un evento repetido que llegue más de un día después del original ya no se descarta.
- **Un solo target:** el bundle tiene el target `dev`; producción sería otro target con su propio catálogo.
- **Grupos del workspace:** la demostración usa grupos locales del workspace; en una organización serían grupos de cuenta sincronizados desde Entra ID.
- **Máscaras por tabla:** para muchas tablas, Databricks recomienda políticas ABAC basadas en etiquetas en lugar de máscaras y filtros tabla por tabla.
- **Disparador por llegada de archivos:** definido y desplegado, pero en esta corrida no inició corridas (problema 6).

## 17. Borrado

```bash
python desplegar.py borrar-uc borrar-azure
```

- `borrar-uc`:
  - borra el destinatario, el share, los dos catálogos, la conexión, las ubicaciones externas y la credencial;
  - devuelve el alcance de OpenSharing del metastore al valor que tenía.
- `borrar-azure`:
  - borra el grupo de recursos y espera a que termine;
  - purga el Key Vault para liberar su nombre;
  - borra el presupuesto, que no se elimina con el grupo de recursos (problema 10).

Verificado el 5 de diciembre de 2026: la suscripción quedó sin grupos de recursos, sin bóvedas en borrado suave y sin presupuestos.

## 18. Licencias

Código bajo licencia MIT (archivo [LICENSE](LICENSE)).
