import time

ESQUEMA_SQL = (
    "DROP TABLE IF EXISTS dbo.pedidos",
    "DROP TABLE IF EXISTS dbo.clientes",
    "DROP TABLE IF EXISTS dbo.repartidores",
    """CREATE TABLE dbo.clientes (
        cliente_id INT NOT NULL PRIMARY KEY,
        nombre NVARCHAR(60) NOT NULL,
        email NVARCHAR(120) NOT NULL,
        telefono NVARCHAR(20) NOT NULL,
        distrito NVARCHAR(40) NOT NULL,
        segmento NVARCHAR(20) NOT NULL,
        updated_at DATETIME2(3) NOT NULL
    )""",
    """CREATE TABLE dbo.repartidores (
        repartidor_id INT NOT NULL PRIMARY KEY,
        codigo NVARCHAR(10) NOT NULL,
        vehiculo NVARCHAR(20) NOT NULL,
        distrito_base NVARCHAR(40) NOT NULL,
        updated_at DATETIME2(3) NOT NULL
    )""",
    """CREATE TABLE dbo.pedidos (
        pedido_id INT NOT NULL PRIMARY KEY,
        cliente_id INT NOT NULL REFERENCES dbo.clientes (cliente_id),
        repartidor_id INT NOT NULL REFERENCES dbo.repartidores (repartidor_id),
        distrito NVARCHAR(40) NOT NULL,
        monto DECIMAL(10, 2) NOT NULL,
        estado NVARCHAR(20) NOT NULL,
        creado_en DATETIME2(3) NOT NULL,
        updated_at DATETIME2(3) NOT NULL
    )""",
)

COLUMNAS = {
    "clientes": ("cliente_id", "nombre", "email", "telefono", "distrito", "segmento", "updated_at"),
    "repartidores": ("repartidor_id", "codigo", "vehiculo", "distrito_base", "updated_at"),
    "pedidos": ("pedido_id", "cliente_id", "repartidor_id", "distrito", "monto", "estado", "creado_en", "updated_at"),
}


def conectar_sql(servidor, base, usuario, clave, intentos=8):
    import mssql_python

    cadena = f"Server=tcp:{servidor},1433;Database={base};Uid={usuario};Pwd={clave};Encrypt=yes;TrustServerCertificate=no;"
    for intento in range(1, intentos + 1):
        try:
            return mssql_python.connect(cadena)
        except Exception:
            if intento == intentos:
                raise
            time.sleep(20)


def crear_esquema(conexion):
    cursor = conexion.cursor()
    for sentencia in ESQUEMA_SQL:
        cursor.execute(sentencia)
    conexion.commit()


def insertar(conexion, tabla, filas):
    columnas = COLUMNAS[tabla]
    marcadores = ", ".join("?" for _ in columnas)
    sentencia = f"INSERT INTO dbo.{tabla} ({', '.join(columnas)}) VALUES ({marcadores})"
    cursor = conexion.cursor()
    cursor.executemany(sentencia, [tuple(fila[c] for c in columnas) for fila in filas])
    conexion.commit()


def actualizar_clientes(conexion, cambios):
    cursor = conexion.cursor()
    cursor.executemany(
        "UPDATE dbo.clientes SET distrito = ?, segmento = ?, updated_at = ? WHERE cliente_id = ?",
        [(c["distrito"], c["segmento"], c["updated_at"], c["cliente_id"]) for c in cambios],
    )
    conexion.commit()


def actualizar_estados(conexion, estados, momento):
    cursor = conexion.cursor()
    cursor.executemany(
        "UPDATE dbo.pedidos SET estado = ?, updated_at = ? WHERE pedido_id = ?",
        [(estado, momento, int(pedido_id)) for pedido_id, estado in estados.items()],
    )
    conexion.commit()


def contar(conexion, tabla):
    cursor = conexion.cursor()
    cursor.execute(f"SELECT COUNT(*) FROM dbo.{tabla}")
    return cursor.fetchone()[0]


def contenedor_cosmos(punto, clave):
    from azure.cosmos import CosmosClient

    cliente = CosmosClient(punto, credential=clave)
    return cliente.get_database_client("delivery").get_container_client("seguimiento")


def cargar_eventos(contenedor, eventos, hilos=8):
    from concurrent.futures import ThreadPoolExecutor

    with ThreadPoolExecutor(max_workers=hilos) as grupo:
        list(grupo.map(contenedor.upsert_item, eventos))
    return len(eventos)
