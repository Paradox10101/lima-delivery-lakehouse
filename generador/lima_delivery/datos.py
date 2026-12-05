import random
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

DISTRITOS = (
    "Miraflores",
    "San Isidro",
    "Barranco",
    "Surco",
    "San Borja",
    "La Molina",
    "Jesús María",
    "Lince",
    "Magdalena",
    "Pueblo Libre",
    "San Miguel",
    "Chorrillos",
)
SEGMENTOS = ("nuevo", "frecuente", "premium")
VEHICULOS = ("moto", "bicicleta", "auto")
ESTADOS_FINALES = ("entregado", "entregado", "entregado", "entregado", "cancelado")
SECUENCIA_ENTREGA = ("creado", "asignado", "recogido", "en_camino", "entregado")


@dataclass(frozen=True)
class Volumen:
    clientes: int = 200
    repartidores: int = 20
    pedidos: int = 1000


def clientes(azar, volumen, ahora):
    filas = []
    for n in range(1, volumen.clientes + 1):
        filas.append(
            {
                "cliente_id": n,
                "nombre": f"Cliente {n:04d}",
                "email": f"cliente{n:04d}@example.com",
                "telefono": f"000-000-{n:03d}",
                "distrito": azar.choice(DISTRITOS),
                "segmento": azar.choice(SEGMENTOS),
                "updated_at": ahora - timedelta(hours=3),
            }
        )
    return filas


def repartidores(azar, volumen, ahora):
    return [
        {
            "repartidor_id": n,
            "codigo": f"REP-{n:02d}",
            "vehiculo": azar.choice(VEHICULOS),
            "distrito_base": azar.choice(DISTRITOS),
            "updated_at": ahora - timedelta(hours=3),
        }
        for n in range(1, volumen.repartidores + 1)
    ]


def pedidos(azar, volumen, ahora, lista_clientes):
    filas = []
    for n in range(1, volumen.pedidos + 1):
        cliente = azar.choice(lista_clientes)
        creado = ahora - timedelta(minutes=azar.randint(30, 180))
        filas.append(
            {
                "pedido_id": n,
                "cliente_id": cliente["cliente_id"],
                "repartidor_id": azar.randint(1, volumen.repartidores),
                "distrito": cliente["distrito"],
                "monto": round(azar.uniform(15, 180), 2),
                "estado": "creado",
                "creado_en": creado,
                "updated_at": creado,
            }
        )
    return filas


def eventos_seguimiento(azar, lista_pedidos):
    eventos = []
    for pedido in lista_pedidos:
        final = azar.choice(ESTADOS_FINALES)
        pasos = SECUENCIA_ENTREGA if final == "entregado" else ("creado", "asignado", "cancelado")
        momento = pedido["creado_en"]
        for estado in pasos:
            eventos.append(
                {
                    "id": str(uuid.UUID(int=azar.getrandbits(128), version=4)),
                    "evento_id": None,
                    "pedido_id": str(pedido["pedido_id"]),
                    "repartidor_id": pedido["repartidor_id"],
                    "distrito": pedido["distrito"],
                    "estado": estado,
                    "ts_evento": momento.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
                }
            )
            momento = momento + timedelta(minutes=azar.randint(3, 15))
    for evento in eventos:
        evento["evento_id"] = evento["id"]
    return eventos


def cambios_clientes(azar, lista_clientes, cantidad, ahora):
    elegidos = azar.sample(lista_clientes, cantidad)
    cambios = []
    for cliente in elegidos:
        nuevo_distrito = azar.choice([d for d in DISTRITOS if d != cliente["distrito"]])
        nuevo_segmento = azar.choice([s for s in SEGMENTOS if s != cliente["segmento"]])
        cambios.append(
            {
                "cliente_id": cliente["cliente_id"],
                "distrito": nuevo_distrito,
                "segmento": nuevo_segmento,
                "updated_at": ahora,
            }
        )
    return cambios


def estados_finales(eventos):
    ultimo = {}
    for evento in eventos:
        ultimo[evento["pedido_id"]] = evento["estado"]
    return ultimo


def eventos_con_fallas(azar, lista_pedidos, cantidad=20):
    fallas = []
    for n in range(cantidad):
        pedido = azar.choice(lista_pedidos)
        identificador = str(uuid.UUID(int=azar.getrandbits(128), version=4))
        estado_desconocido = n % 2 == 0
        fallas.append(
            {
                "id": identificador,
                "evento_id": identificador,
                "pedido_id": str(pedido["pedido_id"]),
                "repartidor_id": pedido["repartidor_id"],
                "distrito": pedido["distrito"],
                "estado": "extraviado" if estado_desconocido else "en_camino",
                "ts_evento": pedido["creado_en"].strftime("%Y-%m-%dT%H:%M:%S.000Z") if estado_desconocido else None,
            }
        )
    return fallas


def generar(semilla=11, volumen=Volumen(), ahora=None):
    azar = random.Random(semilla)
    ahora = (ahora or datetime.now(UTC).replace(tzinfo=None)).replace(microsecond=0)
    lista_clientes = clientes(azar, volumen, ahora)
    lista_repartidores = repartidores(azar, volumen, ahora)
    lista_pedidos = pedidos(azar, volumen, ahora, lista_clientes)
    eventos = eventos_seguimiento(azar, lista_pedidos)
    return {
        "azar": azar,
        "ahora": ahora,
        "clientes": lista_clientes,
        "repartidores": lista_repartidores,
        "pedidos": lista_pedidos,
        "eventos": eventos,
        "fallas": eventos_con_fallas(azar, lista_pedidos),
    }
