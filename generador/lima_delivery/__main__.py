import argparse
import json
import os
import sys
from datetime import timedelta

from lima_delivery import datos, fuentes

PEDIDOS_PRIMER_LOTE = 600
CLIENTES_QUE_CAMBIAN = 30


def entorno(nombre):
    valor = os.getenv(nombre)
    if not valor:
        raise SystemExit(f"Falta la variable de entorno {nombre}")
    return valor


def conexion_sql():
    return fuentes.conectar_sql(entorno("SQL_SERVIDOR"), entorno("SQL_BASE"), entorno("SQL_USUARIO"), entorno("SQL_CLAVE"))


def eventos_del_lote(generado, lote):
    if lote == 3:
        return generado["fallas"]
    if lote == 1:
        return [e for e in generado["eventos"] if int(e["pedido_id"]) <= PEDIDOS_PRIMER_LOTE]
    return [e for e in generado["eventos"] if int(e["pedido_id"]) > PEDIDOS_PRIMER_LOTE]


def main(entrada=None):
    parser = argparse.ArgumentParser(prog="lima_delivery", description="Datos de prueba del delivery en Lima")
    parser.add_argument("accion", choices=("cargar-sql", "cambiar-sql", "cargar-cosmos", "resumen"))
    parser.add_argument("--lote", type=int, choices=(1, 2, 3), default=1)
    parser.add_argument("--semilla", type=int, default=11)
    args = parser.parse_args(entrada)
    generado = datos.generar(semilla=args.semilla)

    if args.accion == "resumen":
        resumen = {k: len(generado[k]) for k in ("clientes", "repartidores", "pedidos", "eventos")}
        sys.stdout.write(json.dumps(resumen) + "\n")
        return

    if args.accion == "cargar-sql":
        conexion = conexion_sql()
        fuentes.crear_esquema(conexion)
        for tabla in ("clientes", "repartidores", "pedidos"):
            fuentes.insertar(conexion, tabla, generado[tabla])
        conteos = {t: fuentes.contar(conexion, t) for t in ("clientes", "repartidores", "pedidos")}
        sys.stdout.write(json.dumps({"cargado": conteos}) + "\n")
        return

    if args.accion == "cambiar-sql":
        conexion = conexion_sql()
        momento = generado["ahora"] + timedelta(minutes=5)
        cambios = datos.cambios_clientes(generado["azar"], generado["clientes"], CLIENTES_QUE_CAMBIAN, momento)
        fuentes.actualizar_clientes(conexion, cambios)
        estados = datos.estados_finales(generado["eventos"])
        fuentes.actualizar_estados(conexion, estados, momento)
        sys.stdout.write(json.dumps({"clientes_cambiados": len(cambios), "pedidos_actualizados": len(estados)}) + "\n")
        return

    contenedor = fuentes.contenedor_cosmos(entorno("COSMOS_PUNTO"), entorno("COSMOS_CLAVE"))
    cargados = fuentes.cargar_eventos(contenedor, eventos_del_lote(generado, args.lote))
    sys.stdout.write(json.dumps({"lote": args.lote, "eventos_cargados": cargados}) + "\n")


if __name__ == "__main__":
    main()
