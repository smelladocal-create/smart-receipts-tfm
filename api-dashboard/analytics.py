"""Cálculos de finanzas personales sobre filas (una por línea de producto)."""


def resumen(filas, cliente=None):
    # La entrega del data lake es 'al menos una vez': se eliminan repetidos
    unicas = {(f["receipt_id"], f["line"]): f for f in filas}.values()
    if cliente:
        unicas = [f for f in unicas if f["card_token"] == cliente]
    categorias, productos, recibos = {}, {}, set()
    total = 0.0
    for f in unicas:
        recibos.add(f["receipt_id"])
        total += f["line_total"]
        categorias[f["category"]] = categorias.get(f["category"], 0) + f["line_total"]
        p = productos.setdefault(f["product"], {"unidades": 0, "gasto": 0.0})
        p["unidades"] += f["quantity"]
        p["gasto"] += f["line_total"]
    return {
        "gasto_total": round(total, 2),
        "recibos": len(recibos),
        "ticket_medio": round(total / len(recibos), 2) if recibos else 0,
        "categorias": [{"nombre": n, "gasto": round(v, 2)}
                       for n, v in sorted(categorias.items(), key=lambda x: -x[1])],
        "productos": [{"nombre": n, "unidades": v["unidades"], "gasto": round(v["gasto"], 2)}
                      for n, v in sorted(productos.items(), key=lambda x: -x[1]["gasto"])],
    }


def clientes(filas, limite=20):
    """Los clientes con más recibos."""
    por_cliente = {}
    for f in filas:
        por_cliente.setdefault(f["card_token"], set()).add(f["receipt_id"])
    orden = sorted(por_cliente.items(), key=lambda x: (-len(x[1]), x[0]))
    return [{"card_token": c, "recibos": len(r)} for c, r in orden[:limite]]


def percentil(ordenados, p):
    if not ordenados:
        return None
    return ordenados[max(0, -(-len(ordenados) * p // 100) - 1)]
