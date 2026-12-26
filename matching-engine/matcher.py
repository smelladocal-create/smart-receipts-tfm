"""Lógica de conciliación, sin dependencias de Kafka ni MongoDB."""

TOPICS = ("pos-receipts", "bank-transactions")


def clave(topic, ev):
    """Mismo comercio y mismo importe (en céntimos, para evitar errores de decimales)."""
    importe = ev["total_amount"] if topic == TOPICS[0] else ev["amount"]
    return ev["merchant_id"], round(importe * 100)


class Matcher:
    def __init__(self, ventana, particiones=6):
        self.ventana = ventana
        self.particiones = particiones  # 2 tópicos x 3 particiones
        self.espera = {t: {} for t in TOPICS}  # clave -> [(evento, particion, offset)]
        self.max_ts = {}     # (topic, particion) -> hora de evento más reciente
        self.siguiente = {}  # (topic, particion) -> siguiente offset por leer

    def procesar(self, topic, particion, offset, ev):
        """Devuelve (tique, cobro) si hay pareja; si no, guarda el evento y devuelve None."""
        tp = (topic, particion)
        self.siguiente[tp] = offset + 1
        self.max_ts[tp] = max(self.max_ts.get(tp, 0), ev["timestamp"])
        otro = TOPICS[1] if topic == TOPICS[0] else TOPICS[0]
        k = clave(topic, ev)
        candidatos = self.espera[otro].get(k, [])
        validos = [c for c in candidatos
                   if abs(c[0]["timestamp"] - ev["timestamp"]) <= self.ventana]
        if not validos:
            self.espera[topic].setdefault(k, []).append((ev, particion, offset))
            return None
        # Desempate: la pareja más cercana en el tiempo
        mejor = min(validos, key=lambda c: abs(c[0]["timestamp"] - ev["timestamp"]))
        candidatos.remove(mejor)
        if not candidatos:
            del self.espera[otro][k]
        return (ev, mejor[0]) if topic == TOPICS[0] else (mejor[0], ev)

    def expirar(self):
        """Saca los eventos que ya no pueden emparejarse (según la hora de evento)."""
        if len(self.max_ts) < self.particiones:
            return []
        limite = min(self.max_ts.values()) - self.ventana
        fuera = []
        for topic, por_clave in self.espera.items():
            for k in list(por_clave):
                quedan = []
                for item in por_clave[k]:
                    if item[0]["timestamp"] < limite:
                        fuera.append((topic, item[0]))
                    else:
                        quedan.append(item)
                if quedan:
                    por_clave[k] = quedan
                else:
                    del por_clave[k]
        return fuera

    def offsets_seguros(self):
        """Offset a confirmar: nunca más allá de un evento que sigue en memoria."""
        seguros = dict(self.siguiente)
        for topic, por_clave in self.espera.items():
            for items in por_clave.values():
                for _, particion, offset in items:
                    tp = (topic, particion)
                    seguros[tp] = min(seguros[tp], offset)
        return seguros

    def pendientes(self):
        return sum(len(i) for d in self.espera.values() for i in d.values())
