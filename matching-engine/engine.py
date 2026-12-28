"""Motor de conciliación: Kafka -> emparejamiento por ventana -> MongoDB."""
import json
import os
import signal
import time
from datetime import datetime, timezone
from functools import lru_cache

from confluent_kafka import Consumer, TopicPartition
from pymongo import ASCENDING, MongoClient, ReplaceOne, UpdateOne

import normalizer

from matcher import TOPICS, Matcher
from normalizer import normalizar_items

BOOTSTRAP = os.getenv("BOOTSTRAP_SERVERS", "kafka:9092")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
VENTANA = float(os.getenv("WINDOW_SECONDS", "120"))
RETENCION_DIAS = int(os.getenv("ORPHAN_RETENTION_DAYS", "30"))
# OPTIMIZADO=0 reproduce la versión inicial (una escritura por recibo, sin caché)
OPTIMIZADO = os.getenv("OPTIMIZADO", "1") == "1"
LOTE_MAX = 500 if OPTIMIZADO else 1
if OPTIMIZADO:  # las descripciones se repiten: se normaliza cada una una sola vez
    normalizer.normalizar = lru_cache(maxsize=10000)(normalizer.normalizar)
lote = []  # recibos conciliados pendientes de escribir: (doc, hora del segundo evento)
tiempos = {"mongo": 0.0, "normalizar": 0.0, "lotes": 0, "escritos": 0}

db = MongoClient(MONGO_URI).smart_receipts
INICIO = time.time()
activo = True


def parar(*_):
    global activo
    activo = False


def crear_indices():
    db.smart_receipts.create_index("tx_id", unique=True)
    db.smart_receipts.create_index([("card_token", ASCENDING), ("pos_ts", ASCENDING)])
    # MongoDB borra solo los huérfanos pasado el plazo de retención
    db.orphans.create_index("expired_at", expireAfterSeconds=RETENCION_DIAS * 86400)


def ya_conciliado(topic, ev):
    campo = "_id" if topic == TOPICS[0] else "tx_id"
    valor = ev["receipt_id"] if topic == TOPICS[0] else ev["tx_id"]
    return db.smart_receipts.find_one({campo: valor}, {"_id": 1}) is not None


def preparar_recibo(tique, cobro):
    segundo = max(tique["timestamp"], cobro["timestamp"])
    t = time.perf_counter()
    items = normalizar_items(tique["items"])
    tiempos["normalizar"] += time.perf_counter() - t
    doc = {
        "_id": tique["receipt_id"],
        "receipt_id": tique["receipt_id"],
        "tx_id": cobro["tx_id"],
        "merchant_id": tique["merchant_id"],
        "terminal_id": tique["terminal_id"],
        "bank_id": cobro["bank_id"],
        "card_token": cobro["card_token"],
        "card_masked": cobro["card_masked"],
        "auth_code": cobro["auth_code"],
        "total_amount": tique["total_amount"],
        "currency": tique["currency"],
        "items": items,
        "pos_ts": tique["timestamp"],
        "bank_ts": cobro["timestamp"],
        "delta_s": round(abs(cobro["timestamp"] - tique["timestamp"]), 3),
        "match_source": "stream",
        "replayed": segundo < INICIO,  # excluir de las métricas de latencia
    }
    lote.append((doc, segundo, time.time()))


def volcar_lote():
    """Escribe de una vez todos los recibos pendientes."""
    if not lote:
        return
    t = time.perf_counter()
    db.smart_receipts.bulk_write(
        [ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d, _, _ in lote], ordered=False)
    ahora = time.time()  # la latencia se mide con el recibo ya escrito
    db.smart_receipts.bulk_write(
        [UpdateOne({"_id": d["_id"]}, {"$set": {"latency_ms": round((ahora - s) * 1000, 1)}})
         for d, s, _ in lote], ordered=False)
    db.orphans.delete_many({"_id": {"$in": [x for d, _, _ in lote for x in (d["_id"], d["tx_id"])]}})
    tiempos["mongo"] += time.perf_counter() - t
    tiempos["lotes"] += 1
    tiempos["escritos"] += len(lote)
    lote.clear()


def guardar_huerfano(topic, ev):
    _id = ev["receipt_id"] if topic == TOPICS[0] else ev["tx_id"]
    db.orphans.replace_one(
        {"_id": _id},
        {"_id": _id, "topic": topic, "event": ev,
         "expired_at": datetime.now(timezone.utc)},
        upsert=True,
    )


def main():
    signal.signal(signal.SIGTERM, parar)
    crear_indices()
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "matching-engine",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe(list(TOPICS))
    matcher = Matcher(VENTANA)
    confirmados = {}
    recibos = huerfanos = 0
    t_commit = t_log = time.time()
    print(f"Motor en marcha, ventana ±{VENTANA:.0f}s, lote máximo {LOTE_MAX}", flush=True)

    while activo:
        msg = consumer.poll(0 if lote else 0.2)
        if msg is not None and not msg.error():
            ev = json.loads(msg.value())
            topic = msg.topic()
            # Tras un reinicio se releen eventos: saltar los ya conciliados
            if ev["timestamp"] < INICIO and ya_conciliado(topic, ev):
                matcher.siguiente[(topic, msg.partition())] = msg.offset() + 1
            else:
                par = matcher.procesar(topic, msg.partition(), msg.offset(), ev)
                if par:
                    preparar_recibo(*par)
                    recibos += 1
        # Lote lleno, cola vacía o 50 ms de espera: se escribe
        if lote and (msg is None or len(lote) >= LOTE_MAX
                     or time.time() - lote[0][2] > 0.05):
            volcar_lote()

        ahora = time.time()
        if ahora - t_commit >= 1:
            volcar_lote()  # nunca confirmar offsets de recibos sin escribir
            for topic, ev in matcher.expirar():
                guardar_huerfano(topic, ev)
                huerfanos += 1
            nuevos = {tp: off for tp, off in matcher.offsets_seguros().items()
                      if confirmados.get(tp) != off}
            if nuevos:
                consumer.commit(
                    offsets=[TopicPartition(t, p, o) for (t, p), o in nuevos.items()],
                    asynchronous=False,
                )
                confirmados.update(nuevos)
            t_commit = ahora
        if ahora - t_log >= 10:
            seg = ahora - t_log
            print(f"recibos={recibos} huérfanos={huerfanos} en_memoria={matcher.pendientes()} "
                  f"lote_medio={tiempos['escritos'] / max(tiempos['lotes'], 1):.1f} "
                  f"tiempo_mongo={100 * tiempos['mongo'] / seg:.0f}% "
                  f"tiempo_normalizar={100 * tiempos['normalizar'] / seg:.0f}%", flush=True)
            tiempos.update(mongo=0.0, normalizar=0.0, lotes=0, escritos=0)
            t_log = ahora

    volcar_lote()
    consumer.close()


if __name__ == "__main__":
    main()
