"""Motor de conciliación: Kafka -> emparejamiento por ventana -> MongoDB."""
import json
import os
import signal
import time
from datetime import datetime, timezone

from confluent_kafka import Consumer, TopicPartition
from pymongo import ASCENDING, MongoClient

from matcher import TOPICS, Matcher
from normalizer import normalizar_items

BOOTSTRAP = os.getenv("BOOTSTRAP_SERVERS", "kafka:9092")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
VENTANA = float(os.getenv("WINDOW_SECONDS", "120"))
RETENCION_DIAS = int(os.getenv("ORPHAN_RETENTION_DAYS", "30"))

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


def guardar_recibo(tique, cobro):
    segundo = max(tique["timestamp"], cobro["timestamp"])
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
        "items": normalizar_items(tique["items"]),
        "pos_ts": tique["timestamp"],
        "bank_ts": cobro["timestamp"],
        "delta_s": round(abs(cobro["timestamp"] - tique["timestamp"]), 3),
        "match_source": "stream",
        "replayed": segundo < INICIO,  # excluir de las métricas de latencia
    }
    db.smart_receipts.replace_one({"_id": doc["_id"]}, doc, upsert=True)
    latencia = round((time.time() - segundo) * 1000, 1)
    db.smart_receipts.update_one({"_id": doc["_id"]}, {"$set": {"latency_ms": latencia}})
    db.orphans.delete_many({"_id": {"$in": [doc["_id"], doc["tx_id"]]}})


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
    print(f"Motor en marcha, ventana ±{VENTANA:.0f}s", flush=True)

    while activo:
        msg = consumer.poll(0.2)
        if msg is not None and not msg.error():
            ev = json.loads(msg.value())
            topic = msg.topic()
            # Tras un reinicio se releen eventos: saltar los ya conciliados
            if ev["timestamp"] < INICIO and ya_conciliado(topic, ev):
                matcher.siguiente[(topic, msg.partition())] = msg.offset() + 1
            else:
                par = matcher.procesar(topic, msg.partition(), msg.offset(), ev)
                if par:
                    guardar_recibo(*par)
                    recibos += 1

        ahora = time.time()
        if ahora - t_commit >= 1:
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
            print(f"recibos={recibos} huérfanos={huerfanos} "
                  f"en_memoria={matcher.pendientes()}", flush=True)
            t_log = ahora

    consumer.close()


if __name__ == "__main__":
    main()
