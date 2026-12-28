"""Compara lo que hizo el motor con el ground truth entre dos instantes (epoch, s)."""
import json
import sys

from confluent_kafka import Consumer, TopicPartition
from pymongo import MongoClient


def leer_verdad(t0, t1):
    c = Consumer({"bootstrap.servers": "kafka:9092", "group.id": f"eval-{t0}",
                  "enable.auto.commit": False})
    pos = c.offsets_for_times(
        [TopicPartition("ground-truth", p, t0 * 1000) for p in range(3)], timeout=20)
    pos = [tp for tp in pos if tp.offset >= 0]
    c.assign(pos)
    abiertas = {tp.partition for tp in pos}
    verdad, vacios = [], 0
    while abiertas and vacios < 10:
        msg = c.poll(1)
        if msg is None or msg.error():
            vacios += 1
            continue
        vacios = 0
        if msg.timestamp()[1] > t1 * 1000:
            abiertas.discard(msg.partition())
        else:
            verdad.append(json.loads(msg.value()))
    c.close()
    return verdad


def puntuar(verdad, recibos, huerfanos):
    """recibos: {receipt_id: tx_id}; huerfanos: conjunto de ids."""
    r = dict(pares=0, correctos=0, erroneos=0, sin_emparejar=0,
             huerfanos_reales=0, huerfanos_detectados=0, huerfanos_emparejados=0)
    cobros = set(recibos.values())
    for v in verdad:
        if v["type"] == "matched":
            r["pares"] += 1
            tx = recibos.get(v["receipt_id"])
            if tx == v["tx_id"]:
                r["correctos"] += 1
            elif tx:
                r["erroneos"] += 1
            else:
                r["sin_emparejar"] += 1
        else:
            r["huerfanos_reales"] += 1
            _id = v["receipt_id"] or v["tx_id"]
            if _id in huerfanos:
                r["huerfanos_detectados"] += 1
            elif _id in recibos or _id in cobros:
                r["huerfanos_emparejados"] += 1
    r["recibos_generados"] = len(recibos)
    r["precision_%"] = round(100 * r["correctos"] / len(recibos), 2) if recibos else None
    r["cobertura_%"] = round(100 * r["correctos"] / r["pares"], 2) if r["pares"] else None
    return r


if __name__ == "__main__":
    t0, t1 = int(sys.argv[1]), int(sys.argv[2])
    db = MongoClient("mongodb://mongodb:27017").smart_receipts
    verdad = leer_verdad(t0, t1)
    rec = [v["receipt_id"] for v in verdad if v["receipt_id"]]
    tx = [v["tx_id"] for v in verdad if v["tx_id"]]
    recibos = {d["_id"]: d["tx_id"] for d in db.smart_receipts.find(
        {"$or": [{"_id": {"$in": rec}}, {"tx_id": {"$in": tx}}]}, {"tx_id": 1})}
    huerfanos = {d["_id"] for d in db.orphans.find({"_id": {"$in": rec + tx}}, {"_id": 1})}
    for k, v in puntuar(verdad, recibos, huerfanos).items():
        print(f"  {k:22s}{v}")
