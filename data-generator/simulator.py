"""Simulador de TPV y core bancario.

Publica en tres tópicos:
  pos-receipts       tiques del comercio
  bank-transactions  cobros del banco (ISO 8583 simplificado, en JSON)
  ground-truth       solución correcta, SOLO para evaluar (el motor no la lee)
"""
import heapq
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

from catalog_llm import BANCOS_CORE, COMERCIOS_TPV, generar_cesta_compra

BOOTSTRAP = os.getenv("BOOTSTRAP_SERVERS", "kafka:9092")
RATE = float(os.getenv("RATE", "0.67"))              # compras por segundo
ORPHAN_RATE = float(os.getenv("ORPHAN_RATE", "0.05"))  # mitad TPV, mitad banco
MIN_DELAY = float(os.getenv("MIN_DELAY", "0.5"))
MAX_DELAY = float(os.getenv("MAX_DELAY", "45"))
NUM_CUSTOMERS = int(os.getenv("NUM_CUSTOMERS", "500"))
SEED = int(os.getenv("SEED", "42"))

random.seed(SEED)

# Clientes fijos: permiten agregar el gasto por persona sin guardar el PAN
CLIENTES = [
    {
        "card_token": f"CARD-{i:05d}",
        "card_masked": f"4532********{random.randint(1000, 9999)}",
        "bank_id": random.choice(BANCOS_CORE),
    }
    for i in range(1, NUM_CUSTOMERS + 1)
]


def nueva_compra():
    """Devuelve (tique, cobro, verdad). En un huérfano falta tique o cobro."""
    merchant_id = random.choice(COMERCIOS_TPV)
    cliente = random.choice(CLIENTES)
    items, total = generar_cesta_compra()
    for item in items:
        item.pop("sku", None)  # el normalizador debe deducirlo de la descripción

    tique = {
        "receipt_id": f"RCP-{uuid.uuid4().hex[:10].upper()}",
        "merchant_id": merchant_id,
        "terminal_id": f"TPV-{random.randint(1, 5)}",
        "total_amount": total,
        "currency": "EUR",
        "items": items,
    }
    cobro = {
        "mti": "0200",
        "tx_id": f"TXN-{uuid.uuid4().hex[:12].upper()}",
        "auth_code": f"{random.randint(100000, 999999)}",
        "bank_id": cliente["bank_id"],
        "merchant_id": merchant_id,
        "card_token": cliente["card_token"],
        "card_masked": cliente["card_masked"],
        "amount": total,
        "currency": "978",
    }

    tipo = "matched"
    if random.random() < ORPHAN_RATE:
        tipo = random.choice(["pos_only", "bank_only"])
    if tipo == "pos_only":
        cobro = None
    elif tipo == "bank_only":
        tique = None

    verdad = {
        "type": tipo,
        "receipt_id": tique["receipt_id"] if tique else None,
        "tx_id": cobro["tx_id"] if cobro else None,
    }
    return tique, cobro, verdad


def publicar(producer, topic, key, evento):
    producer.produce(topic, key=key.encode(), value=json.dumps(evento).encode())


def sellar(evento, campo_iso):
    """Marca el evento con la hora real de envío."""
    ahora = time.time()
    evento["timestamp"] = ahora
    evento[campo_iso] = datetime.fromtimestamp(ahora, timezone.utc).isoformat()


def main():
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "linger.ms": 5})
    pendientes = []  # cola de cobros retrasados: (hora_envio, orden, cobro)
    orden = 0
    siguiente = time.time()
    print(f"Simulador: {RATE} compras/s, huérfanos {ORPHAN_RATE:.0%}", flush=True)

    while True:
        ahora = time.time()

        if ahora >= siguiente:
            tique, cobro, verdad = nueva_compra()
            clave = (tique or cobro)["merchant_id"]
            if tique:
                sellar(tique, "pos_emitted_at")
                publicar(producer, "pos-receipts", clave, tique)
            if cobro:
                orden += 1
                envio = ahora + random.uniform(MIN_DELAY, MAX_DELAY)
                heapq.heappush(pendientes, (envio, orden, cobro))
            publicar(producer, "ground-truth", clave, verdad)
            siguiente = max(siguiente + 1 / RATE, ahora - 1)

        while pendientes and pendientes[0][0] <= time.time():
            _, _, cobro = heapq.heappop(pendientes)
            sellar(cobro, "bank_emitted_at")
            publicar(producer, "bank-transactions", cobro["merchant_id"], cobro)

        producer.poll(0)
        time.sleep(0.005)


if __name__ == "__main__":
    main()
