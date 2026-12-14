import json
import time
import random
import threading
import uuid
from datetime import datetime, timezone
from faker import Faker
from confluent_kafka import Producer
from catalog_llm import COMERCIOS_TPV, BANCOS_CORE, generar_cesta_compra

fake = Faker("es_ES")

KAFKA_CONF = {"bootstrap.servers": "kafka:9092"}
producer = Producer(KAFKA_CONF)

def delivery_report(err, msg):
    if err is not None:
        print(f"[ERROR Kafka] {err}")

def enviar_pago_bancario_con_retardo(bank_tx, delay_sec):
    time.sleep(delay_sec)
    bank_tx["bank_emitted_at"] = datetime.now(timezone.utc).isoformat()
    bank_tx["timestamp"] = time.time()
    producer.produce(
        topic="bank-transactions",
        key=bank_tx["merchant_id"].encode("utf-8"),
        value=json.dumps(bank_tx).encode("utf-8"),
        callback=delivery_report
    )
    producer.flush()
    print(f"[BANCO -> Kafka] {bank_tx['bank_id']} | Comercio: {bank_tx['merchant_id']} | Importe: {bank_tx['amount']}€ (retardo {delay_sec:.1f}s)")

def bucle_simulacion():
    print("Iniciando simulador multiorigen (75 TPVs + 8 Bancos) hacia Kafka...")
    time.sleep(5)  # Espera inicial de cortesía para Kafka

    while True:
        merchant_id = random.choice(COMERCIOS_TPV)
        bank_id = random.choice(BANCOS_CORE)
        items, total_amount = generar_cesta_compra()
        now_ts = time.time()
        now_iso = datetime.now(timezone.utc).isoformat()
        card_pan_masked = f"4532********{random.randint(1000, 9999)}"

        # 1. Evento TPV (pos-receipts)
        pos_event = {
            "receipt_id": f"RCP-{uuid.uuid4().hex[:10].upper()}",
            "merchant_id": merchant_id,
            "terminal_id": f"TPV-{random.randint(1, 5)}",
            "total_amount": total_amount,
            "currency": "EUR",
            "timestamp": now_ts,
            "pos_emitted_at": now_iso,
            "items": items
        }

        # 5% de ruido: eventos huérfanos (solo llega tíquet sin cobro o cobro sin tíquet)
        es_huerfano = random.random() < 0.05

        if not es_huerfano or random.random() < 0.5:
            producer.produce(
                topic="pos-receipts",
                key=merchant_id.encode("utf-8"),
                value=json.dumps(pos_event).encode("utf-8"),
                callback=delivery_report
            )
            producer.flush()
            print(f"[TPV -> Kafka]   {merchant_id} | Tíquet: {pos_event['receipt_id']} | Total: {total_amount}€ | Ítems: {len(items)}")

        # 2. Evento Core Bancario (ISO 8583 simplificado -> bank-transactions)
        if not es_huerfano:
            bank_event = {
                "mti": "0200",  # Financial Transaction Request (ISO 8583)
                "tx_id": f"TXN-{uuid.uuid4().hex[:12].upper()}",
                "auth_code": f"{random.randint(100000, 999999)}",
                "bank_id": bank_id,
                "merchant_id": merchant_id,
                "card_masked": card_pan_masked,
                "amount": total_amount,
                "currency": "978"  # Código ISO 4217 para EUR
            }
            # Desfase temporal realista entre 0.5s y 45s
            delay = random.uniform(0.5, 45.0)
            threading.Thread(
                target=enviar_pago_bancario_con_retardo,
                args=(bank_event, delay),
                daemon=True
            ).start()

        # Emitir una nueva compra cada 1.5 segundos
        time.sleep(1.5)

if __name__ == "__main__":
    bucle_simulacion()
