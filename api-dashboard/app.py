"""API y cuadro de mando.

Analítica: lee Parquet del data lake (Cold Storage).
Recibos recientes y estado: lee MongoDB (Hot Storage).
"""
import io
import os
import re
import time

import pyarrow.parquet as pq
import urllib3
from flask import Flask, abort, jsonify, request, send_from_directory
from minio import Minio
from pymongo import DESCENDING, MongoClient

from analytics import clientes, percentil, resumen

BUCKET = os.getenv("BUCKET", "smart-receipts")
urllib3.disable_warnings()  # certificado autofirmado: solo para el prototipo
s3 = Minio(os.getenv("MINIO_ENDPOINT", "minio:9000"),
           access_key=os.environ["MINIO_ROOT_USER"],
           secret_key=os.environ["MINIO_ROOT_PASSWORD"],
           secure=True, cert_check=False)
db = MongoClient(os.getenv("MONGO_URI", "mongodb://mongodb:27017")).smart_receipts
app = Flask(__name__)

_ficheros = {}  # nombre -> filas (los ficheros Parquet no cambian una vez escritos)


def filas_del_lake():
    for obj in s3.list_objects(BUCKET, prefix="receipts/", recursive=True):
        if obj.object_name not in _ficheros:
            r = s3.get_object(BUCKET, obj.object_name)
            _ficheros[obj.object_name] = pq.read_table(
                io.BytesIO(r.read()), partitioning=None).to_pylist()
            r.close()
    return [f for filas in _ficheros.values() for f in filas]


def cliente_pedido():
    c = request.args.get("cliente", "")
    if c and not re.fullmatch(r"CARD-\d{5}", c):
        abort(400)
    return c or None


@app.get("/")
def inicio():
    return send_from_directory("static", "index.html")


@app.get("/api/resumen")
def api_resumen():
    filas = filas_del_lake()
    return jsonify(resumen(filas, cliente_pedido()) | {"clientes": clientes(filas)})


@app.get("/api/recibos")
def api_recibos():
    cliente = cliente_pedido()
    consulta = {"card_token": cliente} if cliente else {}
    campos = {"_id": 0, "receipt_id": 1, "merchant_id": 1, "card_token": 1,
              "total_amount": 1, "pos_ts": 1, "items.product": 1,
              "items.quantity": 1, "items.line_total": 1}
    return jsonify(list(db.smart_receipts.find(consulta, campos)
                        .sort("pos_ts", DESCENDING).limit(10)))


@app.get("/api/estado")
def api_estado():
    hace_una_hora = time.time() - 3600
    lat = sorted(d["latency_ms"] for d in db.smart_receipts.find(
        {"replayed": False, "pos_ts": {"$gte": hace_una_hora}, "latency_ms": {"$exists": True}},
        {"_id": 0, "latency_ms": 1}))
    return jsonify({
        "recibos": db.smart_receipts.count_documents({}),
        "huerfanos": db.orphans.count_documents({}),
        "n_latencia": len(lat),
        "p50_ms": percentil(lat, 50),
        "p95_ms": percentil(lat, 95),
    })


if __name__ == "__main__":
    db.smart_receipts.create_index("pos_ts")
    app.run(host="0.0.0.0", port=8000, threaded=False)
