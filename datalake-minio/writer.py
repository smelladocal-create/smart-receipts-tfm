"""Volcado por micro-lotes: MongoDB -> Parquet (Snappy) en MinIO.

Un recibo solo se marca como archivado DESPUÉS de subir su fichero; si el
proceso cae entre medias se vuelve a subir (entrega 'al menos una vez').
"""
import io
import os
import time
import uuid
from collections import defaultdict

import pyarrow as pa
import pyarrow.parquet as pq
import urllib3
from minio import Minio
from pymongo import MongoClient

from rows import filas

MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
BUCKET = os.getenv("BUCKET", "smart-receipts")
INTERVALO = int(os.getenv("FLUSH_SECONDS", "60"))
MAX_LOTE = int(os.getenv("BATCH_SIZE", "5000"))

# La imagen de MinIO usa un certificado autofirmado: válido solo para el prototipo
urllib3.disable_warnings()
s3 = Minio(os.getenv("MINIO_ENDPOINT", "minio:9000"),
           access_key=os.environ["MINIO_ROOT_USER"],
           secret_key=os.environ["MINIO_ROOT_PASSWORD"],
           secure=True, cert_check=False)
db = MongoClient(MONGO_URI).smart_receipts


def volcar():
    """Archiva un lote y devuelve cuántos recibos contenía."""
    recibos = list(db.smart_receipts.find(
        {"archived": {"$ne": True}, "items.product": {"$exists": True}}
    ).limit(MAX_LOTE))
    particiones = defaultdict(list)
    for r in recibos:
        for f in filas(r):
            particiones[f["purchased_at"].strftime("year=%Y/month=%m/day=%d")].append(f)
    for particion, datos in particiones.items():
        buf = io.BytesIO()
        pq.write_table(pa.Table.from_pylist(datos), buf, compression="snappy")
        nombre = f"receipts/{particion}/part-{int(time.time())}-{uuid.uuid4().hex[:6]}.parquet"
        buf.seek(0)
        s3.put_object(BUCKET, nombre, buf, buf.getbuffer().nbytes)
        print(f"{nombre}: {len(datos)} filas, {buf.getbuffer().nbytes} bytes", flush=True)
    if recibos:
        db.smart_receipts.update_many(
            {"_id": {"$in": [r["_id"] for r in recibos]}}, {"$set": {"archived": True}})
    return len(recibos)


def main():
    db.smart_receipts.create_index("archived")
    while True:
        try:
            if not s3.bucket_exists(BUCKET):
                s3.make_bucket(BUCKET)
            while volcar() == MAX_LOTE:
                pass
        except Exception as e:  # MinIO o MongoDB caídos: se reintenta en el siguiente ciclo
            print(f"[ERROR] {e}", flush=True)
        time.sleep(INTERVALO)


if __name__ == "__main__":
    main()
