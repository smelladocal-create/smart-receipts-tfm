"""Lee todo el data lake y muestra un resumen."""
import io
import json

import pyarrow as pa
import pyarrow.parquet as pq

from writer import BUCKET, db, s3

tablas, bytes_parquet = [], 0
for obj in s3.list_objects(BUCKET, prefix="receipts/", recursive=True):
    datos = s3.get_object(BUCKET, obj.object_name).read()
    bytes_parquet += len(datos)
    tablas.append(pq.read_table(io.BytesIO(datos), partitioning=None))
t = pa.concat_tables(tablas)
filas = t.to_pylist()
unicas = {(f["receipt_id"], f["line"]): f for f in filas}
bytes_json = sum(len(json.dumps(f, default=str)) for f in filas)
print(f"ficheros={len(tablas)} filas={len(filas)} duplicadas={len(filas) - len(unicas)}")
print(f"recibos en Parquet={len({f['receipt_id'] for f in filas})}  "
      f"archivados en MongoDB={db.smart_receipts.count_documents({'archived': True})}")
print(f"bytes Parquet={bytes_parquet}  mismas filas en JSON={bytes_json}")
gasto = {}
for f in unicas.values():
    gasto[f["category"]] = gasto.get(f["category"], 0) + f["line_total"]
for cat, total in sorted(gasto.items(), key=lambda x: -x[1]):
    print(f"  {cat:12s} {total:10.2f} €")
