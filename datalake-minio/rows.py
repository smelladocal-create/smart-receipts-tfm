"""Convierte Smart Receipts en filas (una por línea de producto)."""
from datetime import datetime, timezone


def filas(recibo):
    fecha = datetime.fromtimestamp(recibo["pos_ts"], timezone.utc)
    comun = {
        "receipt_id": recibo["receipt_id"],
        "tx_id": recibo["tx_id"],
        "merchant_id": recibo["merchant_id"],
        "bank_id": recibo["bank_id"],
        "card_token": recibo["card_token"],  # no se copia la tarjeta ni el auth_code
        "purchased_at": fecha,
        "total_amount": float(recibo["total_amount"]),
    }
    for n, item in enumerate(recibo["items"], 1):
        yield {
            **comun,
            "line": n,
            "raw_description": item["raw_description"],
            "product": item["product"],
            "category": item["category"],
            "quantity": int(item["quantity"]),
            "unit_price": float(item["unit_price"]),
            "vat_rate": float(item["vat_rate"]),
            "line_total": float(item["line_total"]),
        }
