import random

# Catálogo sintético base con variaciones ortográficas y abreviaturas reales de TPV
CATALOGO_SKUS = [
    {"sku": "SKU-101", "nombres": ["Leche Pascual Entera 1L", "Lch Ent Pascual 1L", "LECHE ENT PASC 1L"], "precio": 1.25, "iva": 0.04, "cat": "Lácteos"},
    {"sku": "SKU-102", "nombres": ["Pan Barra Rústica 250g", "Pan Rustico 250gr", "BARRA RUSTICA 250G"], "precio": 0.95, "iva": 0.04, "cat": "Panadería"},
    {"sku": "SKU-103", "nombres": ["Aceite Oliva Virgen Extra 1L", "AOVE Carbonell 1L", "AC OLIVA V.E. 1L"], "precio": 8.90, "iva": 0.10, "cat": "Despensa"},
    {"sku": "SKU-104", "nombres": ["Pechuga Pollo Fileteada 500g", "Pechuga Pollo 0.5kg", "PECH POLLO FIL 500G"], "precio": 4.75, "iva": 0.10, "cat": "Carnicería"},
    {"sku": "SKU-105", "nombres": ["Café Molido Natural 250g", "Cafe Nat Marcilla 250g", "CAFE MOL NAT 250G"], "precio": 3.40, "iva": 0.10, "cat": "Desayuno"},
    {"sku": "SKU-106", "nombres": ["Detergente Líquido 40 Lavados", "Deterg Liq Ariel 40L", "DET LIQ 40 LAV"], "precio": 11.50, "iva": 0.21, "cat": "Droguería"},
    {"sku": "SKU-107", "nombres": ["Manzana Golden Bolsa 1.5kg", "Manz Golden 1.5kg", "MANZANA GOLD 1.5KG"], "precio": 2.60, "iva": 0.04, "cat": "Frutería"},
    {"sku": "SKU-108", "nombres": ["Yogur Natural Pack 4x125g", "Yog Nat Danone x4", "YOGUR NAT PK4"], "precio": 1.85, "iva": 0.04, "cat": "Lácteos"},
    {"sku": "SKU-109", "nombres": ["Agua Mineral Natural 1.5L", "Agua Min Bezoya 1.5L", "AGUA MIN 1.5L"], "precio": 0.65, "iva": 0.10, "cat": "Bebidas"},
    {"sku": "SKU-110", "nombres": ["Auriculares Inalámbricos BT", "Auric Bluetooth Neg", "AURIC BT INAL"], "precio": 24.99, "iva": 0.21, "cat": "Electrónica"}
]

COMERCIOS_TPV = [f"MCH_{str(i).zfill(3)}" for i in range(1, 76)]  # 75 TPVs simulados (rango 50-100)
BANCOS_CORE = [f"BANK_{str(i).zfill(2)}" for i in range(1, 9)]    # 8 Bancos simulados (rango 5-10)

def generar_cesta_compra():
    num_items = random.randint(1, 6)
    seleccion = random.sample(CATALOGO_SKUS, num_items)
    items = []
    total = 0.0
    for prod in seleccion:
        qty = random.randint(1, 3)
        subtotal = round(prod["precio"] * qty, 2)
        total = round(total + subtotal, 2)
        items.append({
            "sku": prod["sku"],
            "raw_description": random.choice(prod["nombres"]),
            "quantity": qty,
            "unit_price": prod["precio"],
            "vat_rate": prod["iva"],
            "line_total": subtotal
        })
    return items, total
