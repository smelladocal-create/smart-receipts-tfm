"""Normalización semántica: descripción libre del TPV -> producto canónico y categoría.

No usa el catálogo del simulador: tiene su propio catálogo maestro y reglas.
"""
import difflib
import re
import unicodedata

# Catálogo maestro: producto canónico -> (categoría, palabras que lo identifican)
CATALOGO = {
    "Leche entera 1L": ("Lácteos", {"leche", "entera"}),
    "Pan rústico": ("Panadería", {"pan", "barra", "rustico"}),
    "Aceite de oliva virgen extra 1L": ("Despensa", {"aceite", "oliva", "virgen", "extra"}),
    "Pechuga de pollo 500g": ("Carnicería", {"pechuga", "pollo"}),
    "Café molido natural 250g": ("Desayuno", {"cafe", "molido", "natural"}),
    "Detergente líquido": ("Droguería", {"detergente", "liquido", "lavados"}),
    "Manzana golden": ("Frutería", {"manzana", "golden"}),
    "Yogur natural pack 4": ("Lácteos", {"yogur", "natural"}),
    "Agua mineral 1,5L": ("Bebidas", {"agua", "mineral"}),
    "Auriculares Bluetooth": ("Electrónica", {"auriculares", "bluetooth", "inalambricos"}),
}

ABREVIATURAS = {
    "lch": "leche", "ent": "entera", "ac": "aceite", "aove": "aceite oliva virgen extra",
    "ve": "virgen extra", "pech": "pollo pechuga", "fil": "fileteada",
    "nat": "natural", "mol": "molido", "deterg": "detergente", "det": "detergente",
    "liq": "liquido", "lav": "lavados", "manz": "manzana", "gold": "golden",
    "yog": "yogur", "min": "mineral", "auric": "auriculares", "bt": "bluetooth",
    "inal": "inalambricos",
}


def palabras(texto):
    """Minúsculas, sin acentos ni puntuación y con las abreviaturas expandidas."""
    t = unicodedata.normalize("NFKD", texto.lower()).encode("ascii", "ignore").decode()
    t = t.replace("v.e.", "ve")
    salida = []
    for p in re.findall(r"[a-z]+", t):
        salida.extend(ABREVIATURAS.get(p, p).split())
    return salida


def normalizar(descripcion):
    tokens = palabras(descripcion)
    mejor, puntos = None, 1  # exige al menos 2 palabras clave
    for producto, (_, claves) in CATALOGO.items():
        # Una palabra cuenta si es igual o casi igual (tolera erratas)
        n = sum(1 for c in claves if difflib.get_close_matches(c, tokens, n=1, cutoff=0.8))
        if n > puntos:
            mejor, puntos = producto, n
    if mejor is None:
        return "Sin clasificar", "Otros"
    return mejor, CATALOGO[mejor][0]


def normalizar_items(items):
    salida = []
    for item in items:
        producto, categoria = normalizar(item["raw_description"])
        salida.append({**item, "product": producto, "category": categoria})
    return salida
