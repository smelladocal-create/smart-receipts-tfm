"""Experimento de ventanas: aplica la lógica real (matcher.py) a tráfico simulado
en tiempo de evento. No usa Kafka ni MongoDB, por eso tarda solo segundos.

Hipótesis: el 95 % de los cobros llega entre 0,5 y 45 s después del tique y el
5 % restante entre 45 y 900 s (terminales sin conexión, reintentos...).
Además, un 5 % de eventos huérfanos reales.
"""
import random

from matcher import TOPICS, Matcher


def trafico(n, compras_s, seed=42):
    r = random.Random(seed)
    # 2000 importes posibles: cestas de 1 a 6 artículos, como en el simulador
    precios = [1.25, .95, 8.90, 4.75, 3.40, 11.50, 2.60, 1.85, .65, 24.99]
    importes = [round(sum(p * r.randint(1, 3) for p in r.sample(precios, r.randint(1, 6))), 2)
                for _ in range(2000)]
    eventos, pares = [], {}
    for i in range(n):
        t = i / compras_s
        comercio, importe = f"MCH_{r.randint(1, 75):03d}", r.choice(importes)
        retardo = r.uniform(.5, 45) if r.random() < .95 else r.uniform(45, 900)
        tipo = "par"
        if r.random() < .05:
            tipo = r.choice(["solo_tpv", "solo_banco"])
        if tipo != "solo_banco":
            eventos.append((t, TOPICS[0], {"merchant_id": comercio, "total_amount": importe,
                                           "timestamp": t, "id": f"R{i}"}))
        if tipo != "solo_tpv":
            eventos.append((t + retardo, TOPICS[1], {"merchant_id": comercio, "amount": importe,
                                                     "timestamp": t + retardo, "id": f"T{i}"}))
        if tipo == "par":
            pares[f"R{i}"] = f"T{i}"
    eventos.sort(key=lambda e: e[0])
    return eventos, pares


def medir(eventos, pares, ventana):
    m = Matcher(ventana, particiones=2)
    total = bien = maximo = suma = muestras = 0
    siguiente = 0
    for offset, (t, topic, ev) in enumerate(eventos):
        par = m.procesar(topic, 0, offset, ev)
        if par:
            total += 1
            bien += pares.get(par[0]["id"]) == par[1]["id"]
        if t >= siguiente:  # limpieza una vez por segundo, como el motor
            m.expirar()
            p = m.pendientes()
            maximo, suma, muestras, siguiente = max(maximo, p), suma + p, muestras + 1, t + 1
    return 100 * bien / total, 100 * bien / len(pares), suma / muestras, maximo


print("EXPERIMENTO 1: tamaño de la ventana")
print("compras/s  ventana  precisión  cobertura  en_memoria(media/máx)")
for compras_s, n in ((0.67, 20000), (50, 100000)):
    eventos, pares = trafico(n, compras_s)
    for v in (30, 60, 120, 300, 600):
        p, c, media, maximo = medir(eventos, pares, v)
        print(f"{compras_s:>8}  {v:>6}s  {p:8.2f}%  {c:8.2f}%  {media:8.0f} / {maximo}", flush=True)
