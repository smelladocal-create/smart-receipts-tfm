#!/bin/bash
# Unos 40 minutos. Resultados en resultados_paso5.txt
cd "$(dirname "$0")"
MONGO="docker exec hot-storage-mongo mongosh smart_receipts --quiet --eval"
evaluar() { docker compose run --rm --no-deps -T matching-engine python evaluate.py "$1" "$2"; }
paso() { echo; echo "=== $* ($(date +%H:%M)) ==="; }

{
docker compose up -d --build matching-engine
RATE=0.67 docker compose up -d --no-deps data-generator
echo "CPU: $(nproc)  Memoria: $(free -h | awk '/Mem:/{print $2}')"

paso "EXPERIMENTO 1"
docker compose run --rm --no-deps -T matching-engine python ventanas.py

paso "EXPERIMENTO 2: precisión real, 10 minutos sin incidencias"
sleep 180; T0=$(date +%s); sleep 600; T1=$(date +%s); sleep 220
evaluar $T0 $T1

paso "EXPERIMENTO 3: caída del motor durante 90 segundos"
T0=$(date +%s); sleep 60
docker kill matching-engine >/dev/null; echo "  motor detenido"; sleep 90
docker compose start matching-engine >/dev/null 2>&1; echo "  motor arrancado"; sleep 150
T1=$(date +%s); sleep 220
evaluar $T0 $T1

paso "EXPERIMENTO 4: carga"
for R in 10 50 100; do
  RATE=$R docker compose up -d --no-deps data-generator >/dev/null 2>&1
  S=$(date +%s); sleep 240
  $MONGO "const a=db.smart_receipts.find({replayed:false,pos_ts:{\$gte:$S+60,\$lt:$S+180}},{latency_ms:1}).toArray().map(d=>d.latency_ms).sort((x,y)=>x-y); const q=p=>a[Math.ceil(p*a.length)-1]; print('  compras/s=$R recibos/s='+(a.length/120).toFixed(1)+' p50='+q(0.5)+'ms p95='+q(0.95)+'ms p99='+q(0.99)+'ms')"
  docker stats --no-stream --format '    {{.Name}} CPU={{.CPUPerc}} MEM={{.MemUsage}}' matching-engine hot-storage-mongo kafka-broker
done
RATE=0.67 docker compose up -d --no-deps data-generator >/dev/null 2>&1
paso "FIN"
} 2>&1 | tee resultados_paso5.txt
