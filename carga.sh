#!/bin/bash
# Prueba de carga antes/después. Unos 50 minutos. Resultados en resultados_carga.txt
cd "$(dirname "$0")"
MONGO="docker exec hot-storage-mongo mongosh smart_receipts --quiet --eval"
contar() { $MONGO 'db.smart_receipts.estimatedDocumentCount()'; }
vaciar() {  # espera a que el motor termine lo pendiente (máx. 15 min)
  local antes=-1 n i
  for i in $(seq 90); do n=$(contar); [ "$n" = "$antes" ] && return; antes=$n; sleep 10; done
  echo "  AVISO: la cola no se vació en 15 minutos"
}
generador() { RATE=$1 docker compose up -d --no-deps data-generator >/dev/null 2>&1; }

nivel() {
  local R=$1 S
  docker compose stop data-generator >/dev/null 2>&1; vaciar
  generador $R; S=$(date +%s); sleep 180
  docker stats --no-stream --format '    {{.Name}} CPU={{.CPUPerc}}' matching-engine hot-storage-mongo kafka-broker simulator-tpv-bank
  docker compose logs --tail=1 matching-engine | sed 's/.*| /    /'
  docker compose stop data-generator >/dev/null 2>&1; vaciar
  $MONGO "const d=db.smart_receipts.find({replayed:false,pos_ts:{\$gte:$S,\$lt:$S+200}},{latency_ms:1,pos_ts:1,bank_ts:1,_id:0}).toArray(); const t=x=>Math.max(x.pos_ts,x.bank_ts); const a=d.filter(x=>t(x)>=$S+60&&t(x)<$S+180).map(x=>x.latency_ms).sort((x,y)=>x-y); const w=d.filter(x=>{const e=t(x)+x.latency_ms/1000; return e>=$S+60&&e<$S+180}).length; const q=p=>a[Math.ceil(p*a.length)-1]; print('  compras/s=$R escritos/s='+(w/120).toFixed(1)+' p50='+q(0.5)+'ms p95='+q(0.95)+'ms p99='+q(0.99)+'ms n='+a.length)"
}

{
docker compose up -d --build matching-engine
docker compose stop datalake-writer api-dashboard >/dev/null 2>&1
echo "CPU: $(nproc)  Memoria: $(free -h | awk '/Mem:/{print $2}')"

echo; echo "=== ANTES (sin optimizar) $(date +%H:%M) ==="
OPTIMIZADO=0 docker compose up -d --no-deps matching-engine >/dev/null 2>&1
for R in 10 25 50; do nivel $R; done

echo; echo "=== DESPUÉS (optimizado) $(date +%H:%M) ==="
docker compose stop data-generator >/dev/null 2>&1; vaciar
OPTIMIZADO=1 docker compose up -d --no-deps matching-engine >/dev/null 2>&1
for R in 10 25 50 100; do nivel $R; done

echo; echo "=== COMPROBACIÓN: precisión con caída del motor optimizado $(date +%H:%M) ==="
generador 0.67; sleep 90; T0=$(date +%s); sleep 60
docker kill matching-engine >/dev/null; sleep 60
docker compose start matching-engine >/dev/null 2>&1; sleep 150; T1=$(date +%s); sleep 220
docker compose run --rm --no-deps -T matching-engine python evaluate.py $T0 $T1 2>&1 | grep -v Container

docker compose start datalake-writer api-dashboard >/dev/null 2>&1
echo; echo "=== FIN $(date +%H:%M) ==="
} 2>&1 | tee resultados_carga.txt
