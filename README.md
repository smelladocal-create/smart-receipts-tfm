# Smart Receipts TFM

Prototipo de arquitectura Big Data orientada a eventos para ingerir, conciliar y almacenar recibos digitales bancarios (Smart Receipts). TFM del Master en Inteligencia de Negocio y Big Data Analytics (UOC).

## Arquitectura
Generador sintetico (`data-generator`) -> Apache Kafka KRaft (`pos-receipts`, `bank-transactions`) -> `matching-engine` -> MongoDB (Hot Storage) + Apache Parquet en MinIO (Cold Storage) -> `api-dashboard`

## Requisitos
- Linux (probado en Ubuntu 24.04 LTS)
- Docker y Docker Compose

## Como arrancar
Ejecutar en la raiz del proyecto:

    docker compose up -d

- **Kafka UI:** http://localhost:8080
- **MinIO Console:** http://localhost:9001 (API S3 en puerto 9000)

## Estructura
- `data-generator/`: simulador multihilo en Python de TPV (`pos-receipts`) y entidades bancarias (`bank-transactions`)
- `matching-engine/`: motor de conciliacion en tiempo real por ventanas temporales deslizantes en Python (`confluent-kafka`)
- `datalake-minio/`: volcado columnar a Apache Parquet sobre almacenamiento compatible con S3 (en desarrollo)
- `api-dashboard/`: capa analitica y exposicion de metricas PFM (en desarrollo)

## Estado
- **PEC 3 (P3.2):** infraestructura contenerizada, topicos Kafka particionados y simulador multiorigen completados y validados; `matching-engine`, persistencia dual y `api-dashboard` en desarrollo para la PEC 4.
