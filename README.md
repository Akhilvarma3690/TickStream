# TickStream

Real-time market data pipeline that streams live Coinbase `BTC-USD` trade ticks through **Apache Kafka** and **Apache Flink** to compute 1-minute OHLC candles and 5-minute sliding VWAP, stored in **InfluxDB** and plotted live in **Grafana**.

## Pipeline Flow
`Coinbase WebSocket` → `Java Producer` → `Kafka (KRaft)` → `Apache Flink` → `InfluxDB 2.7` → `Grafana`

## Tech Stack
* **Ingestion:** Java 17, WebSocket Client, `ThreadPoolExecutor` (bounded queue backpressure)
* **Messaging:** Apache Kafka 3.7 (KRaft mode)
* **Stream Processing:** Apache Flink 1.18 (`OhlcAggregator`, `VwapAggregator`)
* **Storage & UI:** InfluxDB 2.7 (Line Protocol), Grafana (Flux), Docker Compose

## Quickstart

1. **Start infrastructure (Kafka, Flink, InfluxDB, Grafana):**
   ```bash
   docker compose up -d
   ```
   <img width="1172" height="827" alt="Screenshot 2026-12-05 001353" src="https://github.com/user-attachments/assets/bd048aaa-b186-4937-b744-bee63082f465" />
