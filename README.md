# Real-Time Sales Data Pipeline

An end-to-end data engineering project that collects orders from a MySQL database and a web application, streams them through Apache Kafka, stores them in Hadoop HDFS, processes them with PySpark and loads the results back into MySQL.

![Architecture](docs/architecture.svg)

## Features

- Two data sources: MySQL (incremental load by ID) and a Flask web form
- Kafka as the central message layer
- Raw data kept in HDFS as Parquet, so it can be reprocessed
- Validation and deduplication by `event_id`
- Daily and product-level sales reports in MySQL
- Local setup with Docker Compose

## Tech Stack

| Layer | Technology |
|---|---|
| Source and output database | MySQL 8.4 |
| Web application | Python, Flask |
| Messaging | Apache Kafka 3.7 |
| Storage | Hadoop HDFS 3.2 |
| Processing | PySpark 3.5 |
| Deployment | Docker Compose |

## Project Structure

```
.
├── docs/architecture.svg
├── producers/
│   ├── mysql_producer.py    # MySQL -> Kafka
│   └── web_app.py           # Web form -> Kafka
├── spark/
│   ├── kafka_to_hdfs.py     # Kafka -> HDFS
│   └── process_orders.py    # HDFS -> MySQL
├── sql/init.sql             # Tables and sample data
├── docker-compose.yml
├── requirements.txt
└── .env.example
```

## Getting Started

### Prerequisites

- Docker with Docker Compose
- Python 3.9 or later
- About 8 GB of free RAM (recommended)

### 1. Start the services

```bash
cp .env.example .env        # then set your own password in .env
docker compose up -d
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists \
  --topic orders --bootstrap-server kafka:29092
```

Wait about a minute for MySQL and HDFS to finish starting.

### 2. Install Python packages

```bash
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### 3. Run the producers (two terminals, virtual environment active)

```bash
export MYSQL_PASSWORD=your_password   # PowerShell: $env:MYSQL_PASSWORD="your_password"
python producers/mysql_producer.py
```

```bash
python producers/web_app.py           # open http://localhost:5000
```

### 4. Stream Kafka data into HDFS (keep running)

```bash
docker compose exec spark /opt/spark/bin/spark-submit \
  --master "local[2]" --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  /opt/pipeline/kafka_to_hdfs.py
```

### 5. Process the data and load MySQL

Run this in another terminal, at least 30 seconds after step 4 starts receiving data.

```bash
docker compose exec spark /opt/spark/bin/spark-submit \
  --master "local[2]" --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages com.mysql:mysql-connector-j:8.4.0 \
  /opt/pipeline/process_orders.py
```

### 6. Check the results

```bash
docker compose exec mysql mysql -u root -p \
  -e "SELECT * FROM analytics_db.daily_sales; SELECT * FROM analytics_db.product_sales;"
```

The HDFS web interface is at http://localhost:9870.

## Data Model

| Table | Columns |
|---|---|
| `shop_db.orders` | id, customer, product, quantity, price, created_at |
| `analytics_db.daily_sales` | order_date, source, total_orders, total_quantity, total_revenue |
| `analytics_db.product_sales` | product, total_quantity, total_revenue |

## Troubleshooting

| Problem | Fix |
|---|---|
| Port 3306 already in use | Stop your local MySQL service |
| `Path does not exist` in the batch job | Keep step 4 running until data reaches HDFS |
| No MySQL rows sent after a reset | Delete `last_id.txt` |
| Changed the password but login fails | `docker compose down -v` (deletes all data), then start again |

## Limitations

- Only new MySQL rows are captured, not updates or deletes.
- The batch job recalculates all totals on each run.
- Intended for local learning: no TLS or authentication on Kafka and HDFS, and HDFS permissions are disabled.

## Future Improvements

- Change data capture with Debezium
- Scheduling with Apache Airflow
- Dashboard with Power BI or Apache Superset
