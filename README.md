# Real-Time USGS Earthquake Analytics

This project streams live earthquake data from the USGS API, sends it to Kafka, processes it with Spark Structured Streaming, stores it in MySQL, and displays graphical analytics in a Streamlit dashboard.

## Architecture

```text
USGS GeoJSON API
      |
      v
Kafka Producer
      |
      v
Kafka topic: usgs_earthquakes
      |
      v
Spark Structured Streaming
      |
      v
MySQL table: earthquakes
      |
      v
Streamlit Dashboard
```

## Project Structure

```text
.
├── dags/
│   └── earthquake_pipeline_dag.py
├── dashboard/
│   └── app.py
├── sql/
│   └── init.sql
├── src/
│   ├── producers/
│   │   └── usgs_earthquake_producer.py
│   └── spark/
│       └── stream_to_mysql.py
├── .env.example
├── docker-compose.yml
├── requirements.txt
└── README.md
```

## Services

- Kafka stores incoming earthquake events.
- Spark reads Kafka events and writes cleaned records to MySQL.
- MySQL stores processed earthquake records.
- Streamlit shows charts, KPIs, and a map.
- Airflow can orchestrate producer and Spark jobs.

## Setup

1. Create Python environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

2. Copy environment config:

```bash
cp .env.example .env
```

3. Start Kafka and MySQL.

First go to the project folder. The quotes are important because `New Volume` contains a space:

```bash
cd "/media/sunbeam/New Volume/BigDataProject1"
```

On systems with Docker Compose v2:

```bash
docker compose up -d
```

On systems with Docker Compose v1:

```bash
docker-compose up -d
```

Check which one you have:

```bash
docker compose version
docker-compose --version
```

If your system says `unknown command: docker compose` or `unknown shorthand flag: 'd' in -d`, use `docker-compose up -d` instead.

You can also run Compose from any folder by passing the file directly:

```bash
docker-compose -f "/media/sunbeam/New Volume/BigDataProject1/docker-compose.yml" up -d
```

If Docker shows `PermissionError: [Errno 13] Permission denied`, run the command with `sudo`:

```bash
sudo docker-compose -f "/media/sunbeam/New Volume/BigDataProject1/docker-compose.yml" up -d
```

To avoid using `sudo` every time, add your user to the Docker group, then log out and log back in:

```bash
sudo usermod -aG docker $USER
newgrp docker
```

This compose file exposes project MySQL on host port `3307` to avoid conflicting with a local MySQL server on `3306`.

If neither command exists, install Docker Compose:

```bash
sudo apt update
sudo apt install docker-compose-plugin
docker compose version
```

4. Create Kafka topic:

```bash
docker exec kafka kafka-topics --create --if-not-exists \
  --bootstrap-server kafka:9092 \
  --topic usgs_earthquakes \
  --partitions 1 \
  --replication-factor 1
```

## Run Manually

Start the producer:

```bash
python3 src/producers/usgs_earthquake_producer.py
```

Start Spark streaming:

```bash
rm -rf checkpoints/usgs_earthquakes_mysql
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1 \
  src/spark/stream_to_mysql.py
```

Use a Kafka package version that matches your local Spark version. For example, Spark `4.1.1` needs `org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1`. If you previously started the stream with a different package version, delete the old checkpoint once before restarting:

```bash
rm -rf checkpoints/usgs_earthquakes_mysql
```

Start dashboard:

```bash
streamlit run dashboard/app.py
```

Then open:

```text
http://localhost:8501
```

## Run With Airflow

Place `dags/earthquake_pipeline_dag.py` inside your Airflow DAGs folder:

```bash
export AIRFLOW_HOME=~/airflow
mkdir -p "$AIRFLOW_HOME/dags"

ln -sf "/media/sunbeam/New Volume/BigDataProject1/dags/earthquake_pipeline_dag.py" \
  "$AIRFLOW_HOME/dags/earthquake_pipeline_dag.py"
```

Start Airflow webserver in one terminal:

```bash
cd "/media/sunbeam/New Volume/BigDataProject1"
source .venv/bin/activate
export AIRFLOW_HOME=~/airflow
export PROJECT_HOME="/media/sunbeam/New Volume/BigDataProject1"
airflow webserver --port 8080
```

Start Airflow scheduler in another terminal:

```bash
cd "/media/sunbeam/New Volume/BigDataProject1"
source .venv/bin/activate
export AIRFLOW_HOME=~/airflow
export PROJECT_HOME="/media/sunbeam/New Volume/BigDataProject1"
airflow scheduler
```

Then open:

```text
http://localhost:8080
```

Trigger the DAG named:

```text
usgs_earthquake_pipeline
```

The Airflow DAG uses the local Kafka CLI to create the Kafka topic, so this command must be available:

```bash
kafka-topics.sh --version
```

## Dashboard Features

- Total earthquake count
- Maximum and average magnitude
- Recent earthquake table
- Magnitude distribution chart
- Alert-level count chart
- Top earthquake locations
- Interactive map using latitude and longitude
- Upsert behavior in MySQL using the USGS event `id`
