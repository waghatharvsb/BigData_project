import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator


PROJECT_HOME = os.getenv("PROJECT_HOME", "/media/sunbeam/New Volume/BigDataProject1")
SPARK_KAFKA_PACKAGE = os.getenv(
    "SPARK_KAFKA_PACKAGE",
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1",
)

default_args = {
    "owner": "bigdata",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="usgs_earthquake_pipeline",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule_interval=None,
    catchup=False,
    description="USGS earthquake Kafka, Spark, MySQL, and dashboard pipeline",
) as dag:
    create_topic = BashOperator(
        task_id="create_kafka_topic",
        do_xcom_push=False,
        bash_command="""
        set -e

        for attempt in {1..12}; do
          if kafka-topics.sh --bootstrap-server localhost:29092 --list >/dev/null 2>&1; then
            echo "Kafka is ready"
            break
          fi

          echo "Kafka is not ready yet. Attempt ${attempt}/12"
          sleep 5
        done

        kafka-topics.sh --create --if-not-exists \
          --bootstrap-server localhost:29092 \
          --topic usgs_earthquakes \
          --partitions 1 \
          --replication-factor 1
        """,
    )

    start_producer = BashOperator(
        task_id="start_usgs_producer",
        do_xcom_push=False,
        bash_command=f"""
        set -e
        cd "{PROJECT_HOME}"

        nohup .venv/bin/python src/producers/usgs_earthquake_producer.py \
          > producer.log 2>&1 < /dev/null &

        echo $! > producer.pid
        echo "Started producer with PID $(cat producer.pid)"
        """,
    )

    start_spark_stream = BashOperator(
        task_id="start_spark_stream_to_mysql",
        do_xcom_push=False,
        bash_command=f"""
        set -e
        cd "{PROJECT_HOME}"

        export PYSPARK_PYTHON="{PROJECT_HOME}/.venv/bin/python"
        export PYSPARK_DRIVER_PYTHON="{PROJECT_HOME}/.venv/bin/python"

        rm -rf checkpoints/usgs_earthquakes_mysql

        nohup spark-submit \
          --packages "{SPARK_KAFKA_PACKAGE}" \
          src/spark/stream_to_mysql.py \
          > spark_stream.log 2>&1 < /dev/null &

        echo $! > spark_stream.pid
        echo "Started Spark stream with PID $(cat spark_stream.pid)"
        """,
    )

    start_dashboard = BashOperator(
        task_id="start_streamlit_dashboard",
        do_xcom_push=False,
        bash_command=f"""
        set -e
        cd "{PROJECT_HOME}"

        if ss -ltn | grep -q ':8501 '; then
          echo "Dashboard is already running on port 8501"
          exit 0
        fi

        nohup .venv/bin/streamlit run dashboard/app.py --server.port 8501 \
          > dashboard.log 2>&1 < /dev/null &

        echo $! > dashboard.pid
        echo "Started dashboard with PID $(cat dashboard.pid)"
        """,
    )

    create_topic >> [start_producer, start_spark_stream] >> start_dashboard
