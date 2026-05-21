"""
DAG 1 — Streaming Setup
Démarre le pipeline temps-réel une seule fois :
check_kafka → create_topic → start_producer → start_spark_streaming → validate_hdfs
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "lab4",
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "email_on_failure": False,
}

with DAG(
    dag_id="streaming_setup",
    description="Démarre Kafka producer + Spark Streaming",
    default_args=default_args,
    start_date=datetime(2026, 4, 1),
    schedule_interval=None,   # déclenché manuellement
    catchup=False,
    tags=["streaming", "kafka", "spark"],
) as dag:

    # ── TASK 1 : Vérifier que Kafka répond ────────────────────────────────
    def check_kafka():
        from kafka import KafkaAdminClient
        try:
            admin = KafkaAdminClient(
                bootstrap_servers="kafka:9092",
                client_id="airflow-check",
                request_timeout_ms=5000,
            )
            topics = admin.list_topics()
            admin.close()
            print(f"✅ Kafka opérationnel — topics existants : {topics}")
        except Exception as e:
            raise ConnectionError(f"❌ Kafka non joignable : {e}")

    check_kafka_task = PythonOperator(
        task_id="check_kafka",
        python_callable=check_kafka,
    )

    # ── TASK 2 : Créer le topic financial_data ────────────────────────────
    def create_topic():
        from kafka.admin import KafkaAdminClient, NewTopic
        from kafka.errors import TopicAlreadyExistsError

        admin = KafkaAdminClient(bootstrap_servers="kafka:9092")
        try:
            admin.create_topics([
                NewTopic(
                    name="financial_data",
                    num_partitions=3,
                    replication_factor=1,
                )
            ])
            print("✅ Topic 'financial_data' créé (3 partitions)")
        except TopicAlreadyExistsError:
            print("ℹ️ Topic 'financial_data' déjà existant — OK")
        finally:
            admin.close()

    create_topic_task = PythonOperator(
        task_id="create_kafka_topic",
        python_callable=create_topic,
    )

    # ── TASK 3 : Démarrer le producer en arrière-plan ─────────────────────
    # On utilise BashOperator pour lancer le producer comme process détaché
    # Le & final le met en arrière-plan — Airflow ne l'attend pas
    start_producer = BashOperator(
        task_id="start_producer",
        bash_command="""
            echo "Démarrage du producer..."
            pip install kafka-python -q
            nohup python3 /opt/airflow/jobs/producer.py > /tmp/producer.log 2>&1 &
            echo "Producer PID=$!"
            sleep 3
            # Vérifier qu'il tourne
            if pgrep -f producer.py > /dev/null; then
                echo "✅ Producer actif"
            else
                echo "❌ Producer n'a pas démarré — voir /tmp/producer.log"
                cat /tmp/producer.log
                exit 1
            fi
        """,
    )

    # ── TASK 4 : Lancer Spark Streaming ───────────────────────────────────
    start_spark_streaming = BashOperator(
        task_id="start_spark_streaming",
        bash_command="""
            echo "Lancement du job Spark Structured Streaming..."
            pip install kafka-python -q

            nohup spark-submit \
                --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
                --conf spark.jars.ivy=/tmp/.ivy \
                --conf spark.hadoop.fs.defaultFS=hdfs://namenode:9000 \
                --master local[*] \
                /opt/airflow/jobs/stream_to_bronze_silver.py \
                > /tmp/spark_stream.log 2>&1 &

            echo "Spark Streaming PID=$!"
            sleep 10

            if pgrep -f stream_to_bronze_silver.py > /dev/null; then
                echo "✅ Spark Streaming actif"
            else
                echo "⚠️ Process non détecté — voir /tmp/spark_stream.log"
                tail -50 /tmp/spark_stream.log
            fi
        """,
        execution_timeout=timedelta(minutes=3),
    )

    # ── TASK 5 : Valider que Bronze reçoit des données ────────────────────
    def validate_hdfs():
        import requests
        import time

        print("⏳ Attente 40s pour le premier trigger Spark (30s)...")
        time.sleep(40)

        r = requests.get(
            "http://namenode:9870/webhdfs/v1/lake/bronze/financial"
            "?op=LISTSTATUS"
        )
        items = r.json().get("FileStatuses", {}).get("FileStatus", [])

        if not items:
            raise ValueError(
                "❌ /lake/bronze/financial est vide après 40s\n"
                "   → Vérifier les logs Spark : docker logs spark-client"
            )

        total = len(items)
        print(f"✅ HDFS Bronze contient {total} entrées — pipeline opérationnel !")
        for it in items[:3]:
            print(f"   📁 {it['pathSuffix']} ({it['type']})")

    validate_hdfs_task = PythonOperator(
        task_id="validate_hdfs",
        python_callable=validate_hdfs,
    )

    # ── DÉPENDANCES ────────────────────────────────────────────────────────
    (check_kafka_task
     >> create_topic_task
     >> start_producer
     >> start_spark_streaming
     >> validate_hdfs_task)