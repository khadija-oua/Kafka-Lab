"""
DAG 2 — Batch Analytics
Toutes les 10 minutes :
check_new_data → aggregate_gold → validate_gold → refresh_superset
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "lab4",
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "email_on_failure": False,
}

with DAG(
    dag_id="batch_analytics",
    description="Vérifie Silver, valide Gold, rafraîchit Superset",
    default_args=default_args,
    start_date=datetime(2026, 4, 1),
    schedule_interval="*/10 * * * *",   # toutes les 10 min
    catchup=False,
    tags=["analytics", "gold", "superset"],
) as dag:

    # ── TASK 1 : Vérifier qu'il y a des données Silver ────────────────────
    def check_new_data(**context):
        import requests

        r = requests.get(
            "http://namenode:9870/webhdfs/v1/lake/silver/financial"
            "?op=GETCONTENTSUMMARY"
        )
        summary = r.json().get("ContentSummary", {})
        file_count = summary.get("fileCount", 0)
        total_size  = summary.get("length", 0)

        print(f"📊 Silver — {file_count} fichiers | {total_size/1024:.1f} KB")

        if file_count == 0:
            raise ValueError(
                "❌ Silver est vide — DAG 1 (streaming_setup) a-t-il été déclenché ?"
            )

        # XCom : passer l'info à la tâche suivante
        context["ti"].xcom_push(key="silver_file_count", value=file_count)
        print("✅ Données Silver disponibles")

    check_new_data_task = PythonOperator(
        task_id="check_new_data",
        python_callable=check_new_data,
        provide_context=True,
    )

    # ── TASK 2 : Agréger et inspecter Gold via Trino ──────────────────────
    def aggregate_gold(**context):
        from trino.dbapi import connect

        conn = connect(
            host="trino", port=8080,
            user="airflow", catalog="hive",
        )
        cur = conn.cursor()

        # Synchronise les nouvelles partitions Silver
        try:
            cur.execute(
                "CALL system.sync_partition_metadata"
                "('lab', 'silver_financial', 'ADD')"
            )
            cur.fetchall()
            print("✅ Partitions Silver synchronisées")
        except Exception as e:
            print(f"⚠️ sync_partition_metadata : {e} — on continue")

        # Résumé Gold
        cur.execute("""
            SELECT
                symbol,
                COUNT(*)                        AS windows,
                ROUND(AVG(avg_price),    4)     AS avg_price,
                ROUND(MAX(max_price),    4)     AS all_time_high,
                ROUND(MIN(min_price),    4)     AS all_time_low,
                ROUND(AVG(price_stddev), 6)     AS avg_volatility,
                SUM(tick_count)                 AS total_ticks
            FROM hive.lab.gold_financial_1m
            GROUP BY symbol
            ORDER BY avg_volatility DESC
        """)
        rows = cur.fetchall()
        cur.close()
        conn.close()

        if not rows:
            raise ValueError("❌ Gold table est vide — Spark Gold stream actif ?")

        print(f"\n{'Symbol':<10} {'Windows':<9} {'AvgPrice':<12} "
              f"{'ATH':<12} {'ATL':<12} {'Volatility'}")
        print("-" * 65)
        for r in rows:
            print(f"{r[0]:<10} {r[1]:<9} {r[2]:<12} "
                  f"{r[3]:<12} {r[4]:<12} {r[5]}")

        print(f"\n✅ Gold OK — {len(rows)} symboles agrégés")

    aggregate_gold_task = PythonOperator(
        task_id="aggregate_gold",
        python_callable=aggregate_gold,
        provide_context=True,
    )

    # ── TASK 3 : Contrôle qualité sur Gold ────────────────────────────────
    def validate_gold():
        from trino.dbapi import connect

        conn = connect(
            host="trino", port=8080,
            user="airflow", catalog="hive",
        )
        cur = conn.cursor()

        # 1. Prix invalides
        cur.execute("""
            SELECT COUNT(*) FROM hive.lab.gold_financial_1m
            WHERE avg_price <= 0 OR tick_count = 0
        """)
        bad = cur.fetchone()[0]

        # 2. Fenêtres incomplètes (moins de 6 symboles)
        cur.execute("""
            SELECT COUNT(*) FROM (
                SELECT window_start
                FROM hive.lab.gold_financial_1m
                GROUP BY window_start
                HAVING COUNT(DISTINCT symbol) < 6
            )
        """)
        incomplete = cur.fetchone()[0]
        cur.close()
        conn.close()

        if bad > 0:
            raise ValueError(f"❌ {bad} lignes Gold avec prix <= 0")

        if incomplete > 0:
            # Warning mais pas d'échec (normal en début de stream)
            print(f"⚠️ {incomplete} fenêtres avec < 6 symboles "
                  "(normal si le stream vient de démarrer)")
        else:
            print("✅ Toutes les fenêtres ont 6 symboles")

        print("✅ Contrôle qualité Gold : OK")

    validate_gold_task = PythonOperator(
        task_id="validate_gold",
        python_callable=validate_gold,
    )

    # ── TASK 4 : Rafraîchir les datasets Superset ─────────────────────────
    def refresh_superset():
        import requests

        base = "http://superset:8088"

        # Authentification
        auth = requests.post(
            f"{base}/api/v1/security/login",
            json={"username": "admin", "password": "admin",
                  "provider": "db", "refresh": True},
        )
        if auth.status_code != 200:
            print(f"⚠️ Auth Superset échouée ({auth.status_code}) — skip")
            return

        token = auth.json()["access_token"]
        headers = {"Authorization": f"Bearer {token}"}

        # Liste des datasets
        ds_resp = requests.get(f"{base}/api/v1/dataset/", headers=headers)
        if ds_resp.status_code != 200:
            print(f"⚠️ Impossible de lister les datasets ({ds_resp.status_code})")
            return

        refreshed = 0
        for ds in ds_resp.json().get("result", []):
            ds_id   = ds["id"]
            ds_name = ds["table_name"]
            r = requests.put(
                f"{base}/api/v1/dataset/{ds_id}/refresh",
                headers=headers,
            )
            status = "✅" if r.status_code == 200 else "⚠️"
            print(f"   {status} Dataset '{ds_name}' ({ds_id}) → {r.status_code}")
            if r.status_code == 200:
                refreshed += 1

        print(f"\n✅ Superset : {refreshed} dataset(s) rafraîchi(s)")

    refresh_superset_task = PythonOperator(
        task_id="refresh_superset",
        python_callable=refresh_superset,
    )

    # ── DÉPENDANCES ────────────────────────────────────────────────────────
    (check_new_data_task
     >> aggregate_gold_task
     >> validate_gold_task
     >> refresh_superset_task)