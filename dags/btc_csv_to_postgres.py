
from datetime import timedelta
import csv
import os

import pendulum
from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


CSV_PATH = "/usr/local/airflow/include/BTC-USD.csv"


@dag(
    dag_id="btc_csv_to_postgres",
    description="Memuat data BTC-USD dari CSV ke PostgreSQL",
    schedule="0 * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    default_args={
        "owner": "airflow",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["bitcoin", "postgres"],
)
def btc_csv_to_postgres():

    @task
    def load_btc_data():
        if not os.path.exists(CSV_PATH):
            raise FileNotFoundError(
                f"File CSV tidak ditemukan: {CSV_PATH}"
            )

        rows = []

        with open(
            CSV_PATH,
            mode="r",
            encoding="utf-8-sig",
            newline=""
        ) as file:
            reader = csv.DictReader(file)

            for row in reader:
                rows.append((
                    row["Date"][:10],
                    row["Open"] or None,
                    row["High"] or None,
                    row["Low"] or None,
                    row["Close"] or None,
                    row["Volume"] or None,
                ))

        if not rows:
            print("CSV tidak berisi data.")
            return

        insert_sql = """
            INSERT INTO btc_prices
                (date, open, high, low, close, volume)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (date) DO UPDATE SET
                open = EXCLUDED.open,
                high = EXCLUDED.high,
                low = EXCLUDED.low,
                close = EXCLUDED.close,
                volume = EXCLUDED.volume;
        """

        hook = PostgresHook(postgres_conn_id="btc_postgres")
        conn = hook.get_conn()

        try:
            with conn.cursor() as cursor:
                cursor.executemany(insert_sql, rows)

            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

        print(f"Berhasil memproses {len(rows)} baris dari CSV.")

    load_btc_data()


btc_csv_to_postgres()
