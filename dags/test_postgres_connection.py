
from datetime import datetime

from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


@dag(
    dag_id="test_postgres_connection",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["database", "testing"],
)
def test_postgres_connection():

    @task
    def cek_database():
        hook = PostgresHook(
            postgres_conn_id="warehouse_db"
        )

        hasil = hook.get_first(
            "SELECT current_database(), current_user;"
        )

        print(f"Database: {hasil[0]}")
        print(f"User: {hasil[1]}")

    cek_database()


test_postgres_connection()
