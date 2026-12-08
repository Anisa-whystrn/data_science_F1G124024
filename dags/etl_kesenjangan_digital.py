
from datetime import timedelta
import json
import os

import pendulum
from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


DATA_DIR = "/usr/local/airflow/include"
CONN_ID = "warehouse_db"


@dag(
    dag_id="etl_kesenjangan_digital",
    description="ETL data kesenjangan digital dan pendidikan dari BPS",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Makassar"),
    catchup=False,
    default_args={
        "owner": "airflow",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["bps", "etl", "pendidikan", "digital"],
)
def etl_kesenjangan_digital():

    @task
    def load_data():

        # 1. Membaca ketiga file JSON
        files = {
            "internet": "internet_2015_2025.json",
            "komputer": "komputer_2015_2025.json",
            "rls": "rls_2015_2025.json",
        }

        datasets = {}

        for key, filename in files.items():
            path = os.path.join(DATA_DIR, filename)

            if not os.path.exists(path):
                raise FileNotFoundError(f"File tidak ditemukan: {path}")

            with open(path, encoding="utf-8") as f:
                content = json.load(f)

            if content.get("status") != "OK":
                raise ValueError(f"Status dataset {filename} tidak OK")

            datasets[key] = content["data"]

        internet = datasets["internet"]
        komputer = datasets["komputer"]
        rls = datasets["rls"]

        # 2. Validasi data dan duplikasi
        def validate(rows, keys, filename):
            if not rows:
                raise ValueError(f"Dataset {filename} kosong")

            unique_keys = [
                tuple(row[k] for k in keys)
                for row in rows
            ]

            if len(unique_keys) != len(set(unique_keys)):
                raise ValueError(f"Ditemukan duplikasi pada {filename}")

        validate(
            internet,
            ["provinsi_id", "tahun", "klasifikasi_id"],
            files["internet"],
        )

        validate(
            komputer,
            ["provinsi_id", "tahun", "klasifikasi_id"],
            files["komputer"],
        )

        validate(
            rls,
            ["provinsi_id", "tahun"],
            files["rls"],
        )

        # 3. Mengumpulkan data wilayah
        wilayah = {}

        for rows in [internet, komputer, rls]:
            for row in rows:
                wilayah[row["provinsi_id"]] = row["provinsi"]

        # 4. Membuat koneksi PostgreSQL
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        conn = hook.get_conn()

        try:
            with conn.cursor() as cursor:
		                # 4a. LOAD DATA MENTAH KE TABEL RAW

                # Mengosongkan tabel raw sebelum memuat snapshot terbaru
                cursor.execute("""
                    TRUNCATE TABLE
                        raw_internet,
                        raw_komputer,
                        raw_rls
                    RESTART IDENTITY;
                """)

                # Memuat data mentah internet
                cursor.executemany("""
                    INSERT INTO raw_internet (raw_data, nama_file)
                    VALUES (%s::jsonb, %s);
                """, [
                    (json.dumps(row, ensure_ascii=False), files["internet"])
                    for row in internet
                ])

                # Memuat data mentah komputer
                cursor.executemany("""
                    INSERT INTO raw_komputer (raw_data, nama_file)
                    VALUES (%s::jsonb, %s);
                """, [
                    (json.dumps(row, ensure_ascii=False), files["komputer"])
                    for row in komputer
                ])

                # Memuat data mentah RLS
                cursor.executemany("""
                    INSERT INTO raw_rls (raw_data, nama_file)
                    VALUES (%s::jsonb, %s);
                """, [
                    (json.dumps(row, ensure_ascii=False), files["rls"])
                    for row in rls
                ])

                print("DATA RAW BERHASIL DIMUAT")
                print("Raw internet:", len(internet))
                print("Raw komputer:", len(komputer))
                print("Raw RLS:", len(rls))
		                # 4b. TRANSFORM DATA RAW MENJADI DATA CLEAN

                # Mengambil data raw internet dari PostgreSQL
                cursor.execute("""
                    SELECT raw_data
                    FROM raw_internet;
                """)
                raw_internet_rows = cursor.fetchall()

                clean_internet_rows = [
                    (
                        int(row["provinsi_id"]),
                        row["provinsi"],
                        int(row["tahun"]),
                        int(row["klasifikasi_id"]),
                        row["klasifikasi_daerah"],
                        float(row["persen"]) if row["persen"] is not None else None
                    )
                    for (raw_data,) in raw_internet_rows
                    for row in [raw_data]
                ]

                cursor.executemany("""
                    INSERT INTO clean_internet (
                        provinsi_id, provinsi, tahun,
                        klasifikasi_id, klasifikasi_daerah, persen
                    )
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (provinsi_id, tahun, klasifikasi_id)
                    DO UPDATE SET
                        provinsi = EXCLUDED.provinsi,
                        klasifikasi_daerah = EXCLUDED.klasifikasi_daerah,
                        persen = EXCLUDED.persen;
                """, clean_internet_rows)

                # Mengambil data raw komputer
                cursor.execute("""
                    SELECT raw_data
                    FROM raw_komputer;
                """)
                raw_komputer_rows = cursor.fetchall()

                clean_komputer_rows = [
                    (
                        int(row["provinsi_id"]),
                        row["provinsi"],
                        int(row["tahun"]),
                        int(row["klasifikasi_id"]),
                        row["klasifikasi_daerah"],
                        float(row["persen"]) if row["persen"] is not None else None
                    )
                    for (raw_data,) in raw_komputer_rows
                    for row in [raw_data]
                ]

                cursor.executemany("""
                    INSERT INTO clean_komputer (
                        provinsi_id, provinsi, tahun,
                        klasifikasi_id, klasifikasi_daerah, persen
                    )
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (provinsi_id, tahun, klasifikasi_id)
                    DO UPDATE SET
                        provinsi = EXCLUDED.provinsi,
                        klasifikasi_daerah = EXCLUDED.klasifikasi_daerah,
                        persen = EXCLUDED.persen;
                """, clean_komputer_rows)

                # Mengambil data raw RLS
                cursor.execute("""
                    SELECT raw_data
                    FROM raw_rls;
                """)
                raw_rls_rows = cursor.fetchall()

                clean_rls_rows = [
                    (
                        int(row["provinsi_id"]),
                        row["provinsi"],
                        int(row["tahun"]),
                        float(row["rls"]) if row["rls"] is not None else None
                    )
                    for (raw_data,) in raw_rls_rows
                    for row in [raw_data]
                ]

                cursor.executemany("""
                    INSERT INTO clean_rls (
                        provinsi_id, provinsi, tahun, rls
                    )
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (provinsi_id, tahun)
                    DO UPDATE SET
                        provinsi = EXCLUDED.provinsi,
                        rls = EXCLUDED.rls;
                """, clean_rls_rows)

                print("DATA CLEAN BERHASIL DIPROSES")
                print("Clean internet:", len(clean_internet_rows))
                print("Clean komputer:", len(clean_komputer_rows))
                print("Clean RLS:", len(clean_rls_rows))
                # 5. Membuat tabel dimensi wilayah
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS dim_wilayah (
                        provinsi_id INTEGER PRIMARY KEY,
                        nama_wilayah VARCHAR(100) NOT NULL,
                        jenis_wilayah VARCHAR(20) NOT NULL
                    );
                """)

                # 6. Membuat tabel akses internet
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS akses_internet_rt (
                        id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                        provinsi_id INTEGER NOT NULL
                            REFERENCES dim_wilayah(provinsi_id),
                        tahun INTEGER NOT NULL,
                        klasifikasi_id INTEGER NOT NULL,
                        klasifikasi_daerah VARCHAR(50) NOT NULL,
                        persen NUMERIC(5,2),
                        UNIQUE (provinsi_id, tahun, klasifikasi_id)
                    );
                """)

                # 7. Membuat tabel kepemilikan komputer
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS kepemilikan_komputer_rt (
                        id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                        provinsi_id INTEGER NOT NULL
                            REFERENCES dim_wilayah(provinsi_id),
                        tahun INTEGER NOT NULL,
                        klasifikasi_id INTEGER NOT NULL,
                        klasifikasi_daerah VARCHAR(50) NOT NULL,
                        persen NUMERIC(5,2),
                        UNIQUE (provinsi_id, tahun, klasifikasi_id)
                    );
                """)

                # 8. Membuat tabel rata-rata lama sekolah
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS rata_lama_sekolah (
                        id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                        provinsi_id INTEGER NOT NULL
                            REFERENCES dim_wilayah(provinsi_id),
                        tahun INTEGER NOT NULL,
                        rls NUMERIC(5,2),
                        UNIQUE (provinsi_id, tahun)
                    );
                """)

                # 9. Memasukkan dimensi wilayah
                wilayah_rows = [
                    (
                        pid,
                        nama,
                        "NASIONAL" if pid == 9999 else "PROVINSI"
                    )
                    for pid, nama in wilayah.items()
                ]

                cursor.executemany("""
                    INSERT INTO dim_wilayah
                        (provinsi_id, nama_wilayah, jenis_wilayah)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (provinsi_id) DO UPDATE SET
                        nama_wilayah = EXCLUDED.nama_wilayah,
                        jenis_wilayah = EXCLUDED.jenis_wilayah;
                """, wilayah_rows)

                # 10. Memasukkan data akses internet
                internet_rows = [
                    (
                        x["provinsi_id"],
                        x["tahun"],
                        x["klasifikasi_id"],
                        x["klasifikasi_daerah"],
                        x["persen"],
                    )
                    for x in internet
                ]

                cursor.executemany("""
                    INSERT INTO akses_internet_rt
                        (provinsi_id, tahun, klasifikasi_id,
                         klasifikasi_daerah, persen)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT
                        (provinsi_id, tahun, klasifikasi_id)
                    DO UPDATE SET
                        klasifikasi_daerah = EXCLUDED.klasifikasi_daerah,
                        persen = EXCLUDED.persen;
                """, internet_rows)

                # 11. Memasukkan data komputer
                komputer_rows = [
                    (
                        x["provinsi_id"],
                        x["tahun"],
                        x["klasifikasi_id"],
                        x["klasifikasi_daerah"],
                        x["persen"],
                    )
                    for x in komputer
                ]

                cursor.executemany("""
                    INSERT INTO kepemilikan_komputer_rt
                        (provinsi_id, tahun, klasifikasi_id,
                         klasifikasi_daerah, persen)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT
                        (provinsi_id, tahun, klasifikasi_id)
                    DO UPDATE SET
                        klasifikasi_daerah = EXCLUDED.klasifikasi_daerah,
                        persen = EXCLUDED.persen;
                """, komputer_rows)

                # 12. Memasukkan data RLS
                rls_rows = [
                    (
                        x["provinsi_id"],
                        x["tahun"],
                        x["rls"],
                    )
                    for x in rls
                ]

                cursor.executemany("""
                    INSERT INTO rata_lama_sekolah
                        (provinsi_id, tahun, rls)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (provinsi_id, tahun)
                    DO UPDATE SET
                        rls = EXCLUDED.rls;
                """, rls_rows)
		                # 13. JOIN DATA CLEAN KE TABEL FACT

                # Mengosongkan tabel fact untuk snapshot terbaru
                cursor.execute("""
                    TRUNCATE TABLE fact_kesenjangan_digital;
                """)

                # Menggabungkan data internet, komputer, dan RLS
                cursor.execute("""
                    INSERT INTO fact_kesenjangan_digital (
                        provinsi_id,
                        nama_wilayah,
                        tahun,
                        akses_internet,
                        kepemilikan_komputer,
                        rata_lama_sekolah
                    )
                    SELECT
                        i.provinsi_id,
                        i.provinsi,
                        i.tahun,
                        i.persen,
                        k.persen,
                        r.rls
                    FROM clean_internet i
                    LEFT JOIN clean_komputer k
                        ON i.provinsi_id = k.provinsi_id
                        AND i.tahun = k.tahun
                        AND i.klasifikasi_id = k.klasifikasi_id
                    LEFT JOIN clean_rls r
                        ON i.provinsi_id = r.provinsi_id
                        AND i.tahun = r.tahun
                    WHERE i.klasifikasi_id = 191
                    AND i.provinsi_id <> 9999;
                """)

                print("DATA FACT BERHASIL DIBUAT")
                print(
                    "Jumlah data fact:",
                    cursor.rowcount
                )

            conn.commit()

            conn.commit()

        except Exception:
            conn.rollback()
            raise

        finally:
            conn.close()

        print("ETL BERHASIL")
        print("Wilayah:", len(wilayah_rows))
        print("Akses internet:", len(internet_rows))
        print("Kepemilikan komputer:", len(komputer_rows))
        print("Rata-rata lama sekolah:", len(rls_rows))

    load_data()


etl_kesenjangan_digital()
