from pathlib import Path
import duckdb

duckdb_path = Path("duckdb/analytics.duckdb")
sql_file = Path("sql/create_tables_duckdb.sql")


def main():
    duckdb_path.parent.mkdir(parents = True, exist_ok=True)

    sql = sql_file.read_text(encoding= "utf-8")

    conn = duckdb.connect(str(duckdb_path))
    conn.execute(sql)
    conn.close()

    print(f"duck db successfully initialized --> {duckdb_path}")


if __name__ == "__main__":
    main()