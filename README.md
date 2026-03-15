# Hourly support call enrichment pipeline🤙🤙🤘

This project implements an **Apache Airflow DAG** that runs hourly and incrementally processes support call data.

The pipeline:

1. reads new calls from **MySQL**
2. enriches them with telephony metadata from **JSON files**
3. loads the final enriched dataset into **DuckDB**

---

## Project structure

```text
dags/
  support_call_enrichment_dag.py

scripts/
  db_config.py
  init_duckdb.py
  generate_employees.py
  generate_calls.py
  generate_telephony_json.py

sql/
  create_tables.sql
  create_tables_duckdb.sql

data/telephony/
  generated JSON files

duckdb/
  analytics.duckdb`
```

## Requirements


Make sure you have installed:

```code
Docker desktop
Python 3.12+
pip
```

## How to run
NOTE: this is a guide on how to run the project on Windows.
Thanks to the power of AI, you can easily query an AI for substitute commands for MacOS/Linux :)

Run commands from project root.

### 1. Install python requirements
```
pip install -r requirements.txt
```

### 2. Start Airflow and MySQL
```
docker compose down -v
docker compose up airflow-init
docker compose up -d
```

### 3. Create MySQL tables
```
Get-Content sql/create_tables.sql | docker compose exec -T mysql mysql -u*sql_user* -p*sql_user_pass* support_db
```
And check if the tables were created:
```
docker compose exec mysql mysql -u*sql_user* -p*sql_user_pass* -D support_db -e "SHOW TABLES;"
```
You should see tables `employees` and `calls`

### 4. Initialize DuckDB
```
python scripts/init_duckdb.py
```
This creates tables that are needed to use DuckDB in the project

### 5. Generate more stuff
```
python scripts/generate_employees.py

python scripts/generate_calls.py

python scripts/generate_telephony_json.py
```

### 6. Verify data
```
docker compose exec mysql mysql -u*sql_user* -p*sql_user_pass* -D support_db -e "SELECT COUNT(*) AS employee_count FROM employees;"

docker compose exec mysql mysql -u*sql_user* -p*sql_user_pass* -D support_db -e "SELECT COUNT(*) AS call_count FROM calls;"

Get-ChildItem data/telephony
```

### 7. Create Airflow MySQL connection
```
docker compose exec airflow-webserver airflow connections add mysql_support_db --conn-type mysql --conn-host mysql --conn-login *sql_user* --conn-password *sql_user_pass* --conn-schema support_db --conn-port 3306
```
And verify the connection
```
docker compose exec airflow-webserver airflow connections get mysql_support_db
```

### 8. Log into Airflow
Open Airflow in your browser of choice:
```
http://localhost:8080
```
Use your credentials (see end of guide. You define these creds yourself)

### 9. Run the DAG
In the Airflow UI:
- open the DAG list
- find support_call_enrichment_dag
- trigger a manual run

The DAG contains 3 tasks:
- ```detect_new_calls```
- ```load_telephony_details```
- ```transform_and_load_duckdb```

### 10. Verify DuckDB output
```
python -c "import duckdb; conn=duckdb.connect('duckdb/analytics.duckdb'); print(conn.execute('SELECT COUNT(*) FROM support_call_enriched').fetchall()); print(conn.execute('SELECT * FROM pipeline_metadata').fetchall())"

python -c "import duckdb; conn=duckdb.connect('duckdb/analytics.duckdb'); cur=conn.execute('SELECT * FROM support_call_enriched ORDER BY call_id LIMIT 10'); print([d[0] for d in cur.description]); print(cur.fetchall())"
```

### -. Create `.env` file with the following variables:

```
AIRFLOW_UID=50000

AIRFLOW_USERNAME=
AIRFLOW_PASSWORD=

MYSQL_DATABASE=
MYSQL_USER=
MYSQL_PASSWORD=
MYSQL_ROOT_PASSWORD=
```