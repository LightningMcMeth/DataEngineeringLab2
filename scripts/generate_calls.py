import random
from datetime import datetime, timedelta
from db_config import db_config
import mysql.connector


DIRECTIONS = ["inbound", "outbound"]
STATUSES = ["completed", "missed", "failed"]


def main():
    random.seed()

    conn = mysql.connector.connect(**db_config)
    cursor = conn.cursor()

    cursor.execute("SELECT employee_id FROM employees ORDER BY employee_id")
    employee_rows = cursor.fetchall()
    employee_ids = []
    for row in employee_rows:
        if row is None:
            continue

        value = row[0]
        if value is None:
            continue

        employee_ids.append(int(value))

    if not employee_ids:
        raise ValueError("No employees found in employees table. Run generate_employees.py first.")

    cursor.execute("SELECT COALESCE(MAX(call_id), 0) FROM calls")
    row = cursor.fetchone()
    max_call_id = 0
    if row is not None:
        value = row[0]

        if row[0] is not None:
            max_call_id = int(value)

    new_calls_count = 20
    next_call_id = max_call_id + 1

    now = datetime.now()
    calls: list[tuple[int, int, datetime, str, str, str]] = []

    for i in range(new_calls_count):
        call_id = next_call_id + i
        employee_id = random.choice(employee_ids)
        call_time = now - timedelta(minutes=random.randint(0, 180))
        phone = f"+380{random.randint(500000000, 999999999)}"
        direction = random.choice(DIRECTIONS)
        status = random.choice(STATUSES)

        calls.append((call_id, employee_id, call_time, phone, direction, status))

    query = """
        INSERT INTO calls (call_id, employee_id, call_time, phone, direction, status)
        VALUES (%s, %s, %s, %s, %s, %s)
    """

    cursor.executemany(query, calls)
    conn.commit()

    print(f"Inserted {len(calls)} new calls")
    if calls:
        print(f"Call IDs insterted --> {calls[0][0]} -- {calls[-1][0]}")

    cursor.close()
    conn.close()


if __name__ == "__main__":
    main()