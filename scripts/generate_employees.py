import mysql.connector
from datetime import date
from db_config import db_config
import random

first_names = [
"John", "Jane", "Michael", "Emily", "David", "Sarah", "Daniel", "Olivia",
"James", "Sophia", "Andrew", "Emma", "Matthew", "Charlotte", "Joseph", "Mia",
"Samuel", "Amelia", "Benjamin", "Isabella", "Lucas", "Evelyn", "Henry", "Abigail",
"Alexander", "Ella", "Sebastian", "Avery", "Jack", "Scarlett"
]
last_names = [
"Smith", "Johnson", "Brown", "Taylor", "Anderson", "Thomas", "Jackson", "White",
"Harris", "Martin", "Thompson", "Garcia", "Martinez", "Robinson", "Clark"]
teams = ["Billing", "Technical Support", "Retention", "General Support"]
roles = ["Agent", "Senior Agent", "QA Specialist", "Team Lead"]


def random_hire_date():
    year = random.randint(2019, 2025)
    month = random.randint(1, 12)
    day = random.randint(1, 28)
    
    return date(year, month, day)


def main():
    random.seed(132)

    conn = mysql.connector.connect(**db_config)
    cursor = conn.cursor()

    employees = []
    for employee_id in range(1, 51):
        full_name = f"{random.choice(first_names)} {random.choice(last_names)}"
        team = random.choice(teams)
        role = random.choice(roles)
        hire_date = random_hire_date()
        employees.append((employee_id, full_name, team, role, hire_date))

    query = """
    INSERT INTO employees (employee_id, full_name, team, role, hire_date)
    VALUES (%s, %s, %s, %s, %s)
    ON DUPLICATE KEY UPDATE
    full_name = VALUES(full_name),
    team = VALUES(team),
    role = VALUES(role),
    hire_date = VALUES(hire_date)
    """

    cursor.executemany(query, employees)
    conn.commit()

    print(f"inserted/updated {cursor.rowcount} employee rows.")

    cursor.close()
    conn.close()


if __name__ == "__main__":
    main()