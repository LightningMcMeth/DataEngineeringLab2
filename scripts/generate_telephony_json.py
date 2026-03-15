import json
from pathlib import Path
from db_config import db_config
import random
import mysql.connector

data_dir = Path("data/telephony")

descriptions = [
"Customer asked about billing discrepancy and received clarification.",
"Caller reported login issue and was guided through password reset.",
"Support agent handled service outage complaint and logged escalation.",
"Monky Monky Monky Monky Monky Monky Monky Monky Monky Monky Monky Monky Monky Monky",
"Customer requested account update and identity was verified.",
"The 5th generation of Pokemon games is superior to the other generations (especially 3D ones)",
"Caller followed up on previous issue and received status update.",
"Agent answered product usage question and provided troubleshooting steps.",
"Customer inquired about the legality of selling leaded gas in a densely populated urban area.",
"Support agent was geeked out. I mean he was OUT OF IT. COMPLETELY. YEAH, I KNOW. CRAZY.",
"Uhhh, McDonald's, right? Let me get uuuuh... mmmmm... lemme uuuhmmmmmmmm... uuuuh... tripple chebsburgr"
]


def main():
    random.seed()
    data_dir.mkdir(parents=True, exist_ok=True)

    conn = mysql.connector.connect(**db_config)
    cursor = conn.cursor()

    cursor.execute("SELECT call_id FROM calls ORDER BY call_id")

    rows = cursor.fetchall()
    call_ids = []
    for row in rows:
        call_ids.append(row[0])

    num_files_created = 0

    for call_id in call_ids:
        file_path = data_dir / f"call_{call_id}.json"

        if file_path.exists():
            continue

        record = {"call_id": call_id, "duration_sec": random.randint(30, 1800), "short_description": random.choice(descriptions)}

        with open(file_path, "w", encoding="utf-8") as file:
            json.dump(record, file, ensure_ascii=False, indent=2)

        num_files_created += 1

    print(f"Created {num_files_created} new telephony JSON files.")

    cursor.close()
    conn.close()


if __name__ == "__main__":
    main()