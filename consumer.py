import json, os
from datetime import datetime
from confluent_kafka import Consumer
import psycopg2
from psycopg2.extras import execute_values

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("TOPIC", "crime_events")

# الأعمدة بالترتيب (نفس schema.json)
COLUMNS = {
    "dr_no": "BIGINT PRIMARY KEY", "date_rptd": "TIMESTAMP", "date_occ": "TIMESTAMP",
    "time_occ": "INTEGER", "area": "INTEGER", "area_name": "TEXT",
    "rpt_dist_no": "INTEGER", "part_1_2": "INTEGER", "crm_cd": "INTEGER",
    "crm_cd_desc": "TEXT", "mocodes": "TEXT", "vict_age": "INTEGER",
    "vict_sex": "TEXT", "vict_descent": "TEXT", "premis_cd": "INTEGER",
    "premis_desc": "TEXT", "weapon_used_cd": "INTEGER", "weapon_desc": "TEXT",
    "status": "TEXT", "status_desc": "TEXT", "crm_cd_1": "INTEGER",
    "crm_cd_2": "INTEGER", "crm_cd_3": "INTEGER", "crm_cd_4": "INTEGER",
    "location": "TEXT", "cross_street": "TEXT",
    "lat": "DOUBLE PRECISION", "lon": "DOUBLE PRECISION",
}
NAMES = list(COLUMNS)


def parse_date(s):
    # مثال: 2021 Apr 11 12:00:00 AM
    return datetime.strptime(s, "%Y %b %d %I:%M:%S %p") if s else None


def to_row(rec):
    rec["date_rptd"] = parse_date(rec.get("date_rptd"))
    rec["date_occ"] = parse_date(rec.get("date_occ"))
    return tuple(rec.get(c) for c in NAMES)


db = psycopg2.connect(host=os.getenv("PG_HOST", "postgres"), dbname="bigdata",
                      user="bigdata", password=os.environ["POSTGRES_PASSWORD"])
cur = db.cursor()
cur.execute("CREATE TABLE IF NOT EXISTS crime_events (%s)" %
            ", ".join(f"{n} {t}" for n, t in COLUMNS.items()))
db.commit()

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": "crime-consumer",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
consumer.subscribe([TOPIC])

INSERT = (f"INSERT INTO crime_events ({', '.join(NAMES)}) VALUES %s "
          "ON CONFLICT (dr_no) DO NOTHING")

total = 0
print("Waiting for messages...", flush=True)
while True:
    msgs = consumer.consume(num_messages=500, timeout=2.0)
    rows = []
    for m in msgs:
        if m.error():
            print("Kafka error:", m.error(), flush=True)
            continue
        rec = json.loads(m.value())
        print(f"[partition {m.partition()} | offset {m.offset()}] "
              f"DR_NO={rec['dr_no']} | {rec['area_name']} | {rec['crm_cd_desc']} | {rec['date_occ']}",
              flush=True)
        rows.append(to_row(rec))
    if rows:
        execute_values(cur, INSERT, rows)
        db.commit()
        consumer.commit()
        total += len(rows)
        print(f"Saved {total} rows", flush=True)
