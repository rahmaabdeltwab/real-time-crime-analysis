import csv, json, os, time
from confluent_kafka import Producer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")   # عنوان Kafka جوه Docker
TOPIC = os.getenv("TOPIC", "crime_events")                # اسم الـ topic
CSV_PATH = os.getenv("CSV_PATH", "/data/Crime_Data_20000.csv")
DELAY = float(os.getenv("DELAY", "0.01"))                 # ثواني بين كل رسالة

# أسماء الأعمدة الجديدة (بدون مسافات عشان Spark و Postgres)
RENAME = {
    "DR_NO": "dr_no", "Date Rptd": "date_rptd", "DATE OCC": "date_occ",
    "TIME OCC": "time_occ", "AREA": "area", "AREA NAME": "area_name",
    "Rpt Dist No": "rpt_dist_no", "Part 1-2": "part_1_2",
    "Crm Cd": "crm_cd", "Crm Cd Desc": "crm_cd_desc", "Mocodes": "mocodes",
    "Vict Age": "vict_age", "Vict Sex": "vict_sex", "Vict Descent": "vict_descent",
    "Premis Cd": "premis_cd", "Premis Desc": "premis_desc",
    "Weapon Used Cd": "weapon_used_cd", "Weapon Desc": "weapon_desc",
    "Status": "status", "Status Desc": "status_desc",
    "Crm Cd 1": "crm_cd_1", "Crm Cd 2": "crm_cd_2",
    "Crm Cd 3": "crm_cd_3", "Crm Cd 4": "crm_cd_4",
    "LOCATION": "location", "Cross Street": "cross_street",
    "LAT": "lat", "LON": "lon",
}
INT_COLS = {"dr_no", "time_occ", "area", "rpt_dist_no", "part_1_2", "crm_cd",
            "vict_age", "premis_cd", "weapon_used_cd",
            "crm_cd_1", "crm_cd_2", "crm_cd_3", "crm_cd_4"}
FLOAT_COLS = {"lat", "lon"}


def convert(col, value):
    """الفاضي يبقى None، والأرقام تبقى أرقام، والباقي نص"""
    value = value.strip() if value else ""
    if value == "":
        return None
    if col in INT_COLS:
        return int(float(value))
    if col in FLOAT_COLS:
        return float(value)
    if col == "location":
        return " ".join(value.split())   # نشيل المسافات الزيادة
    return value                         # mocodes تفضل نص (فيها أصفار في الأول)


def read_records(path):
    with open(path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            yield {RENAME[k]: convert(RENAME[k], v) for k, v in row.items()}


def main():
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all", "linger.ms": 50})

    def on_delivery(err, msg):
        if err:
            print(f"Delivery failed: {err}", flush=True)

    sent = 0
    for record in read_records(CSV_PATH):
        producer.produce(TOPIC,
                         key=record["area_name"],     # نفس المنطقة → نفس الـ partition
                         value=json.dumps(record),
                         callback=on_delivery)
        producer.poll(0)
        sent += 1
        if sent % 2000 == 0:
            print(f"Sent {sent} rows", flush=True)
        time.sleep(DELAY)

    producer.flush()
    print(f"Done. Sent {sent} rows.", flush=True)


if __name__ == "__main__":
    main()
