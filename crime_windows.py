
import os
import psycopg2
from psycopg2.extras import execute_values

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, floor, from_json, window
)

from spark_schema import crime_schema


# Kafka Configuration
KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = "crime_clean"


# PostgreSQL Configuration
PG_HOST = "postgres"
PG_PORT = 5432
PG_DATABASE = "bigdata"
PG_USER = "bigdata"
PG_PASSWORD = os.environ["POSTGRES_PASSWORD"]


# Create Spark Session
spark = (
    SparkSession.builder
    .appName("CrimeWindows")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# Read Clean Data from Kafka
raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)


# Convert JSON and Keep Kafka Message Timestamp
crimes = (
    raw.select(
        from_json(
            col("value").cast("string"),
            crime_schema
        ).alias("d"),
        col("timestamp").alias("kafka_time")
    )
    .select("d.*", "kafka_time")
    .filter(col("dr_no").isNotNull())
    .withColumn(
        "hour",
        floor(col("time_occ") / 100)
    )
)


# Prepare Window Aggregations
def windowed_counts(key_col, key_name):

    return (
        crimes
        .filter(key_col.isNotNull())
        .groupBy(
            window(col("kafka_time"), "1 minute"),
            key_col.alias(key_name)
        )
        .agg(
            count("*").alias("total")
        )
    )


# Three Analysis Tables
analyses = {

    "crime_by_type_window": (
        windowed_counts(
            col("crm_cd_desc"),
            "crime_type"
        ),
        "crime_type"
    ),

    "crime_by_area_window": (
        windowed_counts(
            col("area_name"),
            "area_name"
        ),
        "area_name"
    ),

    "crime_by_hour_window": (
        crimes
        .filter(col("hour").between(0, 23))
        .groupBy(
            window(col("kafka_time"), "1 minute"),
            col("hour")
        )
        .agg(
            count("*").alias("total")
        ),
        "hour"
    )
}


# Save Results into PostgreSQL using UPSERT
def save_to_postgres(table, key_name):

    def write(batch_df, batch_id):

        rows = (
            batch_df
            .select(
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
                col(key_name),
                col("total")
            )
            .collect()
        )

        if not rows:
            print(f"Batch {batch_id}: No rows for {table}")
            return

        values = [
            (
                row["window_start"],
                row["window_end"],
                row[key_name],
                row["total"]
            )
            for row in rows
        ]

        connection = psycopg2.connect(
            host=PG_HOST,
            port=PG_PORT,
            dbname=PG_DATABASE,
            user=PG_USER,
            password=PG_PASSWORD
        )

        try:

            with connection.cursor() as cursor:

                query = f"""
                    INSERT INTO {table}
                    (
                        window_start,
                        window_end,
                        {key_name},
                        total
                    )
                    VALUES %s

                    ON CONFLICT
                    (
                        window_start,
                        window_end,
                        {key_name}
                    )

                    DO UPDATE SET
                        total = EXCLUDED.total
                """

                execute_values(
                    cursor,
                    query,
                    values
                )

            connection.commit()

            print(
                f"Batch {batch_id}: "
                f"Saved {len(values)} rows into {table}"
            )

        except Exception:
            connection.rollback()
            raise

        finally:
            connection.close()

    return write


# Start Streaming Queries
queries = []

for table, (df, key_name) in analyses.items():

    query = (
        df.writeStream
        .outputMode("complete")
        .foreachBatch(
            save_to_postgres(table, key_name)
        )
        .option(
            "checkpointLocation",
            f"/tmp/ckpt/{table}"
        )
        .trigger(availableNow=True)
        .start()
    )

    queries.append(query)


# Wait for All Queries
for query in queries:
    query.awaitTermination()


spark.stop()
