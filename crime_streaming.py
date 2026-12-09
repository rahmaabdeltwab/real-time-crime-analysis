from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import (StructType, StructField, StringType,
                               IntegerType, LongType, DoubleType)

# الـ Schema: نفس بتاعة الفريق + عمود hour_occ اللي NiFi بيضيفه
crime_schema = StructType([
    StructField("dr_no", LongType()),
    StructField("date_rptd", StringType()),
    StructField("date_occ", StringType()),
    StructField("time_occ", IntegerType()),
    StructField("hour_occ", IntegerType()),
    StructField("area", IntegerType()),
    StructField("area_name", StringType()),
    StructField("rpt_dist_no", IntegerType()),
    StructField("part_1_2", IntegerType()),
    StructField("crm_cd", IntegerType()),
    StructField("crm_cd_desc", StringType()),
    StructField("mocodes", StringType()),
    StructField("vict_age", IntegerType()),
    StructField("vict_sex", StringType()),
    StructField("vict_descent", StringType()),
    StructField("premis_cd", IntegerType()),
    StructField("premis_desc", StringType()),
    StructField("weapon_used_cd", IntegerType()),
    StructField("weapon_desc", StringType()),
    StructField("status", StringType()),
    StructField("status_desc", StringType()),
    StructField("crm_cd_1", IntegerType()),
    StructField("crm_cd_2", IntegerType()),
    StructField("crm_cd_3", IntegerType()),
    StructField("crm_cd_4", IntegerType()),
    StructField("location", StringType()),
    StructField("cross_street", StringType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
])

spark = SparkSession.builder.appName("CrimeStreaming").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# 1) اقرا من Kafka
raw = (spark.readStream
       .format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "crime_clean")
       .option("startingOffsets", "earliest")
       .load())

# 2) فك الـ JSON لأعمدة بالـ Schema
crimes = (raw
          .select(from_json(col("value").cast("string"), crime_schema).alias("d"),
                  col("timestamp").alias("kafka_time"))
          .select("d.*", "kafka_time"))

# 3) اعرض النتيجة (تجريبي)
query = (crimes.select("dr_no", "crm_cd_desc", "area_name", "hour_occ",
                       "vict_age", "vict_sex", "kafka_time")
         .writeStream
         .format("console")
         .outputMode("append")
         .option("truncate", "false")
         .trigger(availableNow=True)
         .start())
query.awaitTermination()