from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Test1").getOrCreate()

data = [("THEFT",), ("THEFT",), ("BATTERY",)]
df = spark.createDataFrame(data, ["crime_type"])

df.groupBy("crime_type").count().show()