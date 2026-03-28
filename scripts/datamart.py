from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, when
import sys

silver_path = sys.argv[1]

spark = (
    SparkSession.builder
    .appName("Datamart")
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
    .getOrCreate()
)

# Lire Silver
df = spark.read.parquet(f"{silver_path}/energy_weather")

# TABLE 1 : HOURLY
dm_hourly = df.select("hour", "avg_power", "avg_temp")

# TABLE 2 : DAILY (fix)
dm_daily = df.groupBy().agg(
    avg("avg_power").alias("avg_power_day"),
    avg("avg_temp").alias("avg_temp_day")
)

# TABLE 3 : TEMP RANGE
dm_temp = df.withColumn(
    "temp_range",
    when(col("avg_temp") < 5, "<5")
    .when(col("avg_temp") < 10, "5-10")
    .when(col("avg_temp") < 15, "10-15")
    .when(col("avg_temp") < 20, "15-20")
    .otherwise("20+")
).groupBy("temp_range").agg(
    avg("avg_power").alias("avg_power"),
)

# WRITE TO POSTGRES
url = "jdbc:postgresql://postgres:5432/energydb"

properties = {
    "user": "energy_user",
    "password": "energy_pwd",
    "driver": "org.postgresql.Driver"
}

dm_hourly.write.mode("overwrite").jdbc(url, "dm_energy_hourly", properties=properties)
dm_daily.write.mode("overwrite").jdbc(url, "dm_energy_daily", properties=properties)
dm_temp.write.mode("overwrite").jdbc(url, "dm_temperature_range", properties=properties)

spark.stop()