from pyspark.sql import SparkSession
from pyspark.sql.functions import lit
from datetime import datetime
import sys

power_input = sys.argv[1]
weather_input = sys.argv[2]
raw_output = sys.argv[3]

# Spark
spark = (
    SparkSession.builder
    .appName("FeederSimple")
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
    .getOrCreate()
)

now = datetime.now()
year = now.strftime("%Y")
month = now.strftime("%m")
day = now.strftime("%d")

# POWER
power_df = (
    spark.read
    .option("header", "true")
    .option("delimiter", ";")
    .csv(f"file://{power_input}")
)

power_df = (
    power_df
    .withColumn("year", lit(year))
    .withColumn("month", lit(month))
    .withColumn("day", lit(day))
)

power_df.write \
    .mode("append") \
    .partitionBy("year", "month", "day") \
    .parquet(f"{raw_output}/power")

# ======================
# WEATHER
# ======================
weather_df = (
    spark.read
    .option("header", "true")
    .csv(f"file://{weather_input}")
)

weather_df = (
    weather_df
    .withColumn("year", lit(year))
    .withColumn("month", lit(month))
    .withColumn("day", lit(day))
)

weather_df.write \
    .mode("append") \
    .partitionBy("year", "month", "day") \
    .parquet(f"{raw_output}/weather")

spark.stop()