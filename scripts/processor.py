from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, avg, row_number, concat, lit, hour
from pyspark.sql.window import Window
import sys

raw_path = sys.argv[1]
silver_path = sys.argv[2]

spark = (
    SparkSession.builder
    .appName("ProcessorSilver")
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY")  # 🔥 FIX
    .getOrCreate()
)

# LECTURE
power_df = spark.read.parquet(f"{raw_path}/power")
weather_df = spark.read.parquet(f"{raw_path}/weather")

# NETTOYAGE
power_df = power_df.dropna()

power_df = power_df.filter(col("Global_active_power").isNotNull())
power_df = power_df.filter(col("Global_active_power") != "?")
power_df = power_df.filter(col("Voltage") > 0)
power_df = power_df.filter(col("Global_intensity") > 0)

# TIMESTAMP
power_df = power_df.withColumn(
    "timestamp",
    to_timestamp(concat(col("Date"), lit(" "), col("Time")), "dd/MM/yyyy HH:mm:ss")
)

weather_df = weather_df.withColumn(
    "timestamp",
    to_timestamp(col("time"))  # 🔥 correction clé
)

#HEURE (clé du join)
power_df = power_df.withColumn("hour", hour(col("timestamp")))
weather_df = weather_df.withColumn("hour", hour(col("timestamp")))

# JOIN
df = power_df.join(weather_df, on="hour", how="inner")

print("POWER:", power_df.count())
print("WEATHER:", weather_df.count())
print("JOIN:", df.count())

# AGGREGATION
agg_df = df.groupBy("hour").agg(
    avg("Global_active_power").alias("avg_power"),
    avg("temperature_2m").alias("avg_temp")
)

# WINDOW
window_spec = Window.orderBy("hour")

agg_df = agg_df.withColumn(
    "row_number",
    row_number().over(window_spec)
)

# WRITE
agg_df.write \
    .mode("overwrite") \
    .parquet(f"{silver_path}/energy_weather")

spark.stop()