# Databricks notebook source
# Data Loading
from pyspark.sql import functions as F

flights_df = spark.table("workspace.default.silver_flights")

print("Silver Flights Records:", flights_df.count())
print("Total Columns:", len(flights_df.columns))

display(flights_df.limit(5))

# COMMAND ----------

# Calculate daily flight performance metrics

daily_flight_df = (
    flights_df
    .groupBy("FLIGHT_DATE")
    .agg(
        F.count("*").alias("total_flights"),

        F.sum(
            F.when(F.col("CANCELLED") == 0, 1).otherwise(0)
        ).alias("completed_flights"),

        F.sum(
            F.when(F.col("CANCELLED") == 1, 1).otherwise(0)
        ).alias("cancelled_flights"),

        F.sum(
            F.when(F.col("DIVERTED") == 1, 1).otherwise(0)
        ).alias("diverted_flights"),

        F.round(F.avg("DEPARTURE_DELAY"), 2)
         .alias("avg_departure_delay"),

        F.round(F.avg("ARRIVAL_DELAY"), 2)
         .alias("avg_arrival_delay"),

        F.sum(
            F.when(
                F.col("ARRIVAL_DELAY") <= 15, 1
            ).otherwise(0)
        ).alias("on_time_arrivals"),

        F.count("ARRIVAL_DELAY")
         .alias("flights_with_arrival_data")
    )
)

print("Total Daily Records:", daily_flight_df.count())

display(daily_flight_df.orderBy("FLIGHT_DATE"))

# COMMAND ----------

# DBTITLE 1,Calculate daily cancellation and on-time arrival percentages
# Calculate daily cancellation and on-time arrival percentages

daily_flight_df = (
    daily_flight_df
    .filter(F.col("FLIGHT_DATE").isNotNull())
    .withColumn(
        "cancellation_rate",
        F.round(
            F.col("cancelled_flights") /
            F.col("total_flights") * 100, 2
        )
    )
    .withColumn(
        "on_time_arrival_percentage",
        F.round(
            F.col("on_time_arrivals") /
            F.col("flights_with_arrival_data") * 100, 2
        )
    )
)

print("Valid Daily Records:", daily_flight_df.count())

display(daily_flight_df.orderBy("FLIGHT_DATE"))

# COMMAND ----------

# Validate daily flight summary

print("Total Records:", daily_flight_df.count())

print(
    "Distinct Dates:",
    daily_flight_df.select("FLIGHT_DATE").distinct().count()
)

print(
    "Null Dates:",
    daily_flight_df.filter(F.col("FLIGHT_DATE").isNull()).count()
)

print(
    "Incorrect Flight Counts:",
    daily_flight_df.filter(
        F.col("total_flights") !=
        (F.col("completed_flights") + F.col("cancelled_flights"))
    ).count()
)

print(
    "Total Flights in Daily Summary:",
    daily_flight_df.agg(F.sum("total_flights")).first()[0]
)

# COMMAND ----------

# Save daily flight summary as a Gold Delta table

daily_flight_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.gold_daily_flight_summary")

print("Gold Daily Flight Summary saved successfully!")

# COMMAND ----------

# Verify saved Gold daily flight summary

gold_daily_df = spark.table("workspace.default.gold_daily_flight_summary")

print("Gold Table Records:", gold_daily_df.count())
print("Total Columns:", len(gold_daily_df.columns))

display(gold_daily_df.orderBy("FLIGHT_DATE"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Insights — Daily Flight Summary
# MAGIC
# MAGIC 1. **Highest Flight Volume:** March 9 recorded the highest daily flight volume with 16,416 flights.
# MAGIC
# MAGIC 2. **Highest Cancellation Rate:** January 27 had the highest cancellation rate at 18.96%, with 2,817 cancelled flights.
# MAGIC
# MAGIC 3. **Lowest Cancellation Rate:** February 12 recorded the lowest cancellation rate at 0.23%, with only 37 cancelled flights.
# MAGIC
# MAGIC 4. **Highest On-Time Arrival:** January 27 recorded the highest on-time arrival percentage at 93.28%.
# MAGIC
# MAGIC 5. **Lowest On-Time Arrival:** March 15 recorded 0% on-time arrivals, but this result is based on only one flight and is not representative.
# MAGIC
# MAGIC 6. **Delay Performance:** January 4 experienced the highest average departure delay (31.54 minutes) and average arrival delay (31.94 minutes) among the regular daily records.
# MAGIC
# MAGIC 7. **Data Quality:** 25,288 records with invalid flight dates were excluded from daily aggregation. The remaining 1,023,050 flights were summarized across 71 valid dates.
# MAGIC
# MAGIC ### Overall Observation
# MAGIC
# MAGIC Daily flight performance varied considerably. January 27 had both the highest cancellation rate and the highest on-time arrival percentage, showing that these metrics should be interpreted separately. Days with very few flights should not be used for meaningful performance comparisons.