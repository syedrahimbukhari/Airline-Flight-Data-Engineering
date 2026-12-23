# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Layer - Airport Performance
# MAGIC
# MAGIC ## Objective
# MAGIC
# MAGIC This notebook analyzes airport-wise flight performance using
# MAGIC the Silver Flights and Silver Airports tables.
# MAGIC
# MAGIC ## Business Goals
# MAGIC
# MAGIC - Analyze flight traffic at each airport.
# MAGIC - Calculate completed, cancelled, and diverted flights.
# MAGIC - Measure average departure and arrival delays.
# MAGIC - Calculate cancellation rates and on-time arrival percentages.
# MAGIC - Create a Gold table for airport performance analytics.

# COMMAND ----------

# Load Silver Delta Tables

silver_flights = spark.table(
    "workspace.default.silver_flights"
)

silver_airports = spark.table(
    "workspace.default.silver_airports"
)

print("Silver Flights Records:", silver_flights.count())
print("Silver Airports Records:", silver_airports.count())

# COMMAND ----------

# Inspect Flights Schema
print("Silver Flights Schema:")
silver_flights.printSchema()

# Inspect Airports Schema
print("Silver Airports Schema:")
silver_airports.printSchema()

# COMMAND ----------

# Check distinct airport codes in Flights
origin_codes = silver_flights.select(
    "ORIGIN_AIRPORT"
).distinct()

destination_codes = silver_flights.select(
    "DESTINATION_AIRPORT"
).distinct()

# Check airport dimension codes
airport_codes = silver_airports.select(
    "IATA_CODE"
).distinct()

print("Distinct Origin Airports:", origin_codes.count())
print("Distinct Destination Airports:", destination_codes.count())
print("Airport Dimension Codes:", airport_codes.count())

# COMMAND ----------


from pyspark.sql.functions import col

# 1. Check NULL airport codes in Flights
null_origin_count = silver_flights.filter(
    col("ORIGIN_AIRPORT").isNull()
).count()

null_destination_count = silver_flights.filter(
    col("DESTINATION_AIRPORT").isNull()
).count()

print("NULL Origin Airport Codes:", null_origin_count)
print("NULL Destination Airport Codes:", null_destination_count)


# 2. Prepare distinct airport code sets
origin_codes = (
    silver_flights
    .select(col("ORIGIN_AIRPORT").alias("IATA_CODE"))
    .distinct()
    .filter(col("IATA_CODE").isNotNull())
)

destination_codes = (
    silver_flights
    .select(col("DESTINATION_AIRPORT").alias("IATA_CODE"))
    .distinct()
    .filter(col("IATA_CODE").isNotNull())
)

airport_codes = (
    silver_airports
    .select("IATA_CODE")
    .distinct()
)


# 3. Origin codes missing from Airport Dimension
unmatched_origin_codes = origin_codes.join(
    airport_codes,
    on="IATA_CODE",
    how="left_anti"
)

# 4. Destination codes missing from Airport Dimension
unmatched_destination_codes = destination_codes.join(
    airport_codes,
    on="IATA_CODE",
    how="left_anti"
)


# 5. Display validation results
print("Unmatched Origin Airport Codes:",
      unmatched_origin_codes.count())

display(unmatched_origin_codes)

print("Unmatched Destination Airport Codes:",
      unmatched_destination_codes.count())

display(unmatched_destination_codes)


# COMMAND ----------


from pyspark.sql.functions import (
    col, count, sum, avg, when, round
)

# Origin Airport Performance Aggregation

origin_airport_metrics = (
    silver_flights
    .groupBy(col("ORIGIN_AIRPORT").alias("IATA_CODE"))
    .agg(
        count("*").alias("total_origin_flights"),

        sum(
            when(col("CANCELLED") == 0, 1).otherwise(0)
        ).alias("completed_origin_flights"),

        sum(
            when(col("CANCELLED") == 1, 1).otherwise(0)
        ).alias("cancelled_origin_flights"),

        sum(
            when(col("DIVERTED") == 1, 1).otherwise(0)
        ).alias("diverted_origin_flights"),

        round(
            avg("DEPARTURE_DELAY"), 2
        ).alias("avg_departure_delay")
    )
)

# Display results
print("Origin Airport Metrics:", origin_airport_metrics.count())

display(
    origin_airport_metrics.orderBy(
        col("total_origin_flights").desc()
    )
)


# COMMAND ----------


from pyspark.sql.functions import col, count, sum, avg, when, round

# Destination Airport Performance Aggregation

destination_airport_metrics = (
    silver_flights
    .groupBy(col("DESTINATION_AIRPORT").alias("IATA_CODE"))
    .agg(
        count("*").alias("total_destination_flights"),

        sum(
            when(col("CANCELLED") == 0, 1).otherwise(0)
        ).alias("completed_destination_flights"),

        sum(
            when(col("CANCELLED") == 1, 1).otherwise(0)
        ).alias("cancelled_destination_flights"),

        sum(
            when(col("DIVERTED") == 1, 1).otherwise(0)
        ).alias("diverted_destination_flights"),

        round(
            avg("ARRIVAL_DELAY"), 2
        ).alias("avg_arrival_delay"),

        sum(
            when(
                (col("ARRIVAL_DELAY") <= 15) &
                col("ARRIVAL_DELAY").isNotNull(),
                1
            ).otherwise(0)
        ).alias("on_time_arrivals")
    )
)

# Display results

print(
    "Destination Airport Metrics:",
    destination_airport_metrics.count()
)

display(
    destination_airport_metrics.orderBy(
        col("total_destination_flights").desc()
    )
)


# COMMAND ----------


from pyspark.sql.functions import col, coalesce, lit

# Combine Origin and Destination Airport Metrics

airport_performance_df = (
    silver_airports
    .join(
        origin_airport_metrics,
        on="IATA_CODE",
        how="left"
    )
    .join(
        destination_airport_metrics,
        on="IATA_CODE",
        how="left"
    )
)

# Replace missing flight counts with zero
count_columns = [
    "total_origin_flights",
    "completed_origin_flights",
    "cancelled_origin_flights",
    "diverted_origin_flights",
    "total_destination_flights",
    "completed_destination_flights",
    "cancelled_destination_flights",
    "diverted_destination_flights",
    "on_time_arrivals"
]

for column_name in count_columns:
    airport_performance_df = airport_performance_df.withColumn(
        column_name,
        coalesce(col(column_name), lit(0))
    )

# Verify combined airport records

print("Total Airport Records:", airport_performance_df.count())

print(
    "Distinct Airport Codes:",
    airport_performance_df.select("IATA_CODE").distinct().count()
)

display(airport_performance_df)


# COMMAND ----------

from pyspark.sql.functions import col, count, when, round, lit

# Count flights that have a valid arrival delay for each destination
arrival_data_counts = (
    silver_flights
    .groupBy(col("DESTINATION_AIRPORT").alias("IATA_CODE"))
    .agg(
        count("ARRIVAL_DELAY").alias("flights_with_arrival_data")
    )
)

# Add arrival data counts to the airport performance DataFrame
airport_performance_df = airport_performance_df.join(
    arrival_data_counts,
    on="IATA_CODE",
    how="left"
)

# Fill missing counts with zero
airport_performance_df = airport_performance_df.withColumn(
    "flights_with_arrival_data",
    when(
        col("flights_with_arrival_data").isNull(), lit(0)
    ).otherwise(col("flights_with_arrival_data"))
)

# Calculate business metrics
airport_performance_df = (
    airport_performance_df
    .withColumn(
        "total_airport_flights",
        col("total_origin_flights") + col("total_destination_flights")
    )
    .withColumn(
        "origin_cancellation_rate",
        when(
            col("total_origin_flights") > 0,
            round(
                col("cancelled_origin_flights") /
                col("total_origin_flights") * 100, 2
            )
        )
    )
    .withColumn(
        "destination_cancellation_rate",
        when(
            col("total_destination_flights") > 0,
            round(
                col("cancelled_destination_flights") /
                col("total_destination_flights") * 100, 2
            )
        )
    )
    .withColumn(
        "on_time_arrival_percentage",
        when(
            col("flights_with_arrival_data") > 0,
            round(
                col("on_time_arrivals") /
                col("flights_with_arrival_data") * 100, 2
            )
        )
    )
)

print("Total Airport Records:", airport_performance_df.count())

display(
    airport_performance_df.select(
        "IATA_CODE",
        "AIRPORT",
        "total_airport_flights",
        "origin_cancellation_rate",
        "destination_cancellation_rate",
        "avg_departure_delay",
        "avg_arrival_delay",
        "on_time_arrivals",
        "flights_with_arrival_data",
        "on_time_arrival_percentage"
    ).orderBy(col("total_airport_flights").desc())
)

# COMMAND ----------

from pyspark.sql.functions import col, count, sum, when

# 1. Total and distinct records
total_records = airport_performance_df.count()
distinct_codes = airport_performance_df.select("IATA_CODE").distinct().count()

# 2. Duplicate airport codes
duplicate_codes = (
    airport_performance_df
    .groupBy("IATA_CODE")
    .count()
    .filter(col("count") > 1)
    .count()
)

# 3. NULL checks
null_iata = airport_performance_df.filter(
    col("IATA_CODE").isNull()
).count()

# 4. Check flight total calculation
incorrect_totals = airport_performance_df.filter(
    col("total_airport_flights") != (
        col("total_origin_flights") +
        col("total_destination_flights")
    )
).count()

# 5. Zero-activity airports
zero_activity = airport_performance_df.filter(
    col("total_airport_flights") == 0
).count()

print("Total Records:", total_records)
print("Distinct Airport Codes:", distinct_codes)
print("Duplicate Airport Codes:", duplicate_codes)
print("NULL Airport Codes:", null_iata)
print("Incorrect Flight Totals:", incorrect_totals)
print("Zero-Activity Airports:", zero_activity)

# COMMAND ----------

(
    airport_performance_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.default.gold_airport_performance")
)

print("Gold Airport Performance table saved successfully!")

# COMMAND ----------

gold_airport_performance = spark.table(
    "workspace.default.gold_airport_performance"
)

print("Gold Table Records:", gold_airport_performance.count())

print(
    "Distinct Airport Codes:",
    gold_airport_performance.select("IATA_CODE").distinct().count()
)

print("Gold Table Columns:", len(gold_airport_performance.columns))

display(
    gold_airport_performance.orderBy(
        col("total_airport_flights").desc()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Business Insights
# MAGIC
# MAGIC - **ATL** was the busiest airport with 133,318 total flight movements, followed by **ORD** (106,008) and **DFW** (101,936).
# MAGIC - **CNY** recorded the highest on-time arrival rate (96.58%), while **SUX** recorded the lowest (46.49%).
# MAGIC - ATL had an origin cancellation rate of 2.12% and a destination cancellation rate of 2.28%.
# MAGIC - **SLC** recorded the lowest average arrival delay at 1.43 minutes.
# MAGIC - Seven airports had zero recorded flight activity.
# MAGIC - The Gold table successfully retained all 322 airports with no duplicate or NULL airport codes.
# MAGIC
# MAGIC **Key Takeaway:** ATL, ORD, and DFW dominated airport activity, while arrival punctuality varied significantly across airports.