# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC # Gold Layer – Airline Performance
# MAGIC
# MAGIC ## Objective
# MAGIC Analyze airline-wise operational performance using
# MAGIC cleaned Silver layer data.
# MAGIC
# MAGIC ## Source Tables
# MAGIC - workspace.default.silver_flights
# MAGIC - workspace.default.silver_airlines
# MAGIC
# MAGIC ## Business Metrics
# MAGIC - Total Flights
# MAGIC - Completed Flights
# MAGIC - Cancelled Flights
# MAGIC - Diverted Flights
# MAGIC - Cancellation Rate
# MAGIC - Average Departure Delay
# MAGIC - Average Arrival Delay
# MAGIC - On-Time Arrival Percentage
# MAGIC
# MAGIC ## Target Table
# MAGIC workspace.default.gold_airline_performance
# MAGIC

# COMMAND ----------


# Read Silver Layer tables

silver_flights = spark.table(
    "workspace.default.silver_flights"
)

silver_airlines = spark.table(
    "workspace.default.silver_airlines"
)

# Display source data

display(silver_flights.limit(5))
display(silver_airlines)


# COMMAND ----------


silver_flights.printSchema()
silver_airlines.printSchema()

# COMMAND ----------


from pyspark.sql import functions as F

# Join Flights with Airlines

flights_enriched = (
    silver_flights.alias("f")
    .join(
        silver_airlines.alias("a"),
        F.upper(F.trim(F.col("f.AIRLINE"))) ==
        F.upper(F.trim(F.col("a.IATA_CODE"))),
        "left"
    )
    .select(
        "f.*",
        F.col("a.AIRLINE").alias("AIRLINE_NAME")
    )
)

display(
    flights_enriched.select(
        "AIRLINE",
        "AIRLINE_NAME",
        "FLIGHT_NUMBER",
        "DEPARTURE_DELAY",
        "ARRIVAL_DELAY"
    ).limit(10)
)


# COMMAND ----------


# Validate record counts after JOIN

source_count = silver_flights.count()
joined_count = flights_enriched.count()

print("Source Flights:", source_count)
print("Joined Flights:", joined_count)

# Check unmatched airline records

unmatched = flights_enriched.filter(
    F.col("AIRLINE_NAME").isNull()
)

print("Unmatched Flight Records:", unmatched.count())
display(unmatched.select("AIRLINE").distinct())


# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Airline Performance – Business Aggregations
# MAGIC
# MAGIC ### Objective
# MAGIC Calculate airline-wise operational performance metrics.
# MAGIC
# MAGIC ### Metrics
# MAGIC 1. Total Flights
# MAGIC 2. Completed Flights
# MAGIC 3. Cancelled Flights
# MAGIC 4. Diverted Flights
# MAGIC 5. Cancellation Rate
# MAGIC 6. Average Departure Delay
# MAGIC 7. Average Arrival Delay
# MAGIC 8. On-Time Arrival Percentage
# MAGIC
# MAGIC ### Grouping
# MAGIC AIRLINE and AIRLINE_NAME
# MAGIC
# MAGIC ### Source
# MAGIC flights_enriched DataFrame
# MAGIC

# COMMAND ----------


airline_performance_df = (
    flights_enriched
    .groupBy("AIRLINE", "AIRLINE_NAME")
    .agg(
        # Total flights
        F.count("*").alias("total_flights"),

        # Completed flights
        F.sum(
            F.when(
                (F.col("CANCELLED") == 0) &
                (F.col("DIVERTED") == 0), 1
            ).otherwise(0)
        ).alias("completed_flights"),

        # Cancelled flights
        F.sum(
            F.when(F.col("CANCELLED") == 1, 1)
            .otherwise(0)
        ).alias("cancelled_flights"),

        # Diverted flights
        F.sum(
            F.when(F.col("DIVERTED") == 1, 1)
            .otherwise(0)
        ).alias("diverted_flights"),

        # Average departure delay
        F.avg("DEPARTURE_DELAY").alias(
            "avg_departure_delay"
        ),

        # Average arrival delay
        F.avg("ARRIVAL_DELAY").alias(
            "avg_arrival_delay"
        ),

        # On-time arrivals (15 minutes or less)
        F.sum(
            F.when(F.col("ARRIVAL_DELAY") <= 15, 1)
            .otherwise(0)
        ).alias("on_time_arrivals"),

        # Flights with available arrival delay
        F.count("ARRIVAL_DELAY").alias(
            "flights_with_arrival_data"
        )
    )
)

display(airline_performance_df)


# COMMAND ----------


# Calculate airline performance percentages

airline_performance_df = (
    airline_performance_df

    # Cancellation Rate
    .withColumn(
        "cancellation_rate",
        F.round(
            F.col("cancelled_flights") /
            F.col("total_flights") * 100,
            2
        )
    )

    # On-Time Arrival Percentage
    .withColumn(
        "on_time_arrival_percentage",
        F.round(
            F.col("on_time_arrivals") /
            F.col("flights_with_arrival_data") * 100,
            2
        )
    )
)

# Display final metrics

display(airline_performance_df)


# COMMAND ----------

airline_performance_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.gold_airline_performance")

# COMMAND ----------

gold_airline_performance = spark.table(
    "workspace.default.gold_airline_performance"
)

print("Gold Table Records:", gold_airline_performance.count())
print("Gold Table Columns:", len(gold_airline_performance.columns))

display(gold_airline_performance)

# COMMAND ----------

from pyspark.sql import functions as F

# Check NULL values in every column
null_check = gold_airline_performance.agg(
    *[
        F.sum(
            F.when(F.col(c).isNull(), 1).otherwise(0)
        ).alias(c)
        for c in gold_airline_performance.columns
    ]
)

print("NULL Values Check:")
display(null_check)


# Check duplicate airline codes
duplicate_airlines = (
    gold_airline_performance
    .groupBy("AIRLINE")
    .count()
    .filter(F.col("count") > 1)
)

print("Duplicate Airline Records:")
display(duplicate_airlines)

print("Total Duplicate Airline Codes:", duplicate_airlines.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Business Insights
# MAGIC
# MAGIC 1. Southwest Airlines recorded the highest flight volume with 221,493 flights.
# MAGIC 2. Hawaiian Airlines had the lowest cancellation rate at 0.23%.
# MAGIC 3. American Eagle Airlines had the highest cancellation rate at 11.79%.
# MAGIC 4. Alaska Airlines achieved the highest on-time arrival percentage at 86.51%.
# MAGIC 5. Frontier Airlines recorded the lowest on-time arrival percentage at 63.26%.
# MAGIC
# MAGIC ## Final Validation
# MAGIC
# MAGIC - Gold table successfully created.
# MAGIC - Total records: 14.
# MAGIC - Total columns: 12.
# MAGIC - NULL values: 0.
# MAGIC - Duplicate airline codes: 0.
# MAGIC
# MAGIC The airline performance Gold table is ready for SQL analytics and dashboard development.

# COMMAND ----------

