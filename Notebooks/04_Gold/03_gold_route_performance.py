# Databricks notebook source
# Load Silver Flights table
silver_flights_df = spark.table("workspace.default.silver_flights")

# Display basic information
print("Total Records:", silver_flights_df.count())
print("Total Columns:", len(silver_flights_df.columns))

# Display schema
silver_flights_df.printSchema()

# Display sample records
display(silver_flights_df.limit(5))

# COMMAND ----------

# Route validation

from pyspark.sql.functions import col, count, when

# Check missing airport codes
route_quality_df = silver_flights_df.agg(
    count(when(col("ORIGIN_AIRPORT").isNull(), 1)).alias("null_origin"),
    count(when(col("DESTINATION_AIRPORT").isNull(), 1)).alias("null_destination")
)

display(route_quality_df)

# Check total distinct routes
valid_routes_df = silver_flights_df.filter(
    col("ORIGIN_AIRPORT").isNotNull() &
    col("DESTINATION_AIRPORT").isNotNull()
)

distinct_routes = valid_routes_df.select(
    "ORIGIN_AIRPORT",
    "DESTINATION_AIRPORT"
).distinct().count()

print("Total Distinct Routes:", distinct_routes)

# COMMAND ----------

# Route-wise flight metrics
from pyspark.sql.functions import avg, round, sum, count, when, col

route_performance_df = (
    valid_routes_df
    .groupBy("ORIGIN_AIRPORT", "DESTINATION_AIRPORT")
    .agg(
        count("*").alias("total_flights"),

        sum(when(col("CANCELLED") == 0, 1).otherwise(0))
        .alias("completed_flights"),

        sum(when(col("CANCELLED") == 1, 1).otherwise(0))
        .alias("cancelled_flights"),

        sum(when(col("DIVERTED") == 1, 1).otherwise(0))
        .alias("diverted_flights"),

        round(avg("DEPARTURE_DELAY"), 2)
        .alias("avg_departure_delay"),

        round(avg("ARRIVAL_DELAY"), 2)
        .alias("avg_arrival_delay"),

        sum(
            when(
                (col("ARRIVAL_DELAY") <= 15) &
                col("ARRIVAL_DELAY").isNotNull(),
                1
            ).otherwise(0)
        ).alias("on_time_arrivals"),

        count("ARRIVAL_DELAY").alias("flights_with_arrival_data")
    )
)

print("Total Route Records:", route_performance_df.count())

display(
    route_performance_df.orderBy(
        col("total_flights").desc()
    )
)

# COMMAND ----------

#Calculate route performance percentages
from pyspark.sql.functions import col, round, try_divide

route_performance_df = (
    route_performance_df
    .withColumn(
        "cancellation_rate",
        round(
            col("cancelled_flights") / col("total_flights") * 100,
            2
        )
    )
    .withColumn(
        "on_time_arrival_percentage",
        round(
            try_divide(
                col("on_time_arrivals"),
                col("flights_with_arrival_data")
            ) * 100,
            2
        )
    )
)

display(
    route_performance_df.orderBy(
        col("total_flights").desc()
    )
)

# COMMAND ----------

# Data Quality Validation
from pyspark.sql import functions as F

route_validation = route_performance_df.agg(
    F.count("*").alias("total_records"),

    F.countDistinct(
        "ORIGIN_AIRPORT",
        "DESTINATION_AIRPORT"
    ).alias("distinct_routes"),

    F.sum(
        F.when(
            F.col("ORIGIN_AIRPORT").isNull() |
            F.col("DESTINATION_AIRPORT").isNull(),
            1
        ).otherwise(0)
    ).alias("null_route_codes"),

    F.sum(
        F.when(
            F.col("total_flights") != (
                F.col("completed_flights") +
                F.col("cancelled_flights")
            ),
            1
        ).otherwise(0)
    ).alias("incorrect_flight_counts")
)

display(route_validation)

# COMMAND ----------

# Save Gold Route Performance Table
(
    route_performance_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.default.gold_route_performance")
)

print("Gold Route Performance table saved successfully!")

# COMMAND ----------

#Reload and Verify Gold Table
gold_route_df = spark.table(
    "workspace.default.gold_route_performance"
)

print("Gold Route Performance - Final Verification")

print("Total Records:", gold_route_df.count())

print(
    "Distinct Routes:",
    gold_route_df.select(
        "ORIGIN_AIRPORT",
        "DESTINATION_AIRPORT"
    ).distinct().count()
)

print("Total Columns:", len(gold_route_df.columns))

display(
    gold_route_df.orderBy(
        F.desc("total_flights")
    )
)

# COMMAND ----------

# Minimum sample size to avoid misleading percentages
MIN_FLIGHTS = 100

print("1. TOP 10 BUSIEST ROUTES")
display(
    gold_route_df
    .orderBy(F.desc("total_flights"))
    .limit(10)
)

print("2. TOP 10 ROUTES WITH HIGHEST CANCELLATION RATE")
display(
    gold_route_df
    .filter(F.col("total_flights") >= MIN_FLIGHTS)
    .orderBy(F.desc("cancellation_rate"))
    .limit(10)
)

print("3. TOP 10 ROUTES WITH LOWEST CANCELLATION RATE")
display(
    gold_route_df
    .filter(F.col("total_flights") >= MIN_FLIGHTS)
    .orderBy("cancellation_rate")
    .limit(10)
)

print("4. TOP 10 ROUTES WITH HIGHEST ON-TIME ARRIVAL")
display(
    gold_route_df
    .filter(
        F.col("flights_with_arrival_data") >= MIN_FLIGHTS
    )
    .orderBy(F.desc("on_time_arrival_percentage"))
    .limit(10)
)

print("5. TOP 10 ROUTES WITH LOWEST ON-TIME ARRIVAL")
display(
    gold_route_df
    .filter(
        F.col("flights_with_arrival_data") >= MIN_FLIGHTS
    )
    .orderBy("on_time_arrival_percentage")
    .limit(10)
)

print("6. TOP 10 ROUTES WITH HIGHEST AVERAGE DEPARTURE DELAY")
display(
    gold_route_df
    .filter(F.col("total_flights") >= MIN_FLIGHTS)
    .orderBy(F.desc("avg_departure_delay"))
    .limit(10)
)

print("7. TOP 10 ROUTES WITH HIGHEST AVERAGE ARRIVAL DELAY")
display(
    gold_route_df
    .filter(
        F.col("flights_with_arrival_data") >= MIN_FLIGHTS
    )
    .orderBy(F.desc("avg_arrival_delay"))
    .limit(10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Route Performance Insights
# MAGIC
# MAGIC ### 1. Busiest Routes
# MAGIC - **JFK → LAX:** 2,524 flights — highest traffic.
# MAGIC - **LAX → JFK:** 2,522 flights — second highest.
# MAGIC - **SFO → LAX:** 2,494 flights — third highest.
# MAGIC
# MAGIC ### 2. Cancellation Analysis
# MAGIC - Identify routes with the highest and lowest cancellation rates.
# MAGIC - Minimum 100 flights are considered for reliable comparison.
# MAGIC
# MAGIC ### 3. On-Time Arrival Performance
# MAGIC - Compare routes with the highest and lowest on-time arrival percentages.
# MAGIC - Only routes with at least 100 arrival records are considered.
# MAGIC
# MAGIC ### 4. Delay Analysis
# MAGIC - Compare routes with the highest average departure and arrival delays.
# MAGIC - Identify routes that experience greater operational delays.
# MAGIC
# MAGIC ### 5. Key Takeaway
# MAGIC Route-level analysis helps identify high-traffic routes, cancellation patterns, arrival reliability, and delay-prone routes. These insights can support operational planning and performance improvement.
# MAGIC