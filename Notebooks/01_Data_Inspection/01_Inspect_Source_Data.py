# Databricks notebook source

# Read airlines CSV
airlines_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("/Volumes/workspace/default/airline_raw_files/airlines.csv")
)

# Read airports CSV
airports_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("/Volumes/workspace/default/airline_raw_files/airports.csv")
)

print("Airlines and Airports files loaded successfully!")


# COMMAND ----------

# Check airlines structure
airlines_df.printSchema()

# Display first 20 rows
airlines_df.show()

# Count total records
print("Total Airlines Records:", airlines_df.count())


# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: Airlines dataset contains 14 records with two string columns.

# COMMAND ----------

# Check airports structure
airports_df.printSchema()

# Display first 20 rows
airports_df.show()

# Count total records
print("Total Airports Records:", airports_df.count())


# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: Airports dataset contains 328 records; LATITUDE is stored as String instead of Double.

# COMMAND ----------

from pyspark.sql.functions import col, sum

# Missing values in Airlines
print("Airlines - Missing Values")

airlines_df.select([
    sum(col(c).isNull().cast("int")).alias(c)
    for c in airlines_df.columns
]).show()

# Missing values in Airports
print("Airports - Missing Values")

airports_df.select([
    sum(col(c).isNull().cast("int")).alias(c)
    for c in airports_df.columns
]).show()


# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: Missing values were found in both datasets, requiring further investigation before cleaning.

# COMMAND ----------

# Count exact duplicate records

print("Airlines Exact Duplicate Rows:",
      airlines_df.count() - airlines_df.dropDuplicates().count())

print("Airports Exact Duplicate Rows:",
      airports_df.count() - airports_df.dropDuplicates().count())


# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: Airlines has no exact duplicates, while Airports contains 4 duplicate rows.

# COMMAND ----------

# Identify exact duplicate airport records

airports_df.groupBy(airports_df.columns) \
    .count() \
    .filter(col("count") > 1) \
    .show(truncate=False)


# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: ADK has conflicting state values, while EVV, GCC, GSP, and LAR are exact duplicate entries.

# COMMAND ----------

# Find repeated airport codes

airports_df.groupBy("IATA_CODE") \
    .count() \
    .filter(col("count") > 1) \
    .orderBy("IATA_CODE") \
    .show(truncate=False)


# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: Six records have NULL IATA_CODE values, while ADK, EVV, GCC, GSP, and LAR appear more than once.

# COMMAND ----------


# Inspect ADK records
print("ADK Records:")
airports_df.filter(col("IATA_CODE") == "ADK") \
    .show(truncate=False)

# Inspect records with missing IATA_CODE
print("Records with NULL IATA_CODE:")
airports_df.filter(col("IATA_CODE").isNull()) \
    .show(truncate=False)


# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: ADK has two records with identical airport details but conflicting STATE values ('pa' and 'AK').
# MAGIC #### Observation: Six airport records have missing IATA_CODE values, while their other location details are available.

# COMMAND ----------


# Display all airline records
airlines_df.orderBy("IATA_CODE").show(50, truncate=False)

# Count each airline code
airlines_df.groupBy("IATA_CODE") \
    .count() \
    .orderBy(col("count").desc()) \
    .show(truncate=False)


# COMMAND ----------

# MAGIC %md
# MAGIC #### The 'ua' code appears 10 times and is mapped to multiple airline names.
# MAGIC #### The airline codes are lowercase in airlines.csv, whereas flights.csv uses uppercase codes.
# MAGIC #### Additionally, one IATA_CODE and one AIRLINE value are NULL.
# MAGIC #### These inconsistencies may cause incorrect or failed joins between the datasets.

# COMMAND ----------

# MAGIC %md
# MAGIC # Flights data load

# COMMAND ----------

flights_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("/Volumes/workspace/default/airline_raw_files/flights.csv")
)

# COMMAND ----------

flights_df.select("AIRLINE").distinct().orderBy("AIRLINE").show()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation:
# MAGIC #### The flights dataset contains 15 distinct airline codes.
# MAGIC #### Both 'AS' and 'as' are present, indicating inconsistent letter casing.
# MAGIC #### Airline codes also show potential mapping inconsistencies with airlines.csv,
# MAGIC #### which may affect future JOIN operations.

# COMMAND ----------


# Find airline codes in flights that do not exist in airlines reference data

unmatched_airlines = (
    flights_df.select("AIRLINE").distinct()
    .join(
        airlines_df.select("IATA_CODE").distinct(),
        flights_df.AIRLINE == airlines_df.IATA_CODE,
        "left_anti"
    )
)

unmatched_airlines.show(truncate=False)


# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation:
# MAGIC #### Only 3 airline codes match between the two datasets.
# MAGIC #### The remaining 12 codes have no exact match in the airline reference data,
# MAGIC #### which may result in NULL airline names after JOIN operations. 

# COMMAND ----------

# Display schema
flights_df.printSchema()

# Count total records
print("Total Flights Records:", flights_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation:
# MAGIC #### The Flights dataset contains 1,048,575 records and 31 columns.
# MAGIC #### YEAR and DEPARTURE_TIME are stored as String types.
# MAGIC #### All columns are nullable, requiring further missing-value investigation.

# COMMAND ----------

from pyspark.sql.functions import col, sum

flights_df.select([
    sum(col(c).isNull().cast("int")).alias(c)
    for c in flights_df.columns
]).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation:
# MAGIC #### Missing values are present across multiple flight columns.
# MAGIC #### CANCELLATION_REASON has 1,008,048 missing values, while delay reason columns have 820,047 each.
# MAGIC #### These missing values require investigation based on flight cancellation and delay status.

# COMMAND ----------

flights_df.groupBy("CANCELLED") \
    .count() \
    .orderBy("CANCELLED") \
    .show()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation:
# MAGIC #### The dataset contains 40,527 cancelled and 1,008,048 non-cancelled flights.
# MAGIC #### Missing CANCELLATION_REASON values match the non-cancelled flight count,
# MAGIC #### suggesting these missing values are expected for non-cancelled flights.

# COMMAND ----------

# Check missing values in delay-related columns

delay_columns = [
    "DEPARTURE_DELAY",
    "ARRIVAL_DELAY",
    "AIR_SYSTEM_DELAY",
    "SECURITY_DELAY",
    "AIRLINE_DELAY",
    "LATE_AIRCRAFT_DELAY",
    "WEATHER_DELAY"
]

flights_df.select([
    sum(col(c).isNull().cast("int")).alias(c)
    for c in delay_columns
]).show()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: Missing values are present in all delay-related columns.
# MAGIC #### DEPARTURE_DELAY has 39,515 missing values, while ARRIVAL_DELAY has 43,071.
# MAGIC #### All five delay reason columns contain 820,047 missing values each.
# MAGIC #### These missing values require further investigation before cleaning.

# COMMAND ----------

from pyspark.sql.functions import when, col, sum

flights_df.groupBy("CANCELLED").agg(
    sum(when(col("AIR_SYSTEM_DELAY").isNull(), 1).otherwise(0)).alias("Missing_Delay_Records"),
    sum(when(col("AIR_SYSTEM_DELAY").isNotNull(), 1).otherwise(0)).alias("Available_Delay_Records")
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: All 40,527 cancelled flights have missing AIR_SYSTEM_DELAY values.
# MAGIC #### Among non-cancelled flights, 779,520 have missing values and 228,528 have available values.
# MAGIC #### Missing delay information is also present in non-cancelled flights and requires further investigation.

# COMMAND ----------

from pyspark.sql.functions import col, when, count

flights_df.groupBy(
    when(col("AIR_SYSTEM_DELAY").isNull(), "NULL")
    .when(col("AIR_SYSTEM_DELAY") == 0, "ZERO")
    .otherwise("NON_ZERO")
    .alias("Delay_Category")
).count().show()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: AIR_SYSTEM_DELAY contains 131,134 non-zero, 97,394 zero, and 820,047 NULL values.
# MAGIC #### NULL values represent missing information and should not be treated as zero.

# COMMAND ----------

flights_df.groupBy(
    when(col("SECURITY_DELAY").isNull(), "NULL")
    .when(col("SECURITY_DELAY") == 0, "ZERO")
    .otherwise("NON_ZERO")
    .alias("Delay_Category")
).count().show()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: SECURITY_DELAY contains 605 non-zero, 227,923 zero, and 820,047 NULL values.
# MAGIC #### Most records have missing security delay information.
# MAGIC #### NULL values should not be treated as zero.

# COMMAND ----------

flights_df.groupBy(
    when(col("AIRLINE_DELAY").isNull(), "NULL")
    .when(col("AIRLINE_DELAY") == 0, "ZERO")
    .otherwise("NON_ZERO")
    .alias("Delay_Category")
).count().show()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: AIRLINE_DELAY contains 122,239 non-zero, 106,289 zero, and 820,047 NULL values.
# MAGIC #### Most records have missing airline delay information.
# MAGIC #### NULL values should not be treated as zero.

# COMMAND ----------

flights_df.groupBy(
    when(col("LATE_AIRCRAFT_DELAY").isNull(), "NULL")
    .when(col("LATE_AIRCRAFT_DELAY") == 0, "ZERO")
    .otherwise("NON_ZERO")
    .alias("Delay_Category")
).count().show()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: LATE_AIRCRAFT_DELAY contains 120,928 non-zero, 107,600 zero, and 820,047 NULL values.
# MAGIC #### Most records have missing late aircraft delay information.
# MAGIC #### NULL values should not be treated as zero.

# COMMAND ----------

flights_df.groupBy(
    when(col("WEATHER_DELAY").isNull(), "NULL")
    .when(col("WEATHER_DELAY") == 0, "ZERO")
    .otherwise("NON_ZERO")
    .alias("Delay_Category")
).count().show()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: WEATHER_DELAY contains 18,038 non-zero, 210,490 zero, and 820,047 NULL values.
# MAGIC #### Most records have missing weather delay information.
# MAGIC #### NULL values should not be treated as zero.

# COMMAND ----------

from pyspark.sql.functions import col, when, count

all_null = (
    col("AIR_SYSTEM_DELAY").isNull() &
    col("SECURITY_DELAY").isNull() &
    col("AIRLINE_DELAY").isNull() &
    col("LATE_AIRCRAFT_DELAY").isNull() &
    col("WEATHER_DELAY").isNull()
)

any_null = (
    col("AIR_SYSTEM_DELAY").isNull() |
    col("SECURITY_DELAY").isNull() |
    col("AIRLINE_DELAY").isNull() |
    col("LATE_AIRCRAFT_DELAY").isNull() |
    col("WEATHER_DELAY").isNull()
)

flights_df.select(
    count(when(all_null, 1)).alias("All_Five_NULL"),
    count(when(any_null, 1)).alias("At_Least_One_NULL")
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: All five delay columns contain NULL values in exactly the same 820,047 flight records.
# MAGIC #### The remaining 228,528 records have available values in all five delay columns.
# MAGIC #### This indicates that missing delay-reason information is consistent across all five columns.

# COMMAND ----------

flights_df.groupBy(
    when(col("DEPARTURE_DELAY").isNull(), "NULL")
    .when(col("DEPARTURE_DELAY") < 0, "NEGATIVE")
    .when(col("DEPARTURE_DELAY") == 0, "ZERO")
    .otherwise("POSITIVE")
    .alias("Delay_Category")
).count().show()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: DEPARTURE_DELAY contains 417,074 positive, 537,395 negative, 54,591 zero, and 39,515 NULL values.
# MAGIC #### Negative values indicate flights departing before their scheduled time.
# MAGIC #### Negative delay values are not automatically data quality issues.

# COMMAND ----------

flights_df.groupBy(
    when(col("ARRIVAL_DELAY").isNull(), "NULL")
    .when(col("ARRIVAL_DELAY") < 0, "NEGATIVE")
    .when(col("ARRIVAL_DELAY") == 0, "ZERO")
    .otherwise("POSITIVE")
    .alias("Delay_Category")
).count().show()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: ARRIVAL_DELAY contains 424,129 positive, 558,964 negative, 22,411 zero, and 43,071 NULL values.
# MAGIC #### Negative values indicate flights arriving before their scheduled arrival time.
# MAGIC #### Negative delay values are not automatically data quality issues.

# COMMAND ----------

flights_df.select("DEPARTURE_TIME").printSchema()

# COMMAND ----------

flights_df.select("DEPARTURE_TIME").show(20, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: DEPARTURE_TIME is stored as a String data type.
# MAGIC #### Sample values include 2354, 2, 18, 15, and 24.
# MAGIC #### The time format and validity of these values require further investigation.

# COMMAND ----------

from pyspark.sql.functions import min, max

flights_df.select(
    min("DEPARTURE_TIME").alias("Minimum_Value"),
    max("DEPARTURE_TIME").alias("Maximum_Value")
).show()

# COMMAND ----------

from pyspark.sql.functions import col, expr

flights_df.filter(
    col("DEPARTURE_TIME").isNotNull() &
    expr("try_cast(DEPARTURE_TIME AS INT)").isNull()
).select(
    "DEPARTURE_TIME"
).distinct().show(50, truncate=False)

# COMMAND ----------

flights_df.filter(
    col("DEPARTURE_TIME") == "31/12/2025"
).count()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: DEPARTURE_TIME contains one distinct non-numeric value: '31/12/2025'.
# MAGIC #### This value does not follow the expected HHMM time format.
# MAGIC #### DEPARTURE_TIME contains one distinct non-numeric value, '31/12/2025', appearing in 2 records.
# MAGIC #### These records require further investigation before data type conversion and data cleaning.

# COMMAND ----------

from pyspark.sql.functions import col
flights_df.filter(
    col("DEPARTURE_TIME") == "31/12/2025"
).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: The value '31/12/2025' appears in 2 flight records.
# MAGIC #### Both records belong to airline OO and have CANCELLED = 0.
# MAGIC #### One affected record also has a NULL MONTH value.
# MAGIC #### The correct departure times cannot be determined from the available records.

# COMMAND ----------

from pyspark.sql.functions import col, expr

flights_df.filter(
    col("DEPARTURE_TIME").isNotNull() &
    expr("try_cast(DEPARTURE_TIME AS INT)").isNotNull() &
    (
        (expr("try_cast(DEPARTURE_TIME AS INT) DIV 100") > 23) |
        (expr("try_cast(DEPARTURE_TIME AS INT) % 100") > 59)
    )
).select("DEPARTURE_TIME").distinct().show(50, truncate=False)

# COMMAND ----------

flights_df.filter(
    col("DEPARTURE_TIME") == "2400"
).count()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: The value '2400' was identified during time validation.
# MAGIC #### The value '2400' appears in 69 records and represents midnight notation.
# MAGIC #### It should be handled appropriately during time format standardization.
# MAGIC #### This value may represent midnight and should not be treated as an invalid time without further investigation.

# COMMAND ----------

flights_df.filter(
    col("ARRIVAL_TIME").isNotNull() &
    expr("try_cast(ARRIVAL_TIME AS INT)").isNotNull() &
    (
        (expr("try_cast(ARRIVAL_TIME AS INT) DIV 100") > 24) |
        (expr("try_cast(ARRIVAL_TIME AS INT) % 100") > 59)
    )
).select("ARRIVAL_TIME").distinct().show(50, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: No out-of-range numeric values were identified in ARRIVAL_TIME.
# MAGIC #### Further data type standardization may be required.

# COMMAND ----------

# MAGIC %md
# MAGIC