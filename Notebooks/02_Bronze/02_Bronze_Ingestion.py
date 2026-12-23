# Databricks notebook source
airlines_df = spark.read.csv(
    "/Volumes/workspace/default/airline_raw_files/airlines.csv",
    header=True,
    inferSchema=True
)

airports_df = spark.read.csv(
    "/Volumes/workspace/default/airline_raw_files/airports.csv",
    header=True,
    inferSchema=True
)

flights_df = spark.read.csv(
    "/Volumes/workspace/default/airline_raw_files/flights.csv",
    header=True,
    inferSchema=True
)

# COMMAND ----------

print("Airlines:", airlines_df.count())
print("Airports:", airports_df.count())
print("Flights:", flights_df.count())

# COMMAND ----------

airlines_df.write.format("delta").mode("overwrite").saveAsTable(
    "workspace.default.bronze_airlines"
)

airports_df.write.format("delta").mode("overwrite").saveAsTable(
    "workspace.default.bronze_airports"
)

flights_df.write.format("delta").mode("overwrite").saveAsTable(
    "workspace.default.bronze_flights"
)

# COMMAND ----------

print("Bronze Airlines:", spark.table("workspace.default.bronze_airlines").count())

print("Bronze Airports:", spark.table("workspace.default.bronze_airports").count())

print("Bronze Flights:", spark.table("workspace.default.bronze_flights").count())

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: Successfully created three Bronze Delta tables.
# MAGIC #### bronze_airlines contains 14 records.
# MAGIC #### bronze_airports contains 328 records.
# MAGIC #### bronze_flights contains 1,048,575 records.
# MAGIC #### All Bronze table record counts match the original source datasets.

# COMMAND ----------

spark.table("workspace.default.bronze_airlines").printSchema()

spark.table("workspace.default.bronze_airports").printSchema()

spark.table("workspace.default.bronze_flights").printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: Verified schemas of all three Bronze Delta tables.
# MAGIC #### bronze_airlines contains 2 columns.
# MAGIC #### bronze_airports contains 7 columns.
# MAGIC #### bronze_flights contains 31 columns.
# MAGIC #### Original source data types have been preserved during Bronze ingestion.
# MAGIC #### No data cleaning or transformation was performed.

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit

bronze_airlines_df = (
    spark.table("workspace.default.bronze_airlines")
    .withColumn("ingestion_timestamp", current_timestamp())
    .withColumn("source_file", lit("airlines.csv"))
)

bronze_airlines_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    "workspace.default.bronze_airlines"
)

# COMMAND ----------

spark.table("workspace.default.bronze_airlines").select(
    "IATA_CODE",
    "AIRLINE",
    "ingestion_timestamp",
    "source_file"
).show(truncate=False)

print(
    "Bronze Airlines Records:",
    spark.table("workspace.default.bronze_airlines").count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: Successfully added ingestion_timestamp and source_file columns to bronze_airlines.
# MAGIC #### All 14 original records are preserved.
# MAGIC #### The source_file column contains 'airlines.csv'.
# MAGIC #### The ingestion timestamp is populated for all records.

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit

bronze_airports_df = (
    spark.table("workspace.default.bronze_airports")
    .withColumn("ingestion_timestamp", current_timestamp())
    .withColumn("source_file", lit("airports.csv"))
)

bronze_airports_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    "workspace.default.bronze_airports"
)

# COMMAND ----------

spark.table("workspace.default.bronze_airports").select(
    "IATA_CODE",
    "AIRPORT",
    "ingestion_timestamp",
    "source_file"
).show(10, truncate=False)

print(
    "Bronze Airports Records:",
    spark.table("workspace.default.bronze_airports").count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: Successfully added ingestion_timestamp and source_file columns to bronze_airports.
# MAGIC #### All 328 original records are preserved.
# MAGIC #### The source_file column contains 'airports.csv'.
# MAGIC #### The ingestion timestamp is populated for all records.

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit

bronze_flights_df = (
    spark.table("workspace.default.bronze_flights")
    .withColumn("ingestion_timestamp", current_timestamp())
    .withColumn("source_file", lit("flights.csv"))
)

bronze_flights_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    "workspace.default.bronze_flights"
)

# COMMAND ----------

spark.table("workspace.default.bronze_flights").select(
    "YEAR",
    "MONTH",
    "AIRLINE",
    "FLIGHT_NUMBER",
    "ingestion_timestamp",
    "source_file"
).show(10, truncate=False)

print(
    "Bronze Flights Records:",
    spark.table("workspace.default.bronze_flights").count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: Successfully added ingestion_timestamp and source_file columns to bronze_flights.
# MAGIC #### All 1,048,575 original records are preserved.
# MAGIC #### The source_file column contains 'flights.csv'.
# MAGIC #### The ingestion timestamp is populated for all records.

# COMMAND ----------

tables = [
    "bronze_airlines",
    "bronze_airports",
    "bronze_flights"
]

for table in tables:
    df = spark.table(f"workspace.default.{table}")

    print(f"\nTable: {table}")
    print("Records:", df.count())
    print("Columns:", len(df.columns))
    print("Metadata columns:",
          "ingestion_timestamp" in df.columns and
          "source_file" in df.columns)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: Successfully completed Bronze Layer ingestion for all three datasets.
# MAGIC #### All original records and columns are preserved.
# MAGIC #### Ingestion timestamp and source file metadata are available in all three tables.
# MAGIC #### All three datasets are stored as Delta tables in the workspace catalog.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Layer ingestion completed successfully.
# MAGIC ## All three source datasets were stored as Delta tables.
# MAGIC ## Original records and columns were preserved.
# MAGIC ## Ingestion metadata was added and verified.
# MAGIC ## No data cleaning or business transformations were performed.