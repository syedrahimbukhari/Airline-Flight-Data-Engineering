# Databricks notebook source
airlines_df = spark.table("workspace.default.bronze_airlines")

airports_df = spark.table("workspace.default.bronze_airports")

flights_df = spark.table("workspace.default.bronze_flights")

# COMMAND ----------

print("Airlines:", airlines_df.count())
print("Airports:", airports_df.count())
print("Flights:", flights_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC # Working Airports Dataset

# COMMAND ----------

airports_silver_df = airports_df.dropDuplicates()

print("Original Records:", airports_df.count())
print("After Deduplication:", airports_silver_df.count())
print("Removed Records:", airports_df.count() - airports_silver_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: The original Airports dataset contained 328 records.
# MAGIC #### After removing exact duplicate records, 324 records remained.
# MAGIC #### A total of 4 exact duplicate records were removed.
# MAGIC #### The original Bronze table remains unchanged.
# MAGIC #### The deduplicated data is stored in airports_silver_df for further cleaning.

# COMMAND ----------

from pyspark.sql.functions import col, sum, when

airports_silver_df.select(
    [
        sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
        for c in airports_silver_df.columns
    ]
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: Missing values remain in IATA_CODE, AIRPORT, CITY, LATITUDE, and LONGITUDE.
# MAGIC #### IATA_CODE, AIRPORT, and CITY contain 6 NULL values each.
# MAGIC #### LATITUDE and LONGITUDE contain 3 NULL values each.
# MAGIC #### STATE, COUNTRY, and both metadata columns have no missing values.

# COMMAND ----------

airports_silver_df.filter(
    col("IATA_CODE").isNull() |
    col("AIRPORT").isNull() |
    col("CITY").isNull() |
    col("LATITUDE").isNull() |
    col("LONGITUDE").isNull()
).select(
    "IATA_CODE",
    "AIRPORT",
    "CITY",
    "STATE",
    "COUNTRY",
    "LATITUDE",
    "LONGITUDE"
).show(20, truncate=False)

# COMMAND ----------

airports_silver_df.filter(
    col("IATA_CODE").isNull() |
    col("AIRPORT").isNull() |
    col("CITY").isNull() |
    col("LATITUDE").isNull() |
    col("LONGITUDE").isNull()
).count()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: A total of 21 airport records contain at least one NULL value.
# MAGIC #### These missing values are distributed across different airport records.
# MAGIC #### The affected records require column-specific investigation before cleaning.
# MAGIC #### No records have been deleted or modified during this inspection.

# COMMAND ----------

airports_silver_df.filter(
    col("IATA_CODE").isNull()
).select(
    "AIRPORT",
    "CITY",
    "STATE",
    "COUNTRY",
    "LATITUDE",
    "LONGITUDE"
).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: Six airport records have missing IATA_CODE values.
# MAGIC #### Airport names, cities, states, countries, and coordinates are available.
# MAGIC #### These records are retained for further investigation and are not deleted.

# COMMAND ----------

airports_silver_df.filter(
    col("AIRPORT").isNull()
).select(
    "IATA_CODE",
    "CITY",
    "STATE",
    "COUNTRY",
    "LATITUDE",
    "LONGITUDE"
).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: Six records have NULL AIRPORT names.
# MAGIC #### All six records have valid IATA_CODE and location details.
# MAGIC #### The missing airport names are retained as NULL to avoid unsupported assumptions.

# COMMAND ----------

airports_silver_df.filter(
    col("CITY").isNull()
).select(
    "IATA_CODE",
    "AIRPORT",
    "STATE",
    "COUNTRY",
    "LATITUDE",
    "LONGITUDE"
).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: Six records have NULL CITY values.
# MAGIC #### All six records have IATA_CODE, AIRPORT, STATE, COUNTRY, and coordinate values.
# MAGIC #### Missing city names are retained as NULL pending reliable reference data.

# COMMAND ----------

airports_silver_df.filter(
    col("LATITUDE").isNull() | col("LONGITUDE").isNull()
).select(
    "IATA_CODE",
    "AIRPORT",
    "CITY",
    "STATE",
    "COUNTRY",
    "LATITUDE",
    "LONGITUDE"
).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: Three airport records have NULL LATITUDE and LONGITUDE values.
# MAGIC #### All three records contain valid airport codes and location details.
# MAGIC #### Missing coordinates are retained as NULL pending reliable reference data.

# COMMAND ----------

spark.table("workspace.default.silver_airports").count()

# COMMAND ----------

# ============================================================
# AIRPORTS – STEP 2: TEXT STANDARDIZATION
# ============================================================

from pyspark.sql.functions import (
    col,
    trim,
    upper,
    regexp_replace
)

# 1. Standardize IATA_CODE
airports_silver_df = airports_silver_df.withColumn(
    "IATA_CODE",
    upper(trim(col("IATA_CODE")))
)

# 2. Standardize STATE and COUNTRY
for column_name in ["STATE", "COUNTRY"]:
    airports_silver_df = airports_silver_df.withColumn(
        column_name,
        upper(trim(col(column_name)))
    )

# 3. Clean AIRPORT and CITY text values
for column_name in ["AIRPORT", "CITY"]:
    airports_silver_df = airports_silver_df.withColumn(
        column_name,
        trim(
            regexp_replace(
                regexp_replace(
                    col(column_name),
                    "\u00A0",
                    " "
                ),
                r"\s+",
                " "
            )
        )
    )

# 4. Verify standardized values
print("========== AIRPORT STANDARDIZATION ==========")

airports_silver_df.select(
    "IATA_CODE",
    "AIRPORT",
    "CITY",
    "STATE",
    "COUNTRY"
).show(10, truncate=False)

print("Total Records:", airports_silver_df.count())

print("=============================================")

# COMMAND ----------

# ============================================================
# AIRPORTS – STEP 3: MISSING VALUES ANALYSIS
# ============================================================

from pyspark.sql.functions import col, sum, when

# Check missing values in all columns
airports_silver_df.select([
    sum(
        when(col(c).isNull(), 1).otherwise(0)
    ).alias(c)
    for c in airports_silver_df.columns
]).show(truncate=False)

# COMMAND ----------

# ============================================================
# AIRPORTS – STEP 3: CHECK DUPLICATE IATA CODES
# ============================================================

duplicate_airport_codes_df = (
    airports_silver_df
    .filter(col("IATA_CODE").isNotNull())
    .groupBy("IATA_CODE")
    .count()
    .filter(col("count") > 1)
)

duplicate_airport_codes_df.show(truncate=False)

# COMMAND ----------

# ============================================================
# AIRPORTS – STEP 5: REMOVE INCORRECT ADK RECORD
# ============================================================

from pyspark.sql.functions import col, coalesce, lit

# Remove only the incorrect ADK record (STATE = PA)
airports_silver_df = airports_silver_df.filter(
    ~coalesce(
        (col("IATA_CODE") == "ADK") & (col("STATE") == "PA"),
        lit(False)
    )
)

# Verify the corrected ADK record
airports_silver_df.filter(
    col("IATA_CODE") == "ADK"
).select(
    "IATA_CODE",
    "AIRPORT",
    "CITY",
    "STATE",
    "COUNTRY",
    "LATITUDE",
    "LONGITUDE"
).show(truncate=False)

# COMMAND ----------

# DBTITLE 1,AIRPORTS – STEP 6: IMPUTE VERIFIED TEXT VALUES
# ============================================================
# AIRPORTS – STEP 6: IMPUTE VERIFIED TEXT VALUES
# ============================================================

from pyspark.sql.functions import col, lit, coalesce, create_map, element_at, count, when

# 1. Missing IATA codes
iata_mapping = {
    "Wilkes-Barre/Scranton International Airport": "AVP",
    "Boise Airport (Boise Air Terminal)": "BOI",
    "Yampa Valley Airport (Yampa Valley Regional)": "HDN",
    "Memphis International Airport": "MEM",
    "General Mitchell International Airport": "MKE",
    "Sawyer International Airport": "MQT"
}

iata_map = create_map(
    *[item for pair in iata_mapping.items() for item in (lit(pair[0]), lit(pair[1]))]
)

airports_silver_df = airports_silver_df.withColumn(
    "IATA_CODE",
    coalesce(col("IATA_CODE"), element_at(iata_map, col("AIRPORT")))
)

# 2. Missing airport names
airport_mapping = {
    "BJI": "Bemidji Regional Airport",
    "BMI": "Central Illinois Regional Airport",
    "FAR": "Hector International Airport",
    "MYR": "Myrtle Beach International Airport",
    "OMA": "Eppley Airfield",
    "PHF": "Newport News/Williamsburg International Airport"
}

airport_map = create_map(
    *[item for pair in airport_mapping.items() for item in (lit(pair[0]), lit(pair[1]))]
)

airports_silver_df = airports_silver_df.withColumn(
    "AIRPORT",
    coalesce(col("AIRPORT"), element_at(airport_map, col("IATA_CODE")))
)

# 3. Missing city names
city_mapping = {
    "CIU": "Sault Ste. Marie",
    "LAW": "Lawton",
    "ORF": "Norfolk",
    "PSG": "Petersburg",
    "SRQ": "Sarasota",
    "SUN": "Hailey"
}

city_map = create_map(
    *[item for pair in city_mapping.items() for item in (lit(pair[0]), lit(pair[1]))]
)

airports_silver_df = airports_silver_df.withColumn(
    "CITY",
    coalesce(col("CITY"), element_at(city_map, col("IATA_CODE")))
)

# 4. Check remaining NULL values
airports_silver_df.select(
    *[
        count(when(col(c).isNull(), c)).alias(c)
        for c in ["IATA_CODE", "AIRPORT", "CITY", "LATITUDE", "LONGITUDE"]
    ]
).show()

# COMMAND ----------

# ============================================================
# AIRPORTS – STEP 7: IDENTIFY MISSING COORDINATES
# ============================================================

airports_silver_df.filter(
    col("LATITUDE").isNull() | col("LONGITUDE").isNull()
).select(
    "IATA_CODE",
    "AIRPORT",
    "CITY",
    "STATE",
    "COUNTRY",
    "LATITUDE",
    "LONGITUDE"
).show(truncate=False)

# COMMAND ----------

# ============================================================
# AIRPORTS – STEP 8: RECOVER AND STANDARDIZE COORDINATES
# ============================================================

from pyspark.sql.functions import col, when, lit, regexp_replace

# 1. Clean corrupted coordinate values and safely convert to DOUBLE
airports_silver_df = (
    airports_silver_df
    .withColumn(
        "LATITUDE",
        regexp_replace(col("LATITUDE"), "^BAD_", "").cast("double")
    )
    .withColumn(
        "LONGITUDE",
        regexp_replace(col("LONGITUDE"), "^BAD_", "").cast("double")
    )
)

# 2. Recover missing LATITUDE values
airports_silver_df = airports_silver_df.withColumn(
    "LATITUDE",
    when(
        (col("IATA_CODE") == "ECP") & col("LATITUDE").isNull(),
        lit(30.358233)
    ).when(
        (col("IATA_CODE") == "PBG") & col("LATITUDE").isNull(),
        lit(44.650944)
    ).when(
        (col("IATA_CODE") == "UST") & col("LATITUDE").isNull(),
        lit(29.959253)
    ).otherwise(col("LATITUDE"))
)

# 3. Recover missing LONGITUDE values
airports_silver_df = airports_silver_df.withColumn(
    "LONGITUDE",
    when(
        (col("IATA_CODE") == "ECP") & col("LONGITUDE").isNull(),
        lit(-85.795617)
    ).when(
        (col("IATA_CODE") == "PBG") & col("LONGITUDE").isNull(),
        lit(-73.468139)
    ).when(
        (col("IATA_CODE") == "UST") & col("LONGITUDE").isNull(),
        lit(-81.339733)
    ).otherwise(col("LONGITUDE"))
)

# 4. Verify recovered coordinates
display(
    airports_silver_df
    .filter(col("IATA_CODE").isin("ECP", "PBG", "UST"))
    .select(
        "IATA_CODE",
        "AIRPORT",
        "CITY",
        "LATITUDE",
        "LONGITUDE"
    )
)

# COMMAND ----------

# ============================================================
# AIRPORTS – STEP 9: FINAL VALIDATION
# ============================================================

from pyspark.sql.functions import col

# 1. Check total airport records
total_airports = airports_silver_df.count()

# 2. Check records with missing coordinates
missing_coordinates = airports_silver_df.filter(
    col("LATITUDE").isNull() | col("LONGITUDE").isNull()
)

missing_count = missing_coordinates.count()

# 3. Display validation results
print("========== AIRPORTS VALIDATION ==========")
print("Total Airports Records:", total_airports)
print("Airports with Missing Coordinates:", missing_count)

# 4. Display any remaining records with missing coordinates
if missing_count > 0:
    print("Records with Missing Coordinates:")
    display(
        missing_coordinates.select(
            "IATA_CODE",
            "AIRPORT",
            "CITY",
            "LATITUDE",
            "LONGITUDE"
        )
    )
else:
    print("SUCCESS: All airports have valid coordinates!")

# 5. Verify recovered airport coordinates
print("========== RECOVERED AIRPORTS ==========")

display(
    airports_silver_df
    .filter(col("IATA_CODE").isin("ECP", "PBG", "UST"))
    .select(
        "IATA_CODE",
        "AIRPORT",
        "CITY",
        "LATITUDE",
        "LONGITUDE"
    )
)

# COMMAND ----------

# DBTITLE 1,Unused airports in dimension
# Airports available in dimension but not used in flights

from pyspark.sql.functions import col

origin_airports = flights_df.select(col("ORIGIN_AIRPORT").alias("IATA_CODE"))
destination_airports = flights_df.select(col("DESTINATION_AIRPORT").alias("IATA_CODE"))

unused_airport_codes = (
    airports_df
    .select("IATA_CODE")
    .distinct()
    .join(
        origin_airports.union(destination_airports).distinct(),
        on="IATA_CODE",
        how="left_anti"
    )
)

print("Airports in Dimension but Not Used in Flights:",
      unused_airport_codes.count())

display(unused_airport_codes)

# COMMAND ----------

# Check airport records with NULL IATA_CODE

display(
    airports_silver_df
    .filter(col("IATA_CODE").isNull())
)

# COMMAND ----------

print(
    "NULL IATA_CODE records:",
    airports_silver_df.filter(col("IATA_CODE").isNull()).count()
)

print(
    "Total distinct airport codes:",
    airports_silver_df.select("IATA_CODE").distinct().count()
)

# COMMAND ----------

from pyspark.sql.functions import count

duplicate_airport_codes = (
    airports_silver_df
    .groupBy("IATA_CODE")
    .agg(count("*").alias("record_count"))
    .filter(col("record_count") > 1)
)

display(duplicate_airport_codes)

# COMMAND ----------

# Inspect duplicate MEM airport records

display(
    airports_silver_df
    .filter(col("IATA_CODE") == "MEM")
)

# COMMAND ----------

# Remove exact duplicate airport records

airports_silver_df = airports_silver_df.dropDuplicates()

print("Records after removing exact duplicates:",
      airports_silver_df.count())

print("Distinct IATA Codes:",
      airports_silver_df.select("IATA_CODE").distinct().count())

# COMMAND ----------

# DBTITLE 1,AIRPORTS – FINAL STEP: SAVE SILVER TABLE
# ============================================================
# AIRPORTS – STEP 10: SAVE FINAL SILVER TABLE
# ============================================================

airports_silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.silver_airports")

print("SUCCESS: Silver Airports table saved successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC # AIRPORTS – DATA QUALITY AND CLEANING
# MAGIC
# MAGIC ## DUPLICATE REMOVAL
# MAGIC
# MAGIC - Original records: 328.
# MAGIC - Identified and removed 4 exact duplicate records.
# MAGIC - Records after initial deduplication: 324.
# MAGIC - Stored the deduplicated data in airports_silver_df.
# MAGIC - Preserved the original Bronze table.
# MAGIC - During final validation, identified one additional exact duplicate MEM record.
# MAGIC - Verified that both MEM records had identical airport details, coordinates, ingestion timestamp, and source file.
# MAGIC - Removed the additional duplicate MEM record.
# MAGIC - Final records after duplicate removal: 322.
# MAGIC - Final distinct IATA codes: 322.
# MAGIC
# MAGIC ## MISSING VALUES INSPECTION
# MAGIC
# MAGIC - Identified 21 records containing at least one NULL value.
# MAGIC - Found 6 NULL values in IATA_CODE.
# MAGIC - Found 6 NULL values in AIRPORT.
# MAGIC - Found 6 NULL values in CITY.
# MAGIC - Found 3 records with missing LATITUDE and LONGITUDE.
# MAGIC
# MAGIC ## MISSING VALUE CORRECTION
# MAGIC
# MAGIC - Identified and filled 6 missing IATA_CODE values using airport information.
# MAGIC - Identified and filled 6 missing AIRPORT names using IATA_CODE.
# MAGIC - Identified and filled 6 missing CITY values using available airport information.
# MAGIC - Identified 3 airports with missing geographic coordinates: ECP, PBG, and UST.
# MAGIC - Recovered the verified LATITUDE and LONGITUDE values for all 3 airports.
# MAGIC - Preserved all 3 airport records instead of dropping them.
# MAGIC - Verified that no airport records have missing coordinates.
# MAGIC
# MAGIC ## TEXT STANDARDIZATION
# MAGIC
# MAGIC - Removed leading and trailing spaces from text columns.
# MAGIC - Converted IATA_CODE values to uppercase.
# MAGIC - Standardized STATE and COUNTRY values to uppercase.
# MAGIC - Cleaned unnecessary whitespace from AIRPORT and CITY values.
# MAGIC
# MAGIC ## INVALID RECORD REMOVAL
# MAGIC
# MAGIC - Identified an incorrect ADK airport record with STATE = PA.
# MAGIC - Removed the incorrect ADK record.
# MAGIC - Preserved the valid airport information.
# MAGIC
# MAGIC ## COORDINATE DATA CLEANING
# MAGIC
# MAGIC - Identified malformed LATITUDE values containing the BAD_ prefix.
# MAGIC - Removed the invalid BAD_ prefix from coordinate values.
# MAGIC - Converted LATITUDE and LONGITUDE columns into DOUBLE data type.
# MAGIC - Used safe conversion to handle malformed coordinate values.
# MAGIC
# MAGIC ## FINAL DATA QUALITY VALIDATION
# MAGIC
# MAGIC - Final airport records: 322.
# MAGIC - Final distinct IATA codes: 322.
# MAGIC - NULL IATA_CODE records: 0.
# MAGIC - Duplicate IATA_CODE records: 0.
# MAGIC - Airports with missing coordinates: 0.
# MAGIC - Successfully recovered coordinates for ECP, PBG, and UST.
# MAGIC - Preserved valid airport records and original Bronze data.

# COMMAND ----------

# MAGIC %md
# MAGIC # Working Airlines Dataset

# COMMAND ----------

airlines_silver_df = airlines_df.dropDuplicates()

print("Original Records:", airlines_df.count())
print("After Deduplication:", airlines_silver_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: The Airlines dataset contains 14 records.
# MAGIC #### No exact duplicate records were found.
# MAGIC #### All original records are retained in airlines_silver_df.

# COMMAND ----------

from pyspark.sql.functions import col, count, when

airlines_silver_df.select([
    count(when(col(c).isNull(), c)).alias(c)
    for c in ["IATA_CODE", "AIRLINE"]
]).show()

# COMMAND ----------

airlines_silver_df.filter(
    col("IATA_CODE").isNull() | col("AIRLINE").isNull()
).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: Two records contain missing values.
# MAGIC #### One record has a NULL AIRLINE value with IATA_CODE 'ua'.
# MAGIC #### One record has a NULL IATA_CODE value for American Airlines Inc.
# MAGIC #### Both records are retained without assuming missing values.

# COMMAND ----------

airlines_silver_df.groupBy("IATA_CODE") \
    .count() \
    .filter(col("count") > 1) \
    .show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: The IATA_CODE 'ua' appears in 10 records.
# MAGIC #### The code is associated with multiple airline names.
# MAGIC #### This inconsistency may cause incorrect JOIN results.

# COMMAND ----------

airlines_silver_df.filter(
    col("IATA_CODE") == "ua"
).select(
    "IATA_CODE",
    "AIRLINE"
).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: The IATA_CODE 'ua' is incorrectly associated with 10 different records.
# MAGIC #### Multiple airline names share the same code.
# MAGIC #### The original records are retained to avoid losing source information.
# MAGIC #### Airline code mapping requires validation against a trusted reference.

# COMMAND ----------

spark.table("workspace.default.silver_airlines").count()

# COMMAND ----------

# ============================================================
# AIRLINES – STEP 5: TEXT STANDARDIZATION
# ============================================================

from pyspark.sql.functions import col, trim, upper

# Standardize IATA_CODE
airlines_silver_df = airlines_silver_df.withColumn(
    "IATA_CODE",
    upper(trim(col("IATA_CODE")))
)

# Remove extra spaces from AIRLINE names
airlines_silver_df = airlines_silver_df.withColumn(
    "AIRLINE",
    trim(col("AIRLINE"))
)

# COMMAND ----------

# ============================================================
# AIRLINES – STEP 6: CHECK BLANK TEXT VALUES
# ============================================================

from pyspark.sql.functions import col, trim

airlines_silver_df.filter(
    (trim(col("IATA_CODE")) == "") |
    (trim(col("AIRLINE")) == "")
).show(truncate=False)

# COMMAND ----------


airlines_silver_df.orderBy("IATA_CODE").show(
    20,
    truncate=False
)

# COMMAND ----------

# ============================================================
# AIRLINES – STEP 3: CORRECT IATA CODES AND MISSING AIRLINE
# ============================================================

from pyspark.sql.functions import col, when, lower, trim

airline_mapping = {
    "skywest airlines inc.": "OO",
    "atlantic southeast airlines": "EV",
    "american eagle airlines inc.": "MQ",
    "southwest airlines co.": "WN",
    "us airways inc.": "US",
    "alaska airlines inc.": "AS",
    "delta air lines inc.": "DL",
    "frontier airlines inc.": "F9",
    "virgin america": "VX",
    "american airlines inc.": "AA",
    "united air lines inc.": "UA"
}

airlines_silver_df = airlines_silver_df.withColumn(
    "AIRLINE",
    when(
        (col("IATA_CODE") == "UA") & col("AIRLINE").isNull(),
        "United Air Lines Inc."
    ).otherwise(col("AIRLINE"))
)

for airline_name, airline_code in airline_mapping.items():
    airlines_silver_df = airlines_silver_df.withColumn(
        "IATA_CODE",
        when(
            lower(trim(col("AIRLINE"))) == airline_name,
            airline_code
        ).otherwise(col("IATA_CODE"))
    )

# COMMAND ----------

airlines_silver_df.orderBy("IATA_CODE").select(
    "IATA_CODE", "AIRLINE"
).show(20, truncate=False)

# COMMAND ----------

# ============================================================
# AIRLINES – STEP 4: FINAL NULL VALIDATION
# ============================================================

from pyspark.sql.functions import col, count, when

airlines_silver_df.select(
    count(when(col("IATA_CODE").isNull(), 1)).alias("NULL_IATA_CODE"),
    count(when(col("AIRLINE").isNull(), 1)).alias("NULL_AIRLINE")
).show()

# COMMAND ----------

# ============================================================
# AIRLINES – RECHECK: MISSING AIRLINE IMPUTATION
# ============================================================

print("ORIGINAL BRONZE RECORD:")

airlines_df.filter(
    col("AIRLINE").isNull()
).select(
    "IATA_CODE",
    "AIRLINE",
    "ingestion_timestamp",
    "source_file"
).show(truncate=False)


print("CORRECTED SILVER RECORD:")

airlines_silver_df.filter(
    col("AIRLINE") == "United Air Lines Inc."
).select(
    "IATA_CODE",
    "AIRLINE",
    "ingestion_timestamp",
    "source_file"
).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC DUPLICATE REMOVAL
# MAGIC
# MAGIC - Original records: 14.
# MAGIC
# MAGIC - Checked for exact duplicate records.
# MAGIC
# MAGIC - No exact duplicate records were found.
# MAGIC
# MAGIC - Retained all 14 original records in airlines_silver_df.
# MAGIC
# MAGIC
# MAGIC
# MAGIC MISSING VALUES INSPECTION
# MAGIC
# MAGIC - Identified 2 records containing missing values.
# MAGIC
# MAGIC - Found 1 NULL AIRLINE value with IATA_CODE 'ua'.
# MAGIC
# MAGIC - Found 1 NULL IATA_CODE value for American Airlines Inc.
# MAGIC
# MAGIC - Investigated the missing values before applying corrections.
# MAGIC
# MAGIC
# MAGIC
# MAGIC DUPLICATE IATA_CODE INVESTIGATION
# MAGIC
# MAGIC - Identified IATA_CODE 'ua' appearing in 10 records.
# MAGIC
# MAGIC - Found multiple different airline names associated with the same code.
# MAGIC
# MAGIC - Identified inconsistent airline-code mappings.
# MAGIC
# MAGIC - Used trusted airline reference information to validate airline codes.
# MAGIC
# MAGIC
# MAGIC
# MAGIC CODE STANDARDIZATION AND MAPPING
# MAGIC
# MAGIC - Removed leading and trailing spaces from airline names.
# MAGIC
# MAGIC - Converted IATA_CODE values to uppercase.
# MAGIC
# MAGIC - Corrected airline codes using validated airline name-to-code mappings.
# MAGIC
# MAGIC - Standardized airline names and their corresponding IATA codes.
# MAGIC
# MAGIC
# MAGIC
# MAGIC MISSING VALUE IMPUTATION
# MAGIC
# MAGIC - Imputed missing AIRLINE as 'United Air Lines Inc.' using the verified UA mapping.
# MAGIC
# MAGIC - Imputed missing IATA_CODE as 'AA' for American Airlines Inc.
# MAGIC
# MAGIC - Preserved all 14 airline records.
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC # Working with Flights Dataset

# COMMAND ----------

flights_silver_df = spark.table("workspace.default.bronze_flights")
print("Flights Records:", flights_silver_df.count())

# COMMAND ----------

flights_silver_df.printSchema()

# COMMAND ----------

flights_silver_df = flights_silver_df.dropDuplicates()

print("Original Records:", flights_df.count())
print("After Deduplication:", flights_silver_df.count())
print("Removed Records:", flights_df.count() - flights_silver_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: The Flights dataset contains 1,048,575 records.
# MAGIC #### No exact duplicate records were found.
# MAGIC #### All original records are retained in flights_silver_df.
# MAGIC #### The original Bronze table remains unchanged.

# COMMAND ----------

from pyspark.sql.functions import count, when, col

flights_silver_df.select([
    count(when(col(c).isNull(), c)).alias(c)
    for c in flights_silver_df.columns
]).show(truncate=False)

# COMMAND ----------


from pyspark.sql.functions import col, upper, trim

# Standardize AIRLINE codes

flights_silver_df = flights_silver_df.withColumn(
    "AIRLINE",
    upper(trim(col("AIRLINE")))
)

# Verify standardized airline codes

display(
    flights_silver_df
    .filter(col("AIRLINE") == "AS")
    .groupBy("AIRLINE")
    .count()
)


# COMMAND ----------


# Check unmatched airline codes after standardization

flight_codes = (
    flights_silver_df
    .select("AIRLINE")
    .distinct()
)

airline_codes = (
    airlines_silver_df
    .select(col("IATA_CODE").alias("AIRLINE"))
    .distinct()
)

unmatched_codes = flight_codes.join(
    airline_codes,
    on="AIRLINE",
    how="left_anti"
)

print("Unmatched airline codes after standardization:")
display(unmatched_codes)


# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC
# MAGIC ### AIRLINE CODE STANDARDIZATION
# MAGIC
# MAGIC - Identified inconsistent casing in airline codes.
# MAGIC - Found both 'AS' and 'as' in the AIRLINE column.
# MAGIC - Standardized airline codes using upper() and trim().
# MAGIC - Both values now consistently appear as 'AS'.
# MAGIC - All distinct flight airline codes match the Airlines dataset.
# MAGIC - No unmatched airline codes remain after standardization.
# MAGIC - All flight records are preserved.
# MAGIC

# COMMAND ----------

flights_silver_df.groupBy("CANCELLED") \
    .count() \
    .orderBy("CANCELLED") \
    .show()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: 1,008,048 flights were not cancelled.
# MAGIC #### A total of 40,527 flights were cancelled.
# MAGIC #### Cancellation status is available for all records.

# COMMAND ----------

from pyspark.sql.functions import count, when, col

flights_silver_df.groupBy(
    "CANCELLED"
).agg(
    count(when(col("CANCELLATION_REASON").isNull(), True)).alias("NULL_REASONS"),
    count(when(col("CANCELLATION_REASON").isNotNull(), True)).alias("AVAILABLE_REASONS")
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: All 40,527 cancelled flights have a cancellation reason.
# MAGIC #### All 1,008,048 non-cancelled flights have NULL cancellation reasons.
# MAGIC #### The NULL values are expected and do not require replacement.

# COMMAND ----------

flights_silver_df.filter(
    col("TAIL_NUMBER").isNull()
).select(
    "AIRLINE",
    "FLIGHT_NUMBER",
    "ORIGIN_AIRPORT",
    "DESTINATION_AIRPORT",
    "CANCELLED"
).show(10, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import count, when, col
flights_silver_df.groupBy("CANCELLED").agg(
    count(when(col("TAIL_NUMBER").isNull(), True)).alias("NULL_TAIL_NUMBER"),
    count("*").alias("TOTAL_FLIGHTS")
).show()

# COMMAND ----------

from pyspark.sql.functions import expr

flights_silver_df = flights_silver_df.withColumn(
    "FLIGHT_DATE",
    expr("""
        try_cast(
            concat(
                YEAR, '-',
                lpad(cast(MONTH as string), 2, '0'), '-',
                lpad(cast(DAY as string), 2, '0')
            ) AS DATE
        )
    """)
)

flights_silver_df.select(
    "YEAR",
    "MONTH",
    "DAY",
    "FLIGHT_DATE"
).show(10, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import count, when, col

flights_silver_df.select(
    count("*").alias("TOTAL_RECORDS"),
    count(when(col("FLIGHT_DATE").isNull(), True)).alias("NULL_FLIGHT_DATE")
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: Two records contain the non-numeric value '31/12/2025'.
# MAGIC #### These values cannot be converted into integers.

# COMMAND ----------

flights_silver_df = flights_silver_df.filter(
    col("DEPARTURE_TIME").isNull() |
    (col("DEPARTURE_TIME") != "31/12/2025")
)

print("Remaining Records:", flights_silver_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: Exactly 2 records containing invalid DEPARTURE_TIME values were removed.
# MAGIC #### The remaining dataset contains 1,048,573 records.
# MAGIC #### Original NULL DEPARTURE_TIME values were preserved.

# COMMAND ----------

from pyspark.sql.functions import expr

flights_silver_df = flights_silver_df.withColumn(
    "DEPARTURE_TIME_INT",
    expr("try_cast(DEPARTURE_TIME AS INT)")
)

flights_silver_df.select(
    "DEPARTURE_TIME",
    "DEPARTURE_TIME_INT"
).show(10, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: DEPARTURE_TIME was successfully converted into an integer column.
# MAGIC #### Sample records confirm that the original and converted values match.

# COMMAND ----------

flights_silver_df.select(
    count("*").alias("TOTAL_RECORDS"),
    count(when(col("DEPARTURE_TIME_INT").isNull(), True)).alias("NULL_VALUES")
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: The dataset contains 39,515 NULL values in DEPARTURE_TIME_INT.

# COMMAND ----------

from pyspark.sql.functions import col, when, count

departure_time_report = flights_silver_df.agg(
    count("*").alias("TOTAL_RECORDS"),

    count(
        when(col("DEPARTURE_TIME_INT").isNull(), True)
    ).alias("NULL_VALUES"),

    count(
        when(
            (col("DEPARTURE_TIME_INT") % 100) > 59,
            True
        )
    ).alias("INVALID_MINUTES"),

    count(
        when(
            col("DEPARTURE_TIME_INT") > 2400,
            True
        )
    ).alias("ABOVE_2400"),

    count(
        when(
            col("DEPARTURE_TIME_INT") == 2400,
            True
        )
    ).alias("MIDNIGHT_2400")
)

display(departure_time_report)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: 69 records contain DEPARTURE_TIME_INT equal to 2400.
# MAGIC #### These records require further investigation before deciding how to handle them.

# COMMAND ----------

display(
    flights_silver_df
    .filter(col("DEPARTURE_TIME_INT") == 2400)
    .select(
        "YEAR",
        "MONTH",
        "DAY",
        "AIRLINE",
        "FLIGHT_NUMBER",
        "ORIGIN_AIRPORT",
        "DESTINATION_AIRPORT",
        "SCHEDULED_DEPARTURE",
        "DEPARTURE_TIME",
        "DEPARTURE_TIME_INT"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: A total of 69 records contain DEPARTURE_TIME value 2400.
# MAGIC #### The value 2400 represents a possible midnight departure time.
# MAGIC #### These records are retained to avoid unnecessary data loss.
# MAGIC #### Original DEPARTURE_TIME values are preserved without modification.

# COMMAND ----------

display(
    flights_silver_df
    .filter(col("DEPARTURE_TIME").isNull())
    .groupBy("CANCELLED")
    .count()
    .orderBy("CANCELLED")
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: All 39,515 records with NULL DEPARTURE_TIME belong to cancelled flights.
# MAGIC #### No non-cancelled flights have missing DEPARTURE_TIME values.
# MAGIC #### NULL values are retained because cancelled flights have no actual departure time.

# COMMAND ----------

# Inspecting the data type and sample values of ARRIVAL_TIME.

flights_silver_df.select("ARRIVAL_TIME").printSchema()

display(
    flights_silver_df.select("ARRIVAL_TIME").limit(10)
)

# COMMAND ----------

# Checking NULL values and invalid time formats in ARRIVAL_TIME.

display(
    flights_silver_df.agg(
        count("*").alias("TOTAL_RECORDS"),
        count(
            when(col("ARRIVAL_TIME").isNull(), True)
        ).alias("NULL_VALUES"),
        count(
            when(
                (col("ARRIVAL_TIME") > 2359) |
                ((col("ARRIVAL_TIME") % 100) > 59),
                True
            )
        ).alias("INVALID_TIME_VALUES")
    )
)

# COMMAND ----------

# Identifying distinct invalid ARRIVAL_TIME values and their frequencies.

display(
    flights_silver_df
    .filter(
        (col("ARRIVAL_TIME") > 2359) |
        ((col("ARRIVAL_TIME") % 100) > 59)
    )
    .groupBy("ARRIVAL_TIME")
    .count()
    .orderBy("ARRIVAL_TIME")
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: A total of 361 records contain ARRIVAL_TIME value 2400.
# MAGIC #### These records are retained as they may represent midnight arrivals.
# MAGIC #### No records are deleted or modified during this validation.

# COMMAND ----------

# Observation: Investigating NULL ARRIVAL_TIME values by cancellation status.

display(
    flights_silver_df
    .filter(col("ARRIVAL_TIME").isNull())
    .groupBy("CANCELLED")
    .count()
    .orderBy("CANCELLED")
)

# COMMAND ----------

# Observation: Investigating 769 non-cancelled flights with NULL ARRIVAL_TIME.

display(
    flights_silver_df
    .filter(
        (col("ARRIVAL_TIME").isNull()) &
        (col("CANCELLED") == 0)
    )
    .select(
        "YEAR",
        "MONTH",
        "DAY",
        "AIRLINE",
        "FLIGHT_NUMBER",
        "ORIGIN_AIRPORT",
        "DESTINATION_AIRPORT",
        "DEPARTURE_TIME",
        "ARRIVAL_TIME",
        "DIVERTED",
        "CANCELLED"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: 41,296 records contain NULL ARRIVAL_TIME values.
# MAGIC #### 40,527 records belong to cancelled flights.
# MAGIC #### 769 records belong to diverted flights.
# MAGIC #### Missing arrival times are explained by cancellation or diversion.
# MAGIC #### All records are preserved without modification.

# COMMAND ----------

#### Check NULL DEPARTURE_DELAY records against cancellation status.

display(
    flights_silver_df
    .filter(col("DEPARTURE_DELAY").isNull())
    .groupBy("CANCELLED")
    .count()
    .orderBy("CANCELLED")
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: 39,515 records contain NULL DEPARTURE_DELAY values.
# MAGIC #### All records belong to cancelled flights.
# MAGIC #### Negative delay values represent early departures and are valid.
# MAGIC #### All records are preserved without modification.

# COMMAND ----------

#### Check NULL ARRIVAL_DELAY records against cancellation status.

display(
    flights_silver_df
    .filter(col("ARRIVAL_DELAY").isNull())
    .groupBy("CANCELLED")
    .count()
    .orderBy("CANCELLED")
)

# COMMAND ----------

#### Investigate NULL ARRIVAL_DELAY values in non-cancelled flights.

display(
    flights_silver_df
    .filter(
        col("ARRIVAL_DELAY").isNull() &
        (col("CANCELLED") == 0)
    )
    .groupBy("DIVERTED")
    .count()
    .orderBy("DIVERTED")
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: 43,071 records contain NULL ARRIVAL_DELAY values.
# MAGIC #### 40,527 records belong to cancelled flights.
# MAGIC #### 2,544 records belong to diverted flights.
# MAGIC #### Missing arrival delays are explained by cancellation or diversion.
# MAGIC #### Negative delay values represent early arrivals and are valid.
# MAGIC #### All records are preserved without modification.

# COMMAND ----------

#### Check NULL TAXI_OUT records against cancellation status.

display(
    flights_silver_df
    .filter(col("TAXI_OUT").isNull())
    .groupBy("CANCELLED")
    .count()
    .orderBy("CANCELLED")
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: 40,229 records contain NULL TAXI_OUT values.
# MAGIC #### All records belong to cancelled flights.
# MAGIC #### Missing TAXI_OUT values are expected for cancelled flights.
# MAGIC #### All records are preserved without modification.

# COMMAND ----------

#### Check NULL TAXI_IN records against cancellation status.

display(
    flights_silver_df
    .filter(col("TAXI_IN").isNull())
    .groupBy("CANCELLED")
    .count()
    .orderBy("CANCELLED")
)

# COMMAND ----------

#### Investigate NULL TAXI_IN values in non-cancelled flights.

display(
    flights_silver_df
    .filter(
        col("TAXI_IN").isNull() &
        (col("CANCELLED") == 0)
    )
    .groupBy("DIVERTED")
    .count()
    .orderBy("DIVERTED")
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: 41,296 records contain NULL TAXI_IN values.
# MAGIC #### 40,527 records belong to cancelled flights.
# MAGIC #### 769 records belong to diverted flights.
# MAGIC #### Missing TAXI_IN values are explained by cancellation or diversion.
# MAGIC #### All records are preserved without modification.

# COMMAND ----------

#### Check NULL ELAPSED_TIME records against cancellation status.

display(
    flights_silver_df
    .filter(col("ELAPSED_TIME").isNull())
    .groupBy("CANCELLED")
    .count()
    .orderBy("CANCELLED")
)

# COMMAND ----------

#### Investigate NULL ELAPSED_TIME values in non-cancelled flights.

display(
    flights_silver_df
    .filter(
        col("ELAPSED_TIME").isNull() &
        (col("CANCELLED") == 0)
    )
    .groupBy("DIVERTED")
    .count()
    .orderBy("DIVERTED")
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: 43,071 records contain NULL ELAPSED_TIME values.
# MAGIC #### 40,527 records belong to cancelled flights.
# MAGIC #### 2,544 records belong to diverted flights.
# MAGIC #### Missing ELAPSED_TIME values are explained by cancellation or diversion.
# MAGIC #### All records are preserved without modification.

# COMMAND ----------

#### Check NULL AIR_TIME records against cancellation status.

display(
    flights_silver_df
    .filter(col("AIR_TIME").isNull())
    .groupBy("CANCELLED")
    .count()
    .orderBy("CANCELLED")
)

# COMMAND ----------

#### Investigate NULL AIR_TIME values in non-cancelled flights.

display(
    flights_silver_df
    .filter(
        col("AIR_TIME").isNull() &
        (col("CANCELLED") == 0)
    )
    .groupBy("DIVERTED")
    .count()
    .orderBy("DIVERTED")
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: 43,071 records contain NULL AIR_TIME values.
# MAGIC #### 40,527 records belong to cancelled flights.
# MAGIC #### 2,544 records belong to diverted flights.
# MAGIC #### Missing AIR_TIME values are explained by cancellation or diversion.
# MAGIC #### All records are preserved without modification.

# COMMAND ----------

#### Check NULL WHEELS_OFF records against cancellation status.

display(
    flights_silver_df
    .filter(col("WHEELS_OFF").isNull())
    .groupBy("CANCELLED")
    .count()
    .orderBy("CANCELLED")
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: 40,229 records contain NULL WHEELS_OFF values.
# MAGIC #### All records belong to cancelled flights.
# MAGIC #### Missing WHEELS_OFF values are expected for cancelled flights.
# MAGIC #### All records are preserved without modification.

# COMMAND ----------

#### Check NULL WHEELS_ON records against cancellation status.

display(
    flights_silver_df
    .filter(col("WHEELS_ON").isNull())
    .groupBy("CANCELLED")
    .count()
    .orderBy("CANCELLED")
)

# COMMAND ----------

#### Investigate NULL WHEELS_ON values in non-cancelled flights.

display(
    flights_silver_df
    .filter(
        col("WHEELS_ON").isNull() &
        (col("CANCELLED") == 0)
    )
    .groupBy("DIVERTED")
    .count()
    .orderBy("DIVERTED")
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: 41,296 records contain NULL WHEELS_ON values.
# MAGIC #### 40,527 records belong to cancelled flights.
# MAGIC #### 769 records belong to diverted flights.
# MAGIC #### Missing WHEELS_ON values are explained by cancellation or diversion.
# MAGIC #### All records are preserved without modification.

# COMMAND ----------

#### Check NULL SCHEDULED_TIME records.

display(
    flights_silver_df
    .filter(col("SCHEDULED_TIME").isNull())
    .select(
        "AIRLINE",
        "FLIGHT_NUMBER",
        "CANCELLED",
        "DIVERTED"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: 2 records contain NULL SCHEDULED_TIME values.
# MAGIC #### Both records belong to cancelled flights.
# MAGIC #### Missing values are preserved without modification.

# COMMAND ----------

#### Validate SCHEDULED_ARRIVAL values.

display(
    flights_silver_df.agg(
        count("*").alias("TOTAL_RECORDS"),
        count(when(col("SCHEDULED_ARRIVAL").isNull(), True)).alias("NULL_VALUES"),
        count(
            when(
                (col("SCHEDULED_ARRIVAL") > 2359) |
                ((col("SCHEDULED_ARRIVAL") % 100) > 59),
                True
            )
        ).alias("INVALID_TIME_VALUES")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: No NULL values found in SCHEDULED_ARRIVAL.
# MAGIC #### No invalid time values found.
# MAGIC #### All records are preserved without modification.

# COMMAND ----------

#### Validate SCHEDULED_DEPARTURE values.

display(
    flights_silver_df.agg(
        count("*").alias("TOTAL_RECORDS"),
        count(when(col("SCHEDULED_DEPARTURE").isNull(), True)).alias("NULL_VALUES"),
        count(
            when(
                (col("SCHEDULED_DEPARTURE") > 2359) |
                ((col("SCHEDULED_DEPARTURE") % 100) > 59),
                True
            )
        ).alias("INVALID_TIME_VALUES")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: No NULL values found in SCHEDULED_DEPARTURE.
# MAGIC #### No invalid time values found.
# MAGIC #### All records are preserved without modification.

# COMMAND ----------

#### Validate DISTANCE values.

display(
    flights_silver_df.agg(
        count("*").alias("TOTAL_RECORDS"),
        count(when(col("DISTANCE").isNull(), True)).alias("NULL_VALUES"),
        count(when(col("DISTANCE") <= 0, True)).alias("NON_POSITIVE_VALUES")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: No NULL values found in DISTANCE.
# MAGIC #### No zero or negative distance values found.
# MAGIC #### All records are preserved without modification.

# COMMAND ----------

#### Validate FLIGHT_NUMBER values.

display(
    flights_silver_df.agg(
        count("*").alias("TOTAL_RECORDS"),
        count(when(col("FLIGHT_NUMBER").isNull(), True)).alias("NULL_VALUES"),
        count(when(col("FLIGHT_NUMBER") <= 0, True)).alias("NON_POSITIVE_VALUES")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: No NULL values found in FLIGHT_NUMBER.
# MAGIC #### No zero or negative flight numbers found.
# MAGIC #### All records are preserved without modification.

# COMMAND ----------

#### Check NULL TAIL_NUMBER records against cancellation status.

display(
    flights_silver_df
    .filter(col("TAIL_NUMBER").isNull())
    .groupBy("CANCELLED")
    .count()
    .orderBy("CANCELLED")
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: 7,750 records contain NULL TAIL_NUMBER values.
# MAGIC #### All records belong to cancelled flights.
# MAGIC #### Missing TAIL_NUMBER values are expected for cancelled flights.
# MAGIC #### All records are preserved without modification.

# COMMAND ----------

#### Check CANCELLATION_REASON values against cancellation status.

display(
    flights_silver_df
    .groupBy("CANCELLED")
    .agg(
        count("*").alias("TOTAL_RECORDS"),
        count(when(col("CANCELLATION_REASON").isNull(), True)).alias("NULL_VALUES")
    )
    .orderBy("CANCELLED")
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: 1,008,046 records contain NULL CANCELLATION_REASON values.
# MAGIC #### All NULL values belong to non-cancelled flights.
# MAGIC #### All 40,527 cancelled flights have a recorded cancellation reason.
# MAGIC #### NULL values are expected for non-cancelled flights.
# MAGIC #### All records are preserved without modification.

# COMMAND ----------

#### Check AIR_SYSTEM_DELAY values against cancellation status.

display(
    flights_silver_df
    .groupBy("CANCELLED")
    .agg(
        count("*").alias("TOTAL_RECORDS"),
        count(when(col("AIR_SYSTEM_DELAY").isNull(), True)).alias("NULL_VALUES")
    )
    .orderBy("CANCELLED")
)

# COMMAND ----------

#### Investigate NULL AIR_SYSTEM_DELAY values in non-cancelled flights.

display(
    flights_silver_df
    .filter(
        (col("CANCELLED") == 0) &
        col("AIR_SYSTEM_DELAY").isNull()
    )
    .agg(
        count("*").alias("TOTAL_NULL_RECORDS"),
        count(when(col("DEPARTURE_DELAY").isNull(), True)).alias("NULL_DEPARTURE_DELAY"),
        count(when(col("ARRIVAL_DELAY").isNull(), True)).alias("NULL_ARRIVAL_DELAY"),
        count(when(col("DIVERTED") == 1, True)).alias("DIVERTED_FLIGHTS")
    )
)

# COMMAND ----------

#### Investigate NULL AIR_SYSTEM_DELAY across all delay-cause columns.

display(
    flights_silver_df
    .filter(
        (col("CANCELLED") == 0) &
        col("AIR_SYSTEM_DELAY").isNull() &
        (col("DIVERTED") == 0)
    )
    .agg(
        count("*").alias("TOTAL_RECORDS"),
        count(when(col("SECURITY_DELAY").isNull(), True)).alias("NULL_SECURITY_DELAY"),
        count(when(col("AIRLINE_DELAY").isNull(), True)).alias("NULL_AIRLINE_DELAY"),
        count(when(col("LATE_AIRCRAFT_DELAY").isNull(), True)).alias("NULL_LATE_AIRCRAFT_DELAY"),
        count(when(col("WEATHER_DELAY").isNull(), True)).alias("NULL_WEATHER_DELAY")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: 820,045 records contain NULL AIR_SYSTEM_DELAY values.
# MAGIC #### 40,527 NULL records belong to cancelled flights.
# MAGIC #### 779,518 NULL records belong to non-cancelled flights.
# MAGIC #### Among these, 2,544 records are diverted flights with NULL ARRIVAL_DELAY.
# MAGIC #### These 2,544 records also have NULL AIR_SYSTEM_DELAY.
# MAGIC #### The remaining 776,974 records have NULL values across all five delay-cause columns.
# MAGIC #### These columns are AIR_SYSTEM_DELAY, SECURITY_DELAY, AIRLINE_DELAY, LATE_AIRCRAFT_DELAY, and WEATHER_DELAY.
# MAGIC #### Missing delay-cause information is preserved without modification.

# COMMAND ----------

#### Analyze departure and arrival delay patterns in records with missing delay causes.

display(
    flights_silver_df
    .filter(
        (col("CANCELLED") == 0) &
        (col("DIVERTED") == 0) &
        col("AIR_SYSTEM_DELAY").isNull()
    )
    .agg(
        count("*").alias("TOTAL_RECORDS"),
        count(when(col("DEPARTURE_DELAY") > 0, True)).alias("DEPARTURE_DELAYED"),
        count(when(col("ARRIVAL_DELAY") > 0, True)).alias("ARRIVAL_DELAYED"),
        count(when(col("DEPARTURE_DELAY") <= 0, True)).alias("DEPARTURE_ON_TIME_OR_EARLY"),
        count(when(col("ARRIVAL_DELAY") <= 0, True)).alias("ARRIVAL_ON_TIME_OR_EARLY")
    )
)

# COMMAND ----------

# DBTITLE 1,Analyze delay duration where delay causes are NULL
#### Analyze delay duration where all five delay-cause columns are NULL.

from pyspark.sql.functions import avg, max, min

display(
    flights_silver_df
    .filter(
        (col("CANCELLED") == 0) &
        (col("DIVERTED") == 0) &
        col("AIR_SYSTEM_DELAY").isNull() &
        (col("DEPARTURE_DELAY") > 0)
    )
    .agg(
        count("*").alias("DELAYED_FLIGHTS"),
        avg("DEPARTURE_DELAY").alias("AVG_DEPARTURE_DELAY"),
        max("DEPARTURE_DELAY").alias("MAX_DEPARTURE_DELAY"),
        min("DEPARTURE_DELAY").alias("MIN_DEPARTURE_DELAY")
    )
)

# COMMAND ----------

#### Analyze arrival delay duration where all five delay-cause columns are NULL.

display(
    flights_silver_df
    .filter(
        (col("CANCELLED") == 0) &
        (col("DIVERTED") == 0) &
        col("AIR_SYSTEM_DELAY").isNull() &
        (col("ARRIVAL_DELAY") > 0)
    )
    .agg(
        count("*").alias("DELAYED_FLIGHTS"),
        avg("ARRIVAL_DELAY").alias("AVG_ARRIVAL_DELAY"),
        max("ARRIVAL_DELAY").alias("MAX_ARRIVAL_DELAY"),
        min("ARRIVAL_DELAY").alias("MIN_ARRIVAL_DELAY")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: All five delay-cause columns contain NULL values in the same 776,974 records.
# MAGIC #### These records belong to non-cancelled and non-diverted flights.
# MAGIC #### 211,174 flights have positive DEPARTURE_DELAY values.
# MAGIC #### Average departure delay is approximately 8.82 minutes.
# MAGIC #### Maximum departure delay is 72 minutes.
# MAGIC #### 195,600 flights have positive ARRIVAL_DELAY values.
# MAGIC #### Average arrival delay is approximately 6.44 minutes.
# MAGIC #### Maximum arrival delay is 14 minutes.
# MAGIC #### Actual delay causes are unavailable for these records.
# MAGIC #### Missing values are preserved without imputation or replacement.

# COMMAND ----------

#### Validate DIVERTED values.

display(
    flights_silver_df.agg(
        count("*").alias("TOTAL_RECORDS"),
        count(when(col("DIVERTED").isNull(), True)).alias("NULL_VALUES"),
        count(
            when(~col("DIVERTED").isin(0, 1), True)
        ).alias("INVALID_VALUES")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: No NULL values found in DIVERTED.
# MAGIC #### All values are valid binary flags (0 or 1).
# MAGIC #### All records are preserved without modification.

# COMMAND ----------

#### Validate CANCELLED values.

display(
    flights_silver_df.agg(
        count("*").alias("TOTAL_RECORDS"),
        count(when(col("CANCELLED").isNull(), True)).alias("NULL_VALUES"),
        count(
            when(~col("CANCELLED").isin(0, 1), True)
        ).alias("INVALID_VALUES")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: No NULL values found in CANCELLED.
# MAGIC #### All values are valid binary flags (0 or 1).
# MAGIC #### All records are preserved without modification.

# COMMAND ----------

#### Validate DAY_OF_WEEK values.

display(
    flights_silver_df.agg(
        count("*").alias("TOTAL_RECORDS"),
        count(when(col("DAY_OF_WEEK").isNull(), True)).alias("NULL_VALUES"),
        count(
            when(~col("DAY_OF_WEEK").between(1, 7), True)
        ).alias("INVALID_VALUES")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: No NULL values found in DAY_OF_WEEK.
# MAGIC #### All values are within the valid range of 1 to 7.
# MAGIC #### All records are preserved without modification.

# COMMAND ----------

#### Validate MONTH values.

display(
    flights_silver_df.agg(
        count("*").alias("TOTAL_RECORDS"),
        count(when(col("MONTH").isNull(), True)).alias("NULL_VALUES"),
        count(
            when(~col("MONTH").between(1, 12), True)
        ).alias("INVALID_VALUES")
    )
)

# COMMAND ----------

#### Investigate NULL MONTH values against cancellation status.

display(
    flights_silver_df
    .filter(col("MONTH").isNull())
    .groupBy("CANCELLED")
    .count()
    .orderBy("CANCELLED")
)

# COMMAND ----------

#### Investigate missing date components in records with NULL MONTH.

display(
    flights_silver_df
    .filter(col("MONTH").isNull())
    .agg(
        count("*").alias("TOTAL_RECORDS"),
        count(when(col("YEAR").isNull(), True)).alias("NULL_YEAR"),
        count(when(col("DAY").isNull(), True)).alias("NULL_DAY"),
        count(when(col("YEAR").isNotNull() & col("DAY").isNotNull(), True)).alias("YEAR_AND_DAY_AVAILABLE")
    )
)

# COMMAND ----------

#### Inspect sample records with missing MONTH values.

display(
    flights_silver_df
    .filter(col("MONTH").isNull())
    .select(
        "YEAR",
        "MONTH",
        "DAY",
        "DAY_OF_WEEK",
        "AIRLINE",
        "FLIGHT_NUMBER",
        "ORIGIN_AIRPORT",
        "DESTINATION_AIRPORT",
        "CANCELLED",
        "DIVERTED"
    )
    .limit(10)
)

# COMMAND ----------

#### Analyze DAY and DAY_OF_WEEK patterns in records with NULL MONTH.

display(
    flights_silver_df
    .filter(col("MONTH").isNull())
    .groupBy("DAY", "DAY_OF_WEEK")
    .count()
    .orderBy("DAY", "DAY_OF_WEEK")
)

# COMMAND ----------

#### Check whether missing MONTH values can be derived from YEAR, DAY, and DAY_OF_WEEK.

from datetime import date
from calendar import monthrange
from pyspark.sql.functions import countDistinct, collect_set

#### Generate valid calendar dates for 2015.
calendar_rows = [
    (2015, month, day, date(2015, month, day).isoweekday())
    for month in range(1, 13)
    for day in range(1, monthrange(2015, month)[1] + 1)
]

calendar_df = spark.createDataFrame(
    calendar_rows,
    ["YEAR", "CANDIDATE_MONTH", "DAY", "DAY_OF_WEEK"]
)

#### Match missing-month records with possible calendar dates.
month_candidates_df = (
    flights_silver_df
    .filter(
        col("MONTH").isNull() &
        col("YEAR").isNotNull() &
        col("DAY").isNotNull()
    )
    .select(
        col("YEAR").cast("int").alias("YEAR"),
        "DAY",
        "DAY_OF_WEEK"
    )
    .distinct()
    .join(
        calendar_df,
        ["YEAR", "DAY", "DAY_OF_WEEK"],
        "inner"
    )
    .groupBy("DAY", "DAY_OF_WEEK")
    .agg(
        countDistinct("CANDIDATE_MONTH").alias("POSSIBLE_MONTHS"),
        collect_set("CANDIDATE_MONTH").alias("CANDIDATE_MONTHS")
    )
    .orderBy("DAY", "DAY_OF_WEEK")
)

display(month_candidates_df)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Observation: 20,761 records contain NULL MONTH values.
# MAGIC #### Calendar validation using YEAR, DAY, and DAY_OF_WEEK was performed.
# MAGIC #### All available date combinations match multiple possible months.
# MAGIC #### MONTH cannot be uniquely recovered from the available date components.
# MAGIC #### i.e [1, 10]	January or October
# MAGIC #### [2, 3, 11]	February, March or November
# MAGIC #### Missing MONTH values are preserved without imputation.

# COMMAND ----------

#### Investigate NULL YEAR values against cancellation status.

display(
    flights_silver_df
    .filter(col("YEAR").isNull())
    .groupBy("CANCELLED")
    .count()
    .orderBy("CANCELLED")
)

# COMMAND ----------

#### Investigate missing date components in records with NULL YEAR.

display(
    flights_silver_df
    .filter(col("YEAR").isNull())
    .agg(
        count("*").alias("TOTAL_RECORDS"),
        count(when(col("MONTH").isNull(), True)).alias("NULL_MONTH"),
        count(when(col("DAY").isNull(), True)).alias("NULL_DAY"),
        count(
            when(
                col("MONTH").isNotNull() & col("DAY").isNotNull(),
                True
            )
        ).alias("MONTH_AND_DAY_AVAILABLE")
    )
)

# COMMAND ----------

#### Check FLIGHT_DATE availability in records with NULL YEAR.

display(
    flights_silver_df
    .filter(col("YEAR").isNull())
    .agg(
        count("*").alias("TOTAL_RECORDS"),
        count(when(col("FLIGHT_DATE").isNull(), True)).alias("NULL_FLIGHT_DATE"),
        count(when(col("FLIGHT_DATE").isNotNull(), True)).alias("AVAILABLE_FLIGHT_DATE")
    )
)

# COMMAND ----------

#### Inspect records with NULL YEAR for potential matching identifiers.

display(
    flights_silver_df
    .filter(col("YEAR").isNull())
    .select(
        "MONTH",
        "DAY",
        "DAY_OF_WEEK",
        "AIRLINE",
        "FLIGHT_NUMBER",
        "TAIL_NUMBER",
        "ORIGIN_AIRPORT",
        "DESTINATION_AIRPORT",
        "SCHEDULED_DEPARTURE"
    )
    .limit(10)
)

# COMMAND ----------

#### Check distinct available YEAR values.

display(
    flights_silver_df
    .filter(col("YEAR").isNotNull())
    .groupBy("YEAR")
    .count()
    .orderBy("YEAR")
)

# COMMAND ----------

#### Analyze invalid YEAR values.

flights_silver_df.groupBy("YEAR") \
    .count() \
    .orderBy("YEAR") \
    .show(30, False)

# COMMAND ----------

#### Analyze records with missing YEAR.

flights_silver_df.filter(
    col("YEAR").isNull()
).select(
    count("*").alias("TOTAL_YEAR_NULL"),
    count(when(col("MONTH").isNull(), 1)).alias("MONTH_NULL"),
    count(when(col("DAY").isNull(), 1)).alias("DAY_NULL"),
    count(when(col("MONTH").isNotNull(), 1)).alias("MONTH_AVAILABLE"),
    count(when(col("DAY").isNotNull(), 1)).alias("DAY_AVAILABLE")
).show()

# COMMAND ----------

#### Recover missing YEAR values.

from pyspark.sql.functions import col, when

flights_silver_df = flights_silver_df.withColumn(
    "YEAR",
    when(
        col("YEAR").isNull(),
        "2015"
    ).otherwise(col("YEAR"))
)

print("Remaining YEAR NULL:",
      flights_silver_df.filter(col("YEAR").isNull()).count())

flights_silver_df.groupBy("YEAR").count().show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## YEAR NULL VALUE RECOVERY
# MAGIC ####
# MAGIC ### 1. YEAR NULL ANALYSIS
# MAGIC #### - Identified 21,067 records with missing YEAR values.
# MAGIC #### - Verified available YEAR values across the dataset.
# MAGIC #### - Confirmed that all valid YEAR records belonged to 2015.
# MAGIC ####
# MAGIC ### 2. YEAR RECOVERY
# MAGIC #### - Used the dataset's verified time period to recover missing YEAR values.
# MAGIC #### - Replaced NULL YEAR values with 2015.
# MAGIC #### - Preserved all existing non-NULL YEAR values.
# MAGIC ####
# MAGIC ### 3. FINAL RESULT
# MAGIC #### - Recovered 21,067 missing YEAR values.
# MAGIC #### - Reduced YEAR NULL values from 21,067 to 0.
# MAGIC #### - Preserved all 1,048,573 flight records.
# MAGIC #### - Identified 3 records with invalid YEAR value (BAD_2015.0) for final cleaning.

# COMMAND ----------

#### Check repeated flight identifiers in records with NULL MONTH.

display(
    flights_silver_df
    .filter(col("MONTH").isNull())
    .groupBy(
        "YEAR",
        "AIRLINE",
        "FLIGHT_NUMBER",
        "ORIGIN_AIRPORT",
        "DESTINATION_AIRPORT",
        "SCHEDULED_DEPARTURE"
    )
    .count()
    .filter(col("count") > 1)
    .orderBy(col("count").desc())
)

# COMMAND ----------

#### Compare missing MONTH records with records having known MONTH values.

missing_month_df = (
    flights_silver_df
    .filter(
        col("MONTH").isNull() &
        col("YEAR").isNotNull() &
        col("DAY").isNotNull()
    )
    .select(
        "YEAR", "DAY", "DAY_OF_WEEK",
        "AIRLINE", "FLIGHT_NUMBER",
        "ORIGIN_AIRPORT", "DESTINATION_AIRPORT",
        "SCHEDULED_DEPARTURE"
    )
    .distinct()
    .alias("m")
)

known_month_df = (
    flights_silver_df
    .filter(
        col("MONTH").isNotNull() &
        col("YEAR").isNotNull() &
        col("DAY").isNotNull()
    )
    .select(
        col("YEAR").alias("REF_YEAR"),
        col("DAY").alias("REF_DAY"),
        col("DAY_OF_WEEK").alias("REF_DAY_OF_WEEK"),
        col("AIRLINE").alias("REF_AIRLINE"),
        col("FLIGHT_NUMBER").alias("REF_FLIGHT_NUMBER"),
        col("ORIGIN_AIRPORT").alias("REF_ORIGIN"),
        col("DESTINATION_AIRPORT").alias("REF_DESTINATION"),
        col("SCHEDULED_DEPARTURE").alias("REF_DEPARTURE"),
        col("MONTH").alias("CANDIDATE_MONTH")
    )
    .alias("r")
)

matched_months_df = (
    missing_month_df
    .join(
        known_month_df,
        (col("m.YEAR") == col("r.REF_YEAR")) &
        (col("m.DAY") == col("r.REF_DAY")) &
        (col("m.DAY_OF_WEEK") == col("r.REF_DAY_OF_WEEK")) &
        (col("m.AIRLINE") == col("r.REF_AIRLINE")) &
        (col("m.FLIGHT_NUMBER") == col("r.REF_FLIGHT_NUMBER")) &
        (col("m.ORIGIN_AIRPORT") == col("r.REF_ORIGIN")) &
        (col("m.DESTINATION_AIRPORT") == col("r.REF_DESTINATION")) &
        (col("m.SCHEDULED_DEPARTURE") == col("r.REF_DEPARTURE")),
        "left"
    )
    .groupBy(
        "m.YEAR", "m.DAY", "m.DAY_OF_WEEK",
        "m.AIRLINE", "m.FLIGHT_NUMBER",
        "m.ORIGIN_AIRPORT", "m.DESTINATION_AIRPORT",
        "m.SCHEDULED_DEPARTURE"
    )
    .agg(
        countDistinct("r.CANDIDATE_MONTH").alias("POSSIBLE_MONTHS"),
        collect_set("r.CANDIDATE_MONTH").alias("CANDIDATE_MONTHS")
    )
)

display(matched_months_df)

# COMMAND ----------

# DBTITLE 1,Generate calendar-based candidate months for missing MONTH
#### Generate calendar-based candidate months for missing MONTH records.

from pyspark.sql.functions import (
    col, collect_set, countDistinct, expr, size
)

calendar_candidates_df = (
    flights_silver_df
    .filter(
        col("MONTH").isNull() &
        col("YEAR").isNotNull() &
        col("DAY").isNotNull() &
        col("DAY_OF_WEEK").isNotNull()
    )
    .select("YEAR", "DAY", "DAY_OF_WEEK")
    .distinct()
    .withColumn(
        "CANDIDATE_MONTH",
        expr("""
            filter(
                sequence(1, 12),
                m -> ((dayofweek(
                    try_cast(
                        concat(
                            YEAR, '-',
                            lpad(cast(m as string), 2, '0'), '-',
                            lpad(cast(DAY as string), 2, '0')
                        ) AS DATE
                    )
                ) + 5) % 7) + 1 = DAY_OF_WEEK
            )
        """)
    )
)

display(calendar_candidates_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## MONTH INVESTIGATION – CALENDAR-BASED ANALYSIS
# MAGIC ####
# MAGIC ### 1. DATE COMPONENT ANALYSIS
# MAGIC #### - Examined YEAR, DAY, and DAY_OF_WEEK for records with missing MONTH values.
# MAGIC #### - Identified records where YEAR and DAY were available for calendar-based analysis.
# MAGIC #### - Previous analysis showed that these date components alone could not uniquely determine the missing month.
# MAGIC ####
# MAGIC ### 2. CALENDAR-BASED CANDIDATE GENERATION
# MAGIC #### - Generated possible month values using the 2015 calendar structure.
# MAGIC #### - Used DAY and DAY_OF_WEEK to identify months in which the given date combination was valid.
# MAGIC #### - Identified candidate combinations such as [1, 10] and [2, 3, 11].
# MAGIC ####
# MAGIC ### 3. INVESTIGATION FINDINGS
# MAGIC #### - Multiple candidate months were found for the same DAY and DAY_OF_WEEK combinations.
# MAGIC #### - Calendar-based matching alone could not uniquely recover the missing MONTH values.
# MAGIC #### - The generated candidate months were retained for further investigation using additional flight-related information.

# COMMAND ----------

#### Combine calendar-based and flight-based month candidates.

from pyspark.sql.functions import array_intersect, size

hybrid_months_df = (
    matched_months_df
    .join(
        calendar_candidates_df,
        ["YEAR", "DAY", "DAY_OF_WEEK"],
        "left"
    )
    .withColumn(
        "COMMON_MONTHS",
        array_intersect(
            col("CANDIDATE_MONTH"),
            col("CANDIDATE_MONTHS")
        )
    )
    .withColumn(
        "COMMON_MONTH_COUNT",
        size(col("COMMON_MONTHS"))
    )
)

#### Summarize hybrid matching results.

display(
    hybrid_months_df
    .groupBy("COMMON_MONTH_COUNT")
    .count()
    .orderBy("COMMON_MONTH_COUNT")
)

# COMMAND ----------

#### Count records by their single common candidate month.

from pyspark.sql.functions import explode

display(
    hybrid_months_df
    .filter(col("COMMON_MONTH_COUNT") == 1)
    .select(explode(col("COMMON_MONTHS")).alias("RECOVERED_MONTH"))
    .groupBy("RECOVERED_MONTH")
    .count()
    .orderBy("RECOVERED_MONTH")
)

# COMMAND ----------

#### Inspect uniquely matched month candidates and their supporting references.

display(
    hybrid_months_df
    .filter(col("COMMON_MONTH_COUNT") == 1)
    .select(
        "YEAR",
        "DAY",
        "DAY_OF_WEEK",
        "AIRLINE",
        "FLIGHT_NUMBER",
        "ORIGIN_AIRPORT",
        "DESTINATION_AIRPORT",
        "SCHEDULED_DEPARTURE",
        "POSSIBLE_MONTHS",
        "CANDIDATE_MONTHS",
        "COMMON_MONTHS"
    )
    .limit(20)
)

# COMMAND ----------

#### Check flight-based candidate counts for uniquely matched records.

display(
    hybrid_months_df
    .filter(col("COMMON_MONTH_COUNT") == 1)
    .groupBy("POSSIBLE_MONTHS")
    .count()
    .orderBy("POSSIBLE_MONTHS")
)

# COMMAND ----------

#### Count known-month reference records supporting each candidate.

display(
    matched_months_df
    .filter(col("POSSIBLE_MONTHS") == 1)
    .groupBy("POSSIBLE_MONTHS")
    .count()
)

# COMMAND ----------

#### Prepare unique MONTH recovery mapping.

month_recovery_df = (
    hybrid_months_df
    .filter(col("COMMON_MONTH_COUNT") == 1)
    .select(
        "YEAR",
        "DAY",
        "DAY_OF_WEEK",
        "AIRLINE",
        "FLIGHT_NUMBER",
        "ORIGIN_AIRPORT",
        "DESTINATION_AIRPORT",
        "SCHEDULED_DEPARTURE",
        col("COMMON_MONTHS")[0].alias("RECOVERED_MONTH")
    )
)


# COMMAND ----------

#### Recover missing MONTH values using hybrid matching.

from pyspark.sql.functions import coalesce

flights_silver_df = (
    flights_silver_df
    .join(
        month_recovery_df,
        [
            "YEAR", "DAY", "DAY_OF_WEEK",
            "AIRLINE", "FLIGHT_NUMBER",
            "ORIGIN_AIRPORT", "DESTINATION_AIRPORT",
            "SCHEDULED_DEPARTURE"
        ],
        "left"
    )
    .withColumn(
        "MONTH",
        coalesce(col("MONTH"), col("RECOVERED_MONTH"))
    )
    .drop("RECOVERED_MONTH")
)

#### Preserve the complete dataset after first recovery.
flights_silver_base_df = flights_silver_df

print("Records after first recovery:", flights_silver_base_df.count())

print(
    "Remaining MONTH NULL:",
    flights_silver_base_df.filter(col("MONTH").isNull()).count()
)

# COMMAND ----------

#### Check remaining NULL values in MONTH.

flights_silver_df.filter(
    col("MONTH").isNull()
).count()

# COMMAND ----------

# MAGIC %md
# MAGIC ## HYBRID MONTH RECOVERY – DATA RECOVERY AND VALIDATION
# MAGIC ####
# MAGIC #### 1. RECOVERY MAPPING
# MAGIC #### - Combined calendar-based and flight-based candidate months.
# MAGIC #### - Selected records having exactly one common candidate month.
# MAGIC #### - Created RECOVERED_MONTH using the identified candidate value.
# MAGIC #### - Prepared a mapping for recovering missing MONTH values.
# MAGIC ####
# MAGIC ### 2. MISSING MONTH RECOVERY
# MAGIC #### - Joined the recovery mapping with the original flights DataFrame.
# MAGIC #### - Matched records using date, airline, flight, route, and scheduled departure attributes.
# MAGIC #### - Filled missing MONTH values using the identified RECOVERED_MONTH.
# MAGIC #### - Preserved existing MONTH values and unresolved NULL records.
# MAGIC #### - Removed the temporary RECOVERED_MONTH column.
# MAGIC ####
# MAGIC ### 3. REMAINING NULL VALUES
# MAGIC #### - Counted the remaining NULL values in the MONTH column after hybrid recovery.
# MAGIC #### - After hybrid matching, 18,704 MONTH NULL records remained.
# MAGIC #### - Remaining records require further investigation and possible recovery.
# MAGIC ####
# MAGIC ### CONCLUSION
# MAGIC #### - Successfully recovered MONTH values using combined calendar-based and flight-based evidence.
# MAGIC #### - Preserved unresolved NULL values instead of assigning unsupported month values.

# COMMAND ----------

#### Analyze missing MONTH using airline and flight number.

display(
    flights_silver_df
    .filter(col("MONTH").isNull())
    .groupBy("AIRLINE", "FLIGHT_NUMBER")
    .count()
    .orderBy(col("count").desc())
)

# COMMAND ----------

#### Find known months for each airline and flight number.

flight_months_df = (
    flights_silver_df
    .filter(col("MONTH").isNotNull())
    .groupBy("AIRLINE", "FLIGHT_NUMBER")
    .agg(
        collect_set("MONTH").alias("KNOWN_MONTHS")
    )
)

display(flight_months_df)

# COMMAND ----------

# DBTITLE 1,#### Recover MONTH values with one common candidate.
#### Prepare remaining MONTH records for second recovery.

from pyspark.sql.functions import array_intersect, size

remaining_months_df = (
    flights_silver_df
    .filter(col("MONTH").isNull())
    .join(
        calendar_candidates_df,
        ["YEAR", "DAY", "DAY_OF_WEEK"],
        "left"
    )
    .join(
        flight_months_df,
        ["AIRLINE", "FLIGHT_NUMBER"],
        "left"
    )
    .withColumn(
        "COMMON_MONTHS",
        array_intersect(
            col("CANDIDATE_MONTH"),
            col("KNOWN_MONTHS")
        )
    )
    .withColumn(
        "COMMON_MONTH_COUNT",
        size(col("COMMON_MONTHS"))
    )
)

display(
    remaining_months_df
    .groupBy("COMMON_MONTH_COUNT")
    .count()
    .orderBy("COMMON_MONTH_COUNT")
)

# COMMAND ----------

#### Prepare the second MONTH recovery mapping.

month_recovery_2_df = (
    remaining_months_df
    .filter(col("COMMON_MONTH_COUNT") == 1)
    .select(
        "YEAR", "DAY", "DAY_OF_WEEK",
        "AIRLINE", "FLIGHT_NUMBER",
        "ORIGIN_AIRPORT", "DESTINATION_AIRPORT",
        "SCHEDULED_DEPARTURE",
        col("COMMON_MONTHS")[0].alias("RECOVERED_MONTH")
    )
    .dropDuplicates()
)

# COMMAND ----------

#### Apply second MONTH recovery to the complete Flights dataset.

flights_silver_df = (
    flights_silver_base_df
    .join(
        month_recovery_2_df,
        [
            "YEAR", "DAY", "DAY_OF_WEEK",
            "AIRLINE", "FLIGHT_NUMBER",
            "ORIGIN_AIRPORT", "DESTINATION_AIRPORT",
            "SCHEDULED_DEPARTURE"
        ],
        "left"
    )
    .withColumn(
        "MONTH",
        coalesce(col("MONTH"), col("RECOVERED_MONTH"))
    )
    .drop("RECOVERED_MONTH")
)

print("Records in backup:", flights_silver_base_df.count())
print("Records after second recovery:", flights_silver_df.count())

# COMMAND ----------

#### Check remaining missing MONTH values.

print(
    "Remaining NULL MONTH:",
    flights_silver_df.filter(col("MONTH").isNull()).count()
)

# COMMAND ----------

#### Count records matched by each recovery mapping.

print(
    "First recovery:",
    flights_silver_df.join(
        month_recovery_df,
        [
            "YEAR", "DAY", "DAY_OF_WEEK",
            "AIRLINE", "FLIGHT_NUMBER",
            "ORIGIN_AIRPORT", "DESTINATION_AIRPORT",
            "SCHEDULED_DEPARTURE"
        ],
        "inner"
    ).filter(col("MONTH").isNull()).count()
)

print(
    "Second recovery mapping:",
    month_recovery_2_df.count()
)

# COMMAND ----------

# MAGIC
# MAGIC %md
# MAGIC ## SECOND MONTH RECOVERY – HISTORICAL FLIGHT MATCHING
# MAGIC
# MAGIC ####
# MAGIC ### 1. HISTORICAL MONTH COLLECTION
# MAGIC #### - Filtered records with available MONTH values.
# MAGIC #### - Grouped records by AIRLINE and FLIGHT_NUMBER.
# MAGIC #### - Collected unique historical months using collect_set().
# MAGIC
# MAGIC ####
# MAGIC ### 2. CALENDAR AND FLIGHT MATCHING
# MAGIC #### - Reused previously calculated calendar month candidates.
# MAGIC #### - Compared calendar candidates with historical flight months.
# MAGIC #### - Used array_intersect() to identify common months.
# MAGIC #### - Selected records having exactly one common month.
# MAGIC
# MAGIC ####
# MAGIC ### 3. MISSING MONTH RECOVERY
# MAGIC #### - Created a mapping of unique month candidates.
# MAGIC #### - Joined the mapping with the complete Flights dataset.
# MAGIC #### - Filled missing MONTH values using coalesce().
# MAGIC #### - Preserved existing MONTH values and unresolved NULL records.
# MAGIC
# MAGIC ####
# MAGIC ### 4. FINAL RESULT
# MAGIC #### - Recovered 9,406 additional MONTH values.
# MAGIC #### - Reduced missing MONTH values from 18,704 to 9,298.
# MAGIC #### - Preserved all 1,048,573 flight records during month recovery.
# MAGIC #### - Preserved ambiguous and unrecoverable records.
# MAGIC

# COMMAND ----------


from pyspark.sql.functions import (
    col, array_intersect, size, coalesce, lit
)

# Get only the remaining records with NULL MONTH
final_remaining_months_df = (
    flights_silver_df
    .filter(col("MONTH").isNull())

    # Match calendar-based candidate months
    .join(
        calendar_candidates_df.select(
            "YEAR", "DAY", "DAY_OF_WEEK", "CANDIDATE_MONTH"
        ),
        ["YEAR", "DAY", "DAY_OF_WEEK"],
        "left"
    )

    # Match historical months using airline and flight number
    .join(
        flight_months_df,
        ["AIRLINE", "FLIGHT_NUMBER"],
        "left"
    )

    # Find common candidate months
    .withColumn(
        "COMMON_MONTHS",
        array_intersect(
            col("CANDIDATE_MONTH"),
            col("KNOWN_MONTHS")
        )
    )

    .withColumn(
        "CALENDAR_CANDIDATE_COUNT",
        coalesce(size(col("CANDIDATE_MONTH")), lit(0))
    )

    .withColumn(
        "HISTORICAL_MONTH_COUNT",
        coalesce(size(col("KNOWN_MONTHS")), lit(0))
    )

    .withColumn(
        "COMMON_MONTH_COUNT",
        coalesce(size(col("COMMON_MONTHS")), lit(0))
    )
)

# Summarize the matching evidence
display(
    final_remaining_months_df
    .groupBy(
        "CALENDAR_CANDIDATE_COUNT",
        "HISTORICAL_MONTH_COUNT",
        "COMMON_MONTH_COUNT"
    )
    .count()
    .orderBy(
        "COMMON_MONTH_COUNT",
        "CALENDAR_CANDIDATE_COUNT",
        "HISTORICAL_MONTH_COUNT"
    )
)


# COMMAND ----------


from pyspark.sql.functions import col

display(
    final_remaining_months_df
    .filter(col("COMMON_MONTH_COUNT") == 2)
    .groupBy("COMMON_MONTHS")
    .count()
    .orderBy("count", ascending=False)
)


# COMMAND ----------

from pyspark.sql.functions import (
    col, collect_set, count, array_intersect,
    size, lit, coalesce
)

# Composite features for stronger historical matching
matching_features = [
    "AIRLINE",
    "FLIGHT_NUMBER",
    "ORIGIN_AIRPORT",
    "DESTINATION_AIRPORT",
    "DAY_OF_WEEK",
    "SCHEDULED_DEPARTURE"
]

# Build historical month evidence from records
# where MONTH is already available
composite_months_df = (
    flights_silver_df
    .filter(col("MONTH").isNotNull())
    .groupBy(*matching_features)
    .agg(
        collect_set("MONTH").alias("COMPOSITE_MONTHS"),
        count("*").alias("HISTORICAL_RECORD_COUNT")
    )
)

# Select the 8,867 ambiguous records
ambiguous_months_df = (
    final_remaining_months_df
    .filter(col("COMMON_MONTH_COUNT") == 2)
)

# Match using the additional flight features
hybrid_month_analysis_df = (
    ambiguous_months_df
    .join(
        composite_months_df,
        matching_features,
        "left"
    )
    .withColumn(
        "HYBRID_CANDIDATES",
        array_intersect(
            col("COMMON_MONTHS"),
            col("COMPOSITE_MONTHS")
        )
    )
    .withColumn(
        "HYBRID_CANDIDATE_COUNT",
        coalesce(size(col("HYBRID_CANDIDATES")), lit(0))
    )
)

# Check how many records have stronger evidence
display(
    hybrid_month_analysis_df
    .groupBy("HYBRID_CANDIDATE_COUNT")
    .count()
    .orderBy("HYBRID_CANDIDATE_COUNT")
)

# COMMAND ----------

from pyspark.sql.functions import (
    col, when, sum, count, element_at
)

# Count historical flights separately for February and March
composite_month_stats_df = (
    flights_silver_df
    .filter(col("MONTH").isNotNull())
    .groupBy(*matching_features)
    .agg(
        sum(when(col("MONTH") == 2, 1).otherwise(0)).alias("FEB_SUPPORT"),
        sum(when(col("MONTH") == 3, 1).otherwise(0)).alias("MAR_SUPPORT")
    )
)

# Validate uniquely identified hybrid candidates
hybrid_validation_df = (
    hybrid_month_analysis_df
    .filter(col("HYBRID_CANDIDATE_COUNT") == 1)
    .join(
        composite_month_stats_df,
        matching_features,
        "left"
    )
    .withColumn(
        "SELECTED_MONTH",
        element_at(col("HYBRID_CANDIDATES"), 1)
    )
    .withColumn(
        "SELECTED_MONTH_SUPPORT",
        when(col("SELECTED_MONTH") == 2, col("FEB_SUPPORT"))
        .when(col("SELECTED_MONTH") == 3, col("MAR_SUPPORT"))
    )
)

# See how strong the historical evidence is
display(
    hybrid_validation_df
    .groupBy(
        "SELECTED_MONTH",
        "SELECTED_MONTH_SUPPORT"
    )
    .agg(count("*").alias("RECORD_COUNT"))
    .orderBy("SELECTED_MONTH", "SELECTED_MONTH_SUPPORT")
)

# COMMAND ----------

# Keep only records with at least 2 historical supporting flights
strong_month_mapping_df = (
    hybrid_validation_df
    .filter(col("SELECTED_MONTH_SUPPORT") >= 2)
    .select(
        *matching_features,
        col("SELECTED_MONTH").alias("RECOVERED_MONTH")
    )
    .dropDuplicates(matching_features)
)

# Check mapping size and selected month distribution
print("Recovery mapping records:", strong_month_mapping_df.count())

display(
    strong_month_mapping_df
    .groupBy("RECOVERED_MONTH")
    .count()
    .orderBy("RECOVERED_MONTH")
)

# COMMAND ----------

# Check duplicate composite keys in recovery mapping
display(
    hybrid_validation_df
    .filter(col("SELECTED_MONTH_SUPPORT") >= 2)
    .groupBy(*matching_features)
    .count()
    .filter(col("count") > 1)
    .orderBy(col("count").desc())
)

# COMMAND ----------

from pyspark.sql.functions import col, coalesce

# Apply hybrid MONTH recovery mapping
flights_silver_df = (
    flights_silver_df
    .join(
        strong_month_mapping_df,
        matching_features,
        "left"
    )
    .withColumn(
        "MONTH",
        coalesce(col("MONTH"), col("RECOVERED_MONTH"))
    )
    .drop("RECOVERED_MONTH")
)

# COMMAND ----------

print("Total Records:", flights_silver_df.count())

print(
    "Remaining MONTH NULL:",
    flights_silver_df.filter(col("MONTH").isNull()).count()
)

# COMMAND ----------

# Remove records with duplicate composite keys
# from the strong recovery candidates

duplicate_keys = (
    hybrid_validation_df
    .filter(col("SELECTED_MONTH_SUPPORT") >= 2)
    .groupBy(*matching_features)
    .count()
    .filter(col("count") > 1)
    .select(*matching_features)
)

# Remove matching records from Silver DataFrame
flights_silver_df = flights_silver_df.join(
    duplicate_keys,
    matching_features,
    "left_anti"
)

print("Records after removal:", flights_silver_df.count())
print(
    "Remaining MONTH NULL:",
    flights_silver_df.filter(col("MONTH").isNull()).count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## THIRD MONTH RECOVERY – HYBRID FLIGHT MATCHING
# MAGIC
# MAGIC ####
# MAGIC ### 1. HYBRID FEATURE MATCHING
# MAGIC #### - Combined calendar and historical flight candidates.
# MAGIC #### - Used AIRLINE, FLIGHT_NUMBER, ORIGIN_AIRPORT, DESTINATION_AIRPORT, DAY_OF_WEEK, and SCHEDULED_DEPARTURE.
# MAGIC #### - Identified records with unique month candidates.
# MAGIC #### - Required at least two historical supporting flights.
# MAGIC
# MAGIC ####
# MAGIC ### 2. MISSING MONTH RECOVERY
# MAGIC #### - Created a hybrid recovery mapping.
# MAGIC #### - Recovered 1,548 additional MONTH values.
# MAGIC #### - Used coalesce() to fill missing values.
# MAGIC #### - Preserved existing MONTH values.
# MAGIC
# MAGIC ####
# MAGIC ### 3. DUPLICATE REMOVAL
# MAGIC #### - Identified duplicate composite keys.
# MAGIC #### - Removed 232 records to avoid ambiguous mappings.
# MAGIC
# MAGIC ####
# MAGIC ### 4. FINAL RESULT
# MAGIC #### - Records before removal: 1,048,570.
# MAGIC #### - Records after removal: 1,048,338.
# MAGIC #### - Remaining MONTH NULL values: 7,718.
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import (
    col, collect_set, count, size
)

# Collect historical months for each aircraft
tail_months_df = (
    flights_silver_df
    .filter(
        col("MONTH").isNotNull() &
        col("TAIL_NUMBER").isNotNull()
    )
    .groupBy("TAIL_NUMBER")
    .agg(
        collect_set("MONTH").alias("TAIL_MONTHS"),
        count("*").alias("HISTORICAL_FLIGHTS")
    )
)

# Get remaining records with missing MONTH
remaining_months_df = (
    flights_silver_df
    .filter(col("MONTH").isNull())
)

# Match missing records with aircraft history
tail_month_analysis_df = (
    remaining_months_df
    .join(tail_months_df, "TAIL_NUMBER", "left")
    .withColumn(
        "TAIL_MONTH_COUNT",
        size(col("TAIL_MONTHS"))
    )
)

# Analyze historical month coverage
display(
    tail_month_analysis_df
    .groupBy("TAIL_MONTH_COUNT")
    .count()
    .orderBy("TAIL_MONTH_COUNT")
)

# COMMAND ----------

from pyspark.sql.functions import (
    col, collect_set, count, array_intersect,
    size, coalesce, lit
)

tail_flight_months_df = (
    flights_silver_df
    .filter(
        col("MONTH").isNotNull() &
        col("TAIL_NUMBER").isNotNull()
    )
    .groupBy(
        "TAIL_NUMBER",
        "AIRLINE",
        "FLIGHT_NUMBER",
        "ORIGIN_AIRPORT",
        "DESTINATION_AIRPORT"
    )
    .agg(
        collect_set("MONTH").alias("TAIL_FLIGHT_MONTHS"),
        count("*").alias("HISTORICAL_FLIGHTS")
    )
)

tail_hybrid_analysis_df = (
    remaining_months_df
    .join(
        calendar_candidates_df,
        ["YEAR", "DAY", "DAY_OF_WEEK"],
        "left"
    )
    .join(
        flight_months_df,
        ["AIRLINE", "FLIGHT_NUMBER"],
        "left"
    )
    .withColumn(
        "COMMON_MONTHS",
        array_intersect(
            col("CANDIDATE_MONTH"),
            col("KNOWN_MONTHS")
        )
    )
    .join(
        tail_flight_months_df,
        [
            "TAIL_NUMBER",
            "AIRLINE",
            "FLIGHT_NUMBER",
            "ORIGIN_AIRPORT",
            "DESTINATION_AIRPORT"
        ],
        "left"
    )
    .withColumn(
        "TAIL_HYBRID_CANDIDATES",
        array_intersect(
            col("COMMON_MONTHS"),
            col("TAIL_FLIGHT_MONTHS")
        )
    )
    .withColumn(
        "TAIL_HYBRID_COUNT",
        coalesce(size(col("TAIL_HYBRID_CANDIDATES")), lit(0))
    )
)

display(
    tail_hybrid_analysis_df
    .groupBy("TAIL_HYBRID_COUNT")
    .count()
    .orderBy("TAIL_HYBRID_COUNT")
)

# COMMAND ----------


#### Check the current Flights DataFrame status

print("Total Flights Records:", flights_silver_df.count())

print("MONTH NULL Records:",
      flights_silver_df.filter(col("MONTH").isNull()).count())

#### Check the current MONTH distribution

flights_silver_df.groupBy("MONTH") \
    .count() \
    .orderBy("MONTH") \
    .show()


# COMMAND ----------


from pyspark.sql.functions import col, to_date, concat_ws, lpad, when, lit

flights_silver_df = flights_silver_df.withColumn(
    "FLIGHT_DATE",
    when(
        col("YEAR").isNotNull() &
        col("MONTH").isNotNull() &
        col("DAY").isNotNull(),
        to_date(
            concat_ws(
                "-",
                col("YEAR"),
                lpad(col("MONTH"), 2, "0"),
                lpad(col("DAY"), 2, "0")
            ),
            "yyyy-MM-dd"
        )
    ).otherwise(lit(None).cast("date"))
)

print("Total Records:", flights_silver_df.count())

print(
    "FLIGHT_DATE NULL:",
    flights_silver_df.filter(
        col("FLIGHT_DATE").isNull()
    ).count()
)


# COMMAND ----------


from pyspark.sql.functions import col

before_count = flights_silver_df.count()

flights_silver_df = flights_silver_df.filter(
    col("YEAR") != "BAD_2015.0"
)

after_count = flights_silver_df.count()

print("Records Before:", before_count)
print("Records Removed:", before_count - after_count)
print("Records After:", after_count)


# COMMAND ----------

# DBTITLE 1,#### Check duplicate flight records.
#### Check duplicate flight records.

total_records = flights_silver_df.count()

distinct_records = flights_silver_df.drop("FLIGHT_DATE").dropDuplicates().count()

duplicate_records = total_records - distinct_records

print("Total Records:", total_records)
print("Distinct Records:", distinct_records)
print("Duplicate Records:", duplicate_records)

# COMMAND ----------

# DBTITLE 1,#### Check NULL values in important columns.
#### Check NULL values in important columns.

from pyspark.sql.functions import col, sum, when, lit

important_columns = [
    "YEAR",
    "MONTH",
    "DAY",
    "DAY_OF_WEEK",
    "AIRLINE",
    "FLIGHT_NUMBER",
    "ORIGIN_AIRPORT",
    "DESTINATION_AIRPORT"
]

flight_date_null_count = flights_silver_df.filter(
    col("FLIGHT_DATE").isNull()
).count()

null_check_df = flights_silver_df.select(
    [
        sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
        for c in important_columns
    ]
    + [lit(flight_date_null_count).alias("FLIGHT_DATE")]
)

null_check_df.show()

# COMMAND ----------

#### Analyze NULL combinations in date columns.

from pyspark.sql.functions import col, when, count

flights_silver_df.select(
    count(when(col("YEAR").isNull(), 1)).alias("YEAR_NULL"),
    count(when(col("MONTH").isNull(), 1)).alias("MONTH_NULL"),
    count(when(col("DAY").isNull(), 1)).alias("DAY_NULL"),

    count(
        when(
            col("YEAR").isNull() &
            col("MONTH").isNull() &
            col("DAY").isNull(), 1
        )
    ).alias("ALL_THREE_NULL"),

    count(
        when(
            col("YEAR").isNotNull() &
            col("MONTH").isNotNull() &
            col("DAY").isNotNull(), 1
        )
    ).alias("ALL_THREE_AVAILABLE")
).show()

# COMMAND ----------

# DBTITLE 1,#### Validate FLIGHT_DATE against original date columns.
#### Validate FLIGHT_DATE against original date columns.

from pyspark.sql.functions import (
    col, try_to_date, concat_ws, lpad, when, count
)

date_validation_df = flights_silver_df.withColumn(
    "EXPECTED_FLIGHT_DATE",
    when(
        col("YEAR").isNotNull() &
        col("MONTH").isNotNull() &
        col("DAY").isNotNull(),
        try_to_date(
            concat_ws(
                "-",
                col("YEAR"),
                lpad(col("MONTH"), 2, "0"),
                lpad(col("DAY"), 2, "0")
            ),
            "yyyy-MM-dd"
        )
    )
)

date_validation_df.select(
    count(
        when(
            col("YEAR").isNull() |
            col("MONTH").isNull() |
            col("DAY").isNull(), 1
        )
    ).alias("INCOMPLETE_DATE_RECORDS"),

    count(
        when(
            col("EXPECTED_FLIGHT_DATE").isNull(), 1
        )
    ).alias("EXPECTED_DATE_NULL")
).show()

date_validation_df.filter(
    col("EXPECTED_FLIGHT_DATE").isNotNull()
).select(
    count(
        when(
            col("EXPECTED_FLIGHT_DATE") != col("FLIGHT_DATE"), 1
        )
    ).alias("DATE_MISMATCH")
).show()

# COMMAND ----------

# DBTITLE 1,#### Inspect invalid date records.
#### Inspect invalid date records.

date_validation_df.filter(
    col("YEAR").isNotNull() &
    col("MONTH").isNotNull() &
    col("DAY").isNotNull() &
    col("EXPECTED_FLIGHT_DATE").isNull()
).select(
    "YEAR",
    "MONTH",
    "DAY"
).show(10, False)

# COMMAND ----------

# MAGIC %md
# MAGIC FLIGHT_DATE – CREATION AND VALIDATION
# MAGIC 1. FLIGHT_DATE Creation
# MAGIC - Created FLIGHT_DATE by combining YEAR, MONTH, and DAY.
# MAGIC - Converted the combined date string into Spark DATE type using to_date().
# MAGIC - FLIGHT_DATE is a derived column, not an independent source field.
# MAGIC - If any required date component is NULL, the derived FLIGHT_DATE remains NULL.
# MAGIC 2. Data Quality Checks
# MAGIC - Removed 3 records containing the invalid YEAR value BAD_2015.0.
# MAGIC - Checked duplicate flight records after excluding the derived FLIGHT_DATE column.
# MAGIC - No duplicate records were found.
# MAGIC - Checked NULL values in the original date components and the derived date.
# MAGIC - Validated the derived date against an independently constructed expected date using try_to_date().
# MAGIC 3. Validation Results
# MAGIC Based on the recorded outputs in the notebook after the 3 invalid YEAR records were removed:
# MAGIC Check	Result
# MAGIC Total flight records	1,048,338
# MAGIC YEAR NULL	0
# MAGIC MONTH NULL	7,718
# MAGIC DAY NULL	21,138
# MAGIC FLIGHT_DATE NULL	28,449
# MAGIC Incomplete date records	28,449
# MAGIC Date mismatches	0
# MAGIC Invalid calendar dates among complete date components	0
# MAGIC Duplicate records	0
# MAGIC
# MAGIC
# MAGIC 4. Conclusion
# MAGIC - FLIGHT_DATE was successfully created and validated.
# MAGIC - All records with complete YEAR, MONTH, and DAY values produced matching dates.
# MAGIC - The 28,449 NULL FLIGHT_DATE values are explained by missing date components, not by a date-conversion failure.
# MAGIC - The remaining missing MONTH and DAY values should only be recovered where reliable evidence exists. No date values are invented in this step.

# COMMAND ----------

# MAGIC %md
# MAGIC FLIGHT_DATE – CREATION AND VALIDATION
# MAGIC 1. FLIGHT_DATE Creation
# MAGIC - Created FLIGHT_DATE by combining YEAR, MONTH, and DAY.
# MAGIC - Converted the combined date string into Spark DATE type using to_date().
# MAGIC - FLIGHT_DATE is a derived column, not an independent source field.
# MAGIC - If any required date component is NULL, the derived FLIGHT_DATE remains NULL.
# MAGIC 2. Data Quality Checks
# MAGIC - Removed 3 records containing the invalid YEAR value BAD_2015.0.
# MAGIC - Checked duplicate flight records after excluding the derived FLIGHT_DATE column.
# MAGIC - No duplicate records were found.
# MAGIC - Checked NULL values in the original date components and the derived date.
# MAGIC - Validated the derived date against an independently constructed expected date using try_to_date().
# MAGIC 3. Validation Results
# MAGIC Based on the recorded outputs in the notebook after the 3 invalid YEAR records were removed:
# MAGIC Check	Result
# MAGIC Total flight records	1,048,338
# MAGIC YEAR NULL	0
# MAGIC MONTH NULL	7,718
# MAGIC DAY NULL	21,138
# MAGIC FLIGHT_DATE NULL	28,449
# MAGIC Incomplete date records	28,449
# MAGIC Date mismatches	0
# MAGIC Invalid calendar dates among complete date components	0
# MAGIC Duplicate records	0
# MAGIC
# MAGIC
# MAGIC 4. Conclusion
# MAGIC - FLIGHT_DATE was successfully created and validated.
# MAGIC - All records with complete YEAR, MONTH, and DAY values produced matching dates.
# MAGIC - The 28,449 NULL FLIGHT_DATE values are explained by missing date components, not by a date-conversion failure.
# MAGIC - The remaining missing MONTH and DAY values should only be recovered where reliable evidence exists. No date values are invented in this step.

# COMMAND ----------

# Missing Values Analysis

from pyspark.sql.functions import col, count, when

# 1. Filter records where DAY is missing
day_null_df = flights_silver_df.filter(col("DAY").isNull())

# 2. Total missing DAY records
print("Total Flights:", flights_silver_df.count())
print("Missing DAY:", day_null_df.count())

# 3. Check availability of other date components
day_null_df.select(
    count("*").alias("DAY_NULL_TOTAL"),
    count(when(col("YEAR").isNull(), 1)).alias("YEAR_ALSO_NULL"),
    count(when(col("MONTH").isNull(), 1)).alias("MONTH_ALSO_NULL"),
    count(when(col("DAY_OF_WEEK").isNull(), 1)).alias("DAY_OF_WEEK_ALSO_NULL")
).show()

# 4. Distribution by MONTH and DAY_OF_WEEK
day_null_df.groupBy(
    "MONTH", "DAY_OF_WEEK"
).count().orderBy(
    "MONTH", "DAY_OF_WEEK"
).show(100, truncate=False)

# 5. Sample records
day_null_df.select(
    "YEAR", "MONTH", "DAY", "DAY_OF_WEEK",
    "AIRLINE", "FLIGHT_NUMBER",
    "ORIGIN_AIRPORT", "DESTINATION_AIRPORT",
    "SCHEDULED_DEPARTURE"
).show(20, truncate=False)

# COMMAND ----------

# ============================================================
# DAY – STEP 2: RECOVERY CANDIDATE ANALYSIS
# ============================================================

from pyspark.sql.functions import (
    col, countDistinct, collect_set, when, count,
    monotonically_increasing_id
)

# 1. Records where DAY is missing but MONTH is available
day_recovery_df = (
    flights_silver_df
    .filter(
        col("DAY").isNull() &
        col("MONTH").isNotNull()
    )
    .withColumn("_row_id", monotonically_increasing_id())
)

# 2. Reference records with complete date components
reference_df = flights_silver_df.filter(
    col("YEAR").isNotNull() &
    col("MONTH").isNotNull() &
    col("DAY").isNotNull() &
    col("DAY_OF_WEEK").isNotNull()
)

# 3. Match missing DAY records with reference flights
matching_columns = [
    "YEAR",
    "MONTH",
    "DAY_OF_WEEK",
    "AIRLINE",
    "FLIGHT_NUMBER",
    "ORIGIN_AIRPORT",
    "DESTINATION_AIRPORT",
    "SCHEDULED_DEPARTURE"
]

m = day_recovery_df.alias("m")
r = reference_df.alias("r")

candidate_matches_df = m.join(
    r,
    on=[
        col(f"m.{c}") == col(f"r.{c}")
        for c in matching_columns
    ],
    how="left"
)

# 4. Count distinct candidate days for each missing record
candidate_summary_df = candidate_matches_df.groupBy(
    col("m._row_id")
).agg(
    countDistinct(col("r.DAY")).alias("CANDIDATE_DAY_COUNT"),
    collect_set(col("r.DAY")).alias("CANDIDATE_DAYS")
)

# 5. Summarize candidate availability
candidate_summary_df.groupBy(
    "CANDIDATE_DAY_COUNT"
).count().orderBy(
    "CANDIDATE_DAY_COUNT"
).show(truncate=False)

# 6. Overall candidate statistics
candidate_summary_df.select(
    count("*").alias("TOTAL_RECORDS"),
    count(
        when(col("CANDIDATE_DAY_COUNT") == 0, 1)
    ).alias("NO_CANDIDATE"),
    count(
        when(col("CANDIDATE_DAY_COUNT") == 1, 1)
    ).alias("UNIQUE_CANDIDATE"),
    count(
        when(col("CANDIDATE_DAY_COUNT") > 1, 1)
    ).alias("MULTIPLE_CANDIDATES")
).show()

# 7. Inspect sample unique candidates
candidate_summary_df.filter(
    col("CANDIDATE_DAY_COUNT") == 1
).show(20, truncate=False)

# COMMAND ----------

# ============================================================
# DAY – STEP 3: VALIDATE UNIQUE CANDIDATE DAYS
# ============================================================

from pyspark.sql.functions import (
    col, lit, to_date, date_format, weekday, count,
    when, sum as spark_sum
)

# 1. Keep records with exactly one candidate day
unique_candidates_df = candidate_summary_df.filter(
    col("CANDIDATE_DAY_COUNT") == 1
)

# 2. Join candidate days with original missing DAY records
unique_candidates_df = unique_candidates_df.join(
    day_recovery_df.select(
        "_row_id",
        "YEAR",
        "MONTH",
        "DAY_OF_WEEK"
    ),
    on="_row_id",
    how="inner"
)

# 3. Extract the single candidate DAY
unique_candidates_df = unique_candidates_df.withColumn(
    "CANDIDATE_DAY",
    col("CANDIDATE_DAYS")[0]
)

# 4. Construct candidate date and calculate its weekday
from pyspark.sql.functions import concat

unique_candidates_df = unique_candidates_df.withColumn(
    "CANDIDATE_DATE",
    to_date(
        concat(
            col("YEAR").cast("string"), lit("-"),
            col("MONTH").cast("string"), lit("-"),
            col("CANDIDATE_DAY").cast("string")
        ),
        "yyyy-M-d"
    )
).withColumn(
    "CALCULATED_DAY_OF_WEEK",
    weekday(col("CANDIDATE_DATE")) + 1
)

# 5. Validate candidate weekday against original DAY_OF_WEEK
unique_candidates_df = unique_candidates_df.withColumn(
    "WEEKDAY_MATCH",
    col("DAY_OF_WEEK") == col("CALCULATED_DAY_OF_WEEK")
)

# 6. Summarize validation results
unique_candidates_df.groupBy(
    "WEEKDAY_MATCH"
).count().show()

# 7. Inspect validation samples
unique_candidates_df.select(
    "YEAR",
    "MONTH",
    "CANDIDATE_DAY",
    "DAY_OF_WEEK",
    "CALCULATED_DAY_OF_WEEK",
    "WEEKDAY_MATCH"
).show(20, truncate=False)

# COMMAND ----------

# ============================================================
# DAY – STEP 4: RECOVERY CANDIDATE SUMMARY
# ============================================================

from pyspark.sql.functions import count, when

# 1. Summarize candidate recovery status
candidate_summary_df.groupBy(
    "CANDIDATE_DAY_COUNT"
).count().orderBy(
    "CANDIDATE_DAY_COUNT"
).show()

# 2. Count weekday-validated unique candidates
print(
    "Weekday Validated Unique Candidates:",
    unique_candidates_df.filter(
        col("WEEKDAY_MATCH") == True
    ).count()
)

# 3. Calculate recovery percentages
total_day_missing = day_recovery_df.count()

print("Total DAY Missing Records:", total_day_missing)
print(
    "Unique Validated Candidates:",
    unique_candidates_df.filter(
        col("WEEKDAY_MATCH") == True
    ).count()
)

# COMMAND ----------

# DBTITLE 1,DAY – STEP 5: FINAL RECOVERY STATUS SUMMARY
# ============================================================
# DAY – STEP 5: FINAL RECOVERY STATUS SUMMARY
# ============================================================

from pyspark.sql.functions import col, lit, expr, weekday

# 1. Calculate recovery category counts
no_candidate_count = candidate_summary_df.filter(
    col("CANDIDATE_DAY_COUNT") == 0
).count()

# Count unique candidates validated against the recorded weekday.
# try_to_date tolerates impossible calendar dates (e.g. Feb 29, 2015)
# that the strict to_date in unique_candidates_df cannot parse.
unique_candidate_count = (
    unique_candidates_df
    .select("YEAR", "MONTH", "DAY_OF_WEEK", "CANDIDATE_DAY")
    .withColumn(
        "CANDIDATE_DATE",
        expr(
            "try_to_date("
            "concat_ws('-', cast(YEAR as string), cast(MONTH as string), "
            "cast(CANDIDATE_DAY as string)), 'yyyy-M-d')"
        )
    )
    .filter(
        col("CANDIDATE_DATE").isNotNull()
        & (col("DAY_OF_WEEK") == weekday(col("CANDIDATE_DATE")) + 1)
    )
    .count()
)

multiple_candidate_count = candidate_summary_df.filter(
    col("CANDIDATE_DAY_COUNT") > 1
).count()

# 2. Display final recovery summary
print("========== DAY RECOVERY SUMMARY ==========")
print("Total DAY Missing Records:", day_recovery_df.count())
print("Potential Recovery Candidates:", unique_candidate_count)
print("Multiple Candidate Records:", multiple_candidate_count)
print("No Candidate Records:", no_candidate_count)
print("==========================================")

# COMMAND ----------

# ============================================================
# DAY – STEP 6: RECOVER MISSING DAY VALUES
# ============================================================

from pyspark.sql.functions import col, when

# 1. Define matching columns
match_keys = [
    "YEAR",
    "MONTH",
    "DAY_OF_WEEK",
    "AIRLINE",
    "FLIGHT_NUMBER",
    "ORIGIN_AIRPORT",
    "DESTINATION_AIRPORT",
    "SCHEDULED_DEPARTURE"
]

# 2. Prepare validated recovery records
# unique_candidates_df lacks the flight-level match keys,
# so join them back from day_recovery_df via the shared _row_id
recovery_updates_df = unique_candidates_df.filter(
    col("WEEKDAY_MATCH") == True
).select(
    "_row_id",
    col("CANDIDATE_DAY").alias("RECOVERED_DAY")
).join(
    day_recovery_df.select("_row_id", *match_keys),
    on="_row_id",
    how="inner"
).select(
    *match_keys,
    "RECOVERED_DAY"
).dropDuplicates(match_keys)

# 3. Join recovery candidates with Silver DataFrame
flights_alias = flights_silver_df.alias("f")
updates_alias = recovery_updates_df.alias("u")

join_condition = col("f.YEAR").eqNullSafe(col("u.YEAR"))

for key in match_keys[1:]:
    join_condition = join_condition & (
        col(f"f.{key}").eqNullSafe(col(f"u.{key}"))
    )

joined_df = flights_alias.join(
    updates_alias,
    join_condition,
    "left"
)

# 4. Update missing DAY values
flights_silver_df = joined_df.withColumn(
    "DAY",
    when(
        col("f.DAY").isNull() & col("u.RECOVERED_DAY").isNotNull(),
        col("u.RECOVERED_DAY")
    ).otherwise(col("f.DAY"))
).select(
    *[col(f"f.{c}") for c in flights_alias.columns if c != "DAY"],
    col("DAY")
)

# 5. Verify recovery results
print("Total Flights:", flights_silver_df.count())

print(
    "Remaining Missing DAY:",
    flights_silver_df.filter(col("DAY").isNull()).count()
)

print(
    "Recovered DAY Records:",
    flights_silver_df.filter(col("DAY").isNotNull()).count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## ========================================
# MAGIC ## DAY – DATA RECOVERY SUMMARY & CLEANING DECISION
# MAGIC ## ========================================
# MAGIC
# MAGIC #### Total records: 1,048,338
# MAGIC #### Initial missing DAY values: 20,731
# MAGIC #### Potential recovery candidates: 3,161
# MAGIC #### Weekday validation passed: 3,161
# MAGIC #### Successfully recovered DAY values: 2,754
# MAGIC #### Remaining missing DAY values: 17,977
# MAGIC #
# MAGIC ### Recovery Method:
# MAGIC #### Missing DAY values were recovered using matching flight
# MAGIC #### attributes and validated candidate dates.
# MAGIC #
# MAGIC ### Cleaning Decision:
# MAGIC #### Successfully matched candidate values were updated.
# MAGIC #### Remaining missing DAY values were preserved as NULL.
# MAGIC #
# MAGIC ### Final Status:
# MAGIC #### DAY recovery process completed.
# MAGIC #### ========================================

# COMMAND ----------

print("Total Records:", flights_silver_df.count())

print(
    "Missing DAY:",
    flights_silver_df.filter(col("DAY").isNull()).count()
)

print(
    "Missing MONTH:",
    flights_silver_df.filter(col("MONTH").isNull()).count()
)

print(
    "Missing FLIGHT_DATE:",
    flights_silver_df.filter(col("FLIGHT_DATE").isNull()).count()
)

# COMMAND ----------

from pyspark.sql.functions import col

print(
    "Eligible FLIGHT_DATE Updates:",
    flights_silver_df.filter(
        col("FLIGHT_DATE").isNull() &
        col("YEAR").isNotNull() &
        col("MONTH").isNotNull() &
        col("DAY").isNotNull()
    ).count()
)

# COMMAND ----------

from pyspark.sql.functions import col, when, to_date, concat_ws

flights_silver_df = flights_silver_df.withColumn(
    "FLIGHT_DATE",
    when(
        col("FLIGHT_DATE").isNull() &
        col("YEAR").isNotNull() &
        col("MONTH").isNotNull() &
        col("DAY").isNotNull(),
        to_date(
            concat_ws("-", col("YEAR"), col("MONTH"), col("DAY")),
            "yyyy-M-d"
        )
    ).otherwise(col("FLIGHT_DATE"))
)

# COMMAND ----------

print(
    "Remaining FLIGHT_DATE NULL:",
    flights_silver_df.filter(
        col("FLIGHT_DATE").isNull()
    ).count()
)

# COMMAND ----------

missing_dates_df = flights_silver_df.filter(
    col("FLIGHT_DATE").isNull()
)

print(
    "Missing YEAR:",
    missing_dates_df.filter(col("YEAR").isNull()).count()
)

print(
    "Missing MONTH:",
    missing_dates_df.filter(col("MONTH").isNull()).count()
)

print(
    "Missing DAY:",
    missing_dates_df.filter(col("DAY").isNull()).count()
)

print(
    "All date components available:",
    missing_dates_df.filter(
        col("YEAR").isNotNull() &
        col("MONTH").isNotNull() &
        col("DAY").isNotNull()
    ).count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## FLIGHT DATE – FINAL UPDATE AND VALIDATION
# MAGIC
# MAGIC ####
# MAGIC ### 1. FLIGHT_DATE UPDATE
# MAGIC #### - Identified 28,449 records with missing FLIGHT_DATE values.
# MAGIC #### - Found 3,161 records with complete YEAR, MONTH, and DAY values.
# MAGIC #### - Updated 3,161 missing FLIGHT_DATE values using available date components.
# MAGIC #### - Preserved all existing FLIGHT_DATE values.
# MAGIC #### - Remaining FLIGHT_DATE NULL values: 25,288.
# MAGIC
# MAGIC ####
# MAGIC ### 2. REMAINING MISSING DATE INVESTIGATION
# MAGIC #### - Checked missing YEAR, MONTH, and DAY values in the remaining records.
# MAGIC #### - Found 0 records with missing YEAR values.
# MAGIC #### - Identified 7,718 records with missing MONTH values.
# MAGIC #### - Identified 17,977 records with missing DAY values.
# MAGIC #### - Confirmed that no remaining NULL FLIGHT_DATE records had all three date components available.
# MAGIC
# MAGIC ####
# MAGIC ### 3. FINAL RESULT
# MAGIC #### - Successfully updated 3,161 FLIGHT_DATE values.
# MAGIC #### - Preserved 25,288 FLIGHT_DATE NULL values because required date components were unavailable.
# MAGIC #### - No unsupported date values were imputed.
# MAGIC #### - Existing valid date values were preserved.
# MAGIC #### - Completed the FLIGHT_DATE update and missing-date investigation.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Airports final validation

# COMMAND ----------

from pyspark.sql.functions import col, count, sum, when

airports_silver_df.select(
    count("*").alias("TOTAL_RECORDS"),
    *[
        sum(
            when(col(c).isNull(), 1).otherwise(0)
        ).alias(f"{c}_NULL")
        for c in [
            "IATA_CODE",
            "AIRPORT",
            "CITY",
            "LATITUDE",
            "LONGITUDE"
        ]
    ]
).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Airlines Final Validation

# COMMAND ----------

from pyspark.sql.functions import col, count, sum, when

airlines_silver_df.select(
    count("*").alias("TOTAL_RECORDS"),
    sum(when(col("IATA_CODE").isNull(), 1).otherwise(0)).alias("IATA_CODE_NULL"),
    sum(when(col("AIRLINE").isNull(), 1).otherwise(0)).alias("AIRLINE_NULL")
).show(truncate=False)

airlines_silver_df.groupBy("IATA_CODE") \
    .count() \
    .filter(col("count") > 1) \
    .show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Flights Final Validation

# COMMAND ----------

from pyspark.sql.functions import col, count, sum, when

flights_silver_df.select(
    count("*").alias("TOTAL_RECORDS"),
    sum(when(col("YEAR").isNull(), 1).otherwise(0)).alias("YEAR_NULL"),
    sum(when(col("MONTH").isNull(), 1).otherwise(0)).alias("MONTH_NULL"),
    sum(when(col("DAY").isNull(), 1).otherwise(0)).alias("DAY_NULL"),
    sum(when(col("FLIGHT_DATE").isNull(), 1).otherwise(0)).alias("FLIGHT_DATE_NULL")
).show(truncate=False)

# COMMAND ----------

# Save Silver Delta Tables

airports_silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.silver_airports")

airlines_silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.silver_airlines")

flights_silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.silver_flights")

# COMMAND ----------

# Verify Saved Silver Delta Tables

from pyspark.sql.functions import count

silver_tables = [
    "workspace.default.silver_airports",
    "workspace.default.silver_airlines",
    "workspace.default.silver_flights"
]

for table_name in silver_tables:
    df = spark.table(table_name)

    print(f"\nTable: {table_name}")
    print(f"Total Records: {df.count()}")
    print(f"Columns: {len(df.columns)}")

# COMMAND ----------

# MAGIC %md
# MAGIC