# Databricks notebook source
# MAGIC %md
# MAGIC # Create Schema

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create the silver schema if it does not already exist, so the notebook can be rerun safely.
# MAGIC create schema if not exists workspace.capstone_silver

# COMMAND ----------

# MAGIC %md
# MAGIC # COLLISIONS

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load 2019 and 2020 collisions

# COMMAND ----------

# Load the 2019 and 2020 bronze collision tables and check whether their columns and data types match.
# Result: the column names match (True) but at least one data type differs (False); it is fixed below.
from pyspark.sql import functions as F
c19=spark.table("workspace.capstone_bronze.bronze_collisions_2019")
c20=spark.table("workspace.capstone_bronze.bronze_collisions_2020")

print(c19.columns==c20.columns)
print(c19.dtypes==c20.dtypes)

# COMMAND ----------

# MAGIC %md
# MAGIC ## check which dtypes differ since dtypes returned False

# COMMAND ----------

for (name19, type19), (name20, type20) in zip(c19.dtypes, c20.dtypes):
    if type19 != type20:
        print(name19, type19, type20)

# COMMAND ----------

# MAGIC %md
# MAGIC ### convert 2019 C_VEHS into a string so it matches 2020

# COMMAND ----------

c19=c19.withColumn("C_VEHS", F.col("C_VEHS").cast("string"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### confirm types now match

# COMMAND ----------

print(c19.dtypes==c20.dtypes)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Combine 2019 and 2020 collisions

# COMMAND ----------

collisions=c19.unionByName(c20)
print(c19.count(), c20.count(), collisions.count())

# COMMAND ----------

print(collisions.columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ## profile coded columns

# COMMAND ----------

# Profiling: list every distinct value in each coded column to find which unknown codes exist
# (UU, U, NN, N, QQ, Q) and where padding is inconsistent (for example 1 versus 01).
# Findings: months and hours mix 1 and 01; C_VEHS contains a stray "**"; no XX codes appear.
# `coded` is reused by the cleaning cells below.
coded=["C_MNTH", "C_WDAY", "C_HOUR", "C_SEV", "C_VEHS", "C_CONF", "C_RCFG", "C_WTHR",
         "C_RSUR", "C_RALN", "C_TRAF", "V_TYPE", "P_SEX", "P_PSN", "P_ISEV", "P_SAFE", "P_USER"]
for c in coded:
    print(c, sorted([str(r[0]) for r in collisions.select(c).distinct().collect()]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## profile non numeric values in P_AGE, P_ID, V_ID, V_YEAR

# COMMAND ----------

# Profiling: show the values in P_AGE, P_ID, V_ID and V_YEAR that are not plain numbers.
# try_cast gives null when the text is not a number, so only codes like UU, NN, UUUU, NNNN and "*" are listed.
# Findings: P_AGE has UU (31,429) and NN (1,703); P_ID has UU (5,725) and NN (1,691).
for c in ["P_AGE","P_ID", "V_ID", "V_YEAR"]:
    odd=(collisions
         .where(F.expr(f"try_cast({c} as int) is null"))
         .groupBy(c)
         .count())
    print(c)
    odd.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Flag dummy person and vehicle records

# COMMAND ----------

# Flag dummy records before cleaning. The data dictionary uses NN ("not applicable") for placeholder rows:
# P_ID = NN means no real person (e.g. a parked car), V_TYPE = NN means no real vehicle (e.g. a pedestrian).
# Flagging first means gold can exclude dummy persons from people counts after the NN codes are nulled below.
silver=(collisions
        .withColumn("is_dummy_person", F.col("P_ID")=="NN")
        .withColumn("is_dummy_vehicle", F.col("V_TYPE")=="NN"))


# COMMAND ----------

# MAGIC %md
# MAGIC ## check counts

# COMMAND ----------

silver.groupBy("is_dummy_person", "is_dummy_vehicle").count().show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Replace unknown and Not applicable codes with null

# COMMAND ----------

unknown_codes=["UU", "U", "N", "NN", "UUU", "NNN", "*", "**"]
for c in coded:
    cleaned=F.trim(F.col(c).cast("string"))
    silver=silver.withColumn(c, F.when(cleaned.isin(unknown_codes), F.lit(None)).otherwise(cleaned))

for c in coded:
    print(c, sorted([str(r[0]) for r in silver.select(c).distinct().collect()]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## pad code to two characters

# COMMAND ----------

# Cleaning rule 2: left-pad codes to two characters (1 becomes 01, 0 becomes 00).
# The two years wrote some codes differently, and the lookup table and weather file use two-digit codes,
# so padding is needed for the joins in gold to match. Values that are already two characters, and nulls, are unchanged.
two_digit=["C_MNTH", "C_HOUR", "C_CONF", "C_RCFG", "C_TRAF", "V_TYPE", "P_SAFE"]
for c in two_digit:
    silver=silver.withColumn(c, F.lpad(F.col(c), 2, "0"))

for c in two_digit:
    print(c, sorted([str(r[0]) for r in silver.select(c).distinct().collect()]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Convert numeric columns to whole numbers

# COMMAND ----------

silver=(silver
        .withColumn ("C_YEAR", F.col("C_YEAR").cast("int"))
        .withColumn("C_VEHS", F.expr("try_cast(C_VEHS as int)"))
        .withColumn("P_AGE", F.expr("try_cast(P_AGE as int)"))
        .withColumn("V_YEAR", F.expr("try_cast(V_YEAR as int)")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the result

# COMMAND ----------

silver.select("C_YEAR", "C_VEHS", "P_AGE", "V_YEAR").printSchema()
print(silver.where(F.col("P_AGE").isNull()).count())
print(silver.where(F.col("V_YEAR").isNull()).count())
silver.agg(F.min("P_AGE"), F.max("P_AGE")).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add age group start

# COMMAND ----------

# Add age_group_start (0, 5, 10 ... 95) so collisions can join to the population table, which uses 5-year age groups.
# floor(age / 5) * 5 gives the start of the group; least(..., 95) puts every age from 95 up into one "95+" group.
# Unknown ages stay null instead of being forced into a group.
silver=silver.withColumn(
    "age_group_start", F.when(F.col("P_AGE").isNull(), F.lit(None))
    .otherwise(F.least(F.floor(F.col("P_AGE") / 5) * 5, F.lit(95)).cast("int")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## check the result

# COMMAND ----------

silver.groupBy("age_group_start").count().orderBy("age_group_start").show(25)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save silver collisions

# COMMAND ----------

(silver.write
 .mode("overwrite")
 .option("overwriteSchema", "true")
 .saveAsTable("workspace.capstone_silver.silver_collisions"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## verify new silver df

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) as total_rows 
# MAGIC from workspace.capstone_silver.silver_collisions

# COMMAND ----------

# MAGIC %md
# MAGIC # WEATHER

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load and inspect bronze weather

# COMMAND ----------

# silver_weather, step 1: load the bronze weather table and inspect it.
# The weather data is AI-generated (illustrative, not observed data), as shown in the data_source column.
# Expect 24 rows (2 years x 12 months); all columns are still text because bronze keeps raw values.
weather=spark.table("workspace.capstone_bronze.bronze_weather")

weather.printSchema()
print(weather.count())
weather.show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Convert weather columns to numbers
# MAGIC

# COMMAND ----------

# silver_weather, step 2: convert text columns to proper types so they can be used in calculations and joins.
# C_YEAR becomes an integer (matches C_YEAR in silver_collisions); the weather measures become decimals.
# try_cast returns null instead of an error for bad values. C_MNTH stays text ("01" to "12") to match collisions.
silver_weather=(weather
    .withColumn("C_YEAR", F.expr("try_cast(C_YEAR as int)"))
    .withColumn("mean_temp_c", F.expr("try_cast(mean_temp_c as double)"))
    .withColumn("total_precip_mm", F.expr("try_cast(total_precip_mm as double)"))
    .withColumn("total_snowfall_cm", F.expr("try_cast(total_snowfall_cm as double)"))
    .withColumn("cities_included", F.expr("try_cast(cities_included as int)")))
        

# COMMAND ----------

# MAGIC %md
# MAGIC ## verify silver_weather

# COMMAND ----------

silver_weather.printSchema()
silver_weather.where(F.col("mean_temp_c").isNull() | F.col("total_precip_mm").isNull() | F.col("total_snowfall_cm").isNull()).count()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save silver_weather

# COMMAND ----------

(silver_weather.write
 .mode("overwrite")
 .option("overwriteSchema", "true")
 .saveAsTable("workspace.capstone_silver.silver_weather"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## verify silver weather

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) as total_rows,
# MAGIC        count(distinct concat_ws('-', C_YEAR, C_MNTH)) as distinct_year_months
# MAGIC from workspace.capstone_silver.silver_weather

# COMMAND ----------

# MAGIC %md
# MAGIC # POPULATION

# COMMAND ----------

# MAGIC %md
# MAGIC ## Inspect population

# COMMAND ----------

# silver_population, step 1: load the bronze Statistics Canada population table and inspect it.
# Expect 132 rows = 2 years x 3 gender values x 22 age rows ("All ages", twenty 5-year groups, "100 years and older").
# Most columns (GEO, DGUID, UOM, VECTOR, ...) are Statistics Canada bookkeeping and are dropped in silver.
population=spark.table("workspace.capstone_bronze.bronze_population")

population.printSchema()
print(population.count())
population.select("REF_DATE").distinct().show()
population.select("Gender").distinct().show(truncate=False)
population.select("Age_group").distinct().show(50, truncate=False)

      

# COMMAND ----------

# MAGIC %md
# MAGIC ## population control check

# COMMAND ----------

# MAGIC %md
# MAGIC ### do the age groups add up to the "all Ages" total?

# COMMAND ----------

# MAGIC %sql
# MAGIC select REF_DATE,
# MAGIC        sum(case when Age_group <> 'All ages' then VALUE end) as sum_of_groups,
# MAGIC        max(case when Age_group = 'All ages' then value end) as all_ages_total
# MAGIC from workspace.capstone_bronze.bronze_population
# MAGIC where Gender = 'Total - gender'
# MAGIC group by REF_DATE
# MAGIC order by REF_DATE

# COMMAND ----------

# MAGIC %md
# MAGIC ### do men and women add up to the combined  total

# COMMAND ----------

# MAGIC %sql
# MAGIC select REF_DATE,
# MAGIC     sum(case when Gender in ('Men+', 'Women+') then VALUE end) as men_plus_women,
# MAGIC     max(case when Gender = 'Total - gender' then VALUE end) as total_gender
# MAGIC from workspace.capstone_bronze.bronze_population
# MAGIC where Age_group = 'All ages'
# MAGIC group by REF_DATE
# MAGIC order by REF_DATE

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build silver population

# COMMAND ----------

# silver_population: drop total rows, map ages and sex to match collisions, and add up the population.
silver_population=(population
    .where((F.col("Age_group") != "All ages") & (F.col("Gender") != "Total - gender"))
    .withColumn("C_YEAR", F.col("REF_DATE").cast("int"))
    .withColumn("P_SEX", F.when(F.col("Gender") == "Men+", "M").when(F.col("Gender") == "Women+", "F"))
    .withColumn("age_group_start", F.least(F.regexp_extract(F.col('Age_group'), r"^(\d+)",1).cast("int"), F.lit(95)))
    .groupBy("C_YEAR", "P_SEX", "age_group_start")
    .agg(F.sum("VALUE").alias("population")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### check table

# COMMAND ----------

# Check: 80 rows and yearly totals match the control totals.
print(silver_population.count())
silver_population.groupBy("C_YEAR").agg(F.sum("population")).show()
silver_population.orderBy("C_YEAR", "P_SEX", "age_group_start").show(10)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Save silver population

# COMMAND ----------

(silver_population.write
 .mode("overwrite")
 .option("overwriteSchema", "true")
 .saveAsTable("workspace.capstone_silver.silver_population"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### verify silver populaton table

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) as total_rows,
# MAGIC        count(distinct concat_ws('|', C_YEAR, P_SEX, age_group_start)) as distict_keys
# MAGIC from workspace.capstone_silver.silver_population
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC # LOOKUP TABLE

# COMMAND ----------

# MAGIC %md
# MAGIC ## Inspect bronze lookup

# COMMAND ----------

# silver_lookup: load the bronze code lookup and check it has 228 rows, with each variable and code listed once.
lookup=spark.table("workspace.capstone_bronze.bronze_lookup")

lookup.printSchema()
print(lookup.count())
print(lookup.select("variable").distinct().count())
print(lookup.select("variable", "code").distinct().count())
lookup.show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save silver lookup

# COMMAND ----------

silver_lookup=(lookup
    .withColumn("variable", F.trim(F.col("variable")))
    .withColumn("code", F.trim(F.col("code")))
    .withColumn("description", F.trim(F.col("description"))))

(silver_lookup.write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.capstone_silver.silver_lookup"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check every collision code exists in the lookup

# COMMAND ----------

# Check: every code in silver_collisions has a description in the lookup (each list should be empty).
silver_c=spark.table("workspace.capstone_silver.silver_collisions")
lookup_cols=[c for c in coded if c != "C_VEHS"]

for c in lookup_cols:
    codes=silver_c.select(c).where(F.col(c).isNotNull()).distinct()
    valid=silver_lookup.where(F.col("variable") ==c).select(F.col("code").alias(c))
    missing=codes.join(valid, on=c, how="left_anti")
    print(c, [r[0] for r in missing.collect()])

# COMMAND ----------

# MAGIC %md
# MAGIC ## list silver tables

# COMMAND ----------

# MAGIC %sql
# MAGIC show tables in workspace.capstone_silver