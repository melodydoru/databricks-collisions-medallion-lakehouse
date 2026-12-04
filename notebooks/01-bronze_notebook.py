# Databricks notebook source
# MAGIC %md
# MAGIC # Create Bronze Schema
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create the bronze schema if it does not exist.
# MAGIC create schema if not exists capstone_bronze;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create 2019 collisions df

# COMMAND ----------

# Bronze: read the raw 2019 collisions CSV and add ingestion_timestamp and source_file metadata columns.
# Data types are inferred here, so silver standardizes them later.
from pyspark.sql import functions as F

bronze_df_collisions_2019 = (spark.read
    .option("header",True)  
    .option("inferschema",True)
    .csv("/Volumes/workspace/capstone_rawdata/capstone_rawdata/collisions/2019_collisions.csv")
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_file", F.col("_metadata.file_path")))

display(bronze_df_collisions_2019)

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save 2019 collisions table

# COMMAND ----------

bronze_df_collisions_2019.write.mode("overwrite").option("overwriteschema","true").saveAsTable("workspace.capstone_bronze.bronze_collisions_2019")


# COMMAND ----------

# MAGIC %md
# MAGIC ## Create 2020 collisions df
# MAGIC

# COMMAND ----------

# Bronze: read the raw 2020 collisions CSV and add ingestion_timestamp and source_file metadata columns.
# Data types are inferred here, so silver standardizes them later.
bronze_df_collisions_2020=(spark.read
    .option("header",True)  
    .option("inferschema",True)
    .csv("/Volumes/workspace/capstone_rawdata/capstone_rawdata/collisions/2020_collisions.csv")
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_file", F.col("_metadata.file_path")))
display(bronze_df_collisions_2020)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Save 2020 Collisions Table

# COMMAND ----------

bronze_df_collisions_2020.write.mode("overwrite").option("overwriteschema","true").saveAsTable("workspace.capstone_bronze.bronze_collisions_2020")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create population df

# COMMAND ----------

# Bronze: read the raw Statistics Canada population CSV and add ingestion_timestamp and source_file metadata.
# "Age group" is renamed to Age_group because Delta tables do not allow spaces in column names.
population_df=(spark.read
    .option("header",True)
    .option("inferschema",True)
    .csv("/Volumes/workspace/capstone_rawdata/capstone_rawdata/population/Population_estimates.csv")
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_file", F.col("_metadata.file_path"))
    .withColumnRenamed("Age group", "Age_group"))
display(population_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save population to table

# COMMAND ----------

population_df.write.mode("overwrite").option("overwriteschema","true").saveAsTable("workspace.capstone_bronze.bronze_population")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create lookup df
# MAGIC

# COMMAND ----------

# Bronze: read the code lookup CSV built from the NCDB data dictionary, and add metadata columns.
# No inferSchema, so codes stay as text and keep their leading zeros (01, 02).
lookup_df=(spark.read
.option("header",True)
.option("quote", "\"")
.option("escape", "\"")
.csv("/Volumes/workspace/capstone_rawdata/capstone_rawdata/look-up-table/ncdb_data_dictionary_lookup.csv")
.withColumn("ingestion_timestamp", F.current_timestamp())
.withColumn("source_file", F.col("_metadata.file_path")))
display(lookup_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save lookup table

# COMMAND ----------

lookup_df.write.mode("overwrite").saveAsTable("workspace.capstone_bronze.bronze_lookup")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create weather df
# MAGIC

# COMMAND ----------

# Bronze: read the AI-generated national monthly weather CSV (illustrative, not observed data)
# and add ingestion_timestamp and source_file metadata. No inferSchema, so all columns are text.
weather_df=(spark.read.csv("/Volumes/workspace/capstone_rawdata/capstone_rawdata/weather/",header=True)
.withColumn("ingestion_timestamp",F.current_timestamp())
.withColumn("source_file",F.col("_metadata.file_path")))
display(weather_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save weather table

# COMMAND ----------

weather_df.write.mode("overwrite").saveAsTable("workspace.capstone_bronze.bronze_weather")