# Databricks notebook source
# DBTITLE 1,import the require library
import requests
import json
from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

# DBTITLE 1,create catalog , schema and volume
spark.sql("create catalog if not exists workspace")
spark.sql("create schema if not exists workspace.default")
spark.sql("create volume if not exists workspace.default.cricket_api_project")

base_path ='/volumes/workspace/default/cricket_api_project'


# COMMAND ----------

# DBTITLE 1,CALLING CRICKET API
import requests
import json

API_KEY = "dd4dd816-1fa4-4d7b-9476-06a18b611072"

api_url = f"https://api.cricapi.com/v1/currentMatches?apikey={API_KEY}&offset=0"

response = requests.get(api_url)

response.raise_for_status()

api_data = response.json()

print(api_data.keys())

print(json.dumps(api_data, indent=2)[:2000])





# COMMAND ----------

# DBTITLE 1,SAVE RAW response in the volumes
import json

base_path = "/Volumes/workspace/default/cricket_api_project"

raw_file_path = f'{base_path}/current_matches_raw.json'

with open(raw_file_path, 'w') as file:
    json.dump(api_data, file, indent=4)

print("RAW API data is saved at:", raw_file_path)

# COMMAND ----------

# DBTITLE 1,CREATE BRONZE LAYER DATAFRAME OR TABLE

import json

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType
)

from pyspark.sql.functions import current_timestamp

api_url = "/Volumes/workspace/default/cricket_api_project"
api_data = response.json()

# Step 1: Prepare Bronze Layer data
bronze_layer = [{
    "source_api": api_url,
    "raw_json": json.dumps(api_data),
    "ingestion_time": None
}]

# Step 2: Define Bronze Schema
bronze_schema = StructType([
    StructField("source_api", StringType(), True),
    StructField("raw_json", StringType(), True),
    StructField("ingestion_time", TimestampType(), True)
])

# Step 3: Create Bronze DataFrame
bronze_df = spark.createDataFrame(
    bronze_layer,
    schema=bronze_schema
)

# Step 4: Add ingestion timestamp
bronze_df = bronze_df.withColumn(
    "ingestion_time",
    current_timestamp()
)

# Step 5: Display Bronze DataFrame
display(bronze_df)


# COMMAND ----------

# DBTITLE 1,SAVE  A BRONZE TABLE
bronze_df.write\
    .format('delta')\
    .mode('overwrite')\
    .saveAsTable("workspace.default.current_bronze_current_matches")


print("BRONZE TABLE CREATED SUCCESFULLY")
