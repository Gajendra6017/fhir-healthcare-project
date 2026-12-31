# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# PARAMETERS CELL ********************

today_file = 'file'#'LMS_09-02-2023.csv'
processed_date = '9999-09-09'


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


storage_account_name = "fabricprojectgajju"
relative_path = "raw"
container_name = "fabricproject"

adls_path = "abfss://%s@%s.dfs.core.windows.net/%s" % (container_name,storage_account_name,relative_path)

print("source storage account path is : ",adls_path)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

latest_path = f"{adls_path}/{today_file}"
print(latest_path)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import *
df = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(latest_path)

if df.count() > 1:
    print("file has valid data")

    df_new = df.withColumn("processing_date",lit(processed_date))
    df_new.write.format("csv")\
                .option("header",True)\
                .partitionBy("processing_date")\
                .mode("append").save("abfss://fabricproject@fabricprojectgajju.dfs.core.windows.net/landing/") 
    print("Data written in landing zone Successfully")   

else:
    print("Data is not available")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
