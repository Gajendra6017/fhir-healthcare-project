# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "aa02a89e-caf3-4103-98cd-b1eefd952439",
# META       "default_lakehouse_name": "LH_bronze",
# META       "default_lakehouse_workspace_id": "480d2311-5dbd-40f1-baf8-e993283da897",
# META       "known_lakehouses": [
# META         {
# META           "id": "aa02a89e-caf3-4103-98cd-b1eefd952439"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC # Welcome to your new notebook
# MAGIC # Type here in the cell editor to add code!
# MAGIC drop schema LH_bronze.bronze

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

notebookutils.fs.help()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

notebookutils.lakehouse.help()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
