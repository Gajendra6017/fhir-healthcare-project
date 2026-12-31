# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "3822ad24-3aa2-434b-8d44-e4f239b1e217",
# META       "default_lakehouse_name": "lh_fhir_demo",
# META       "default_lakehouse_workspace_id": "480d2311-5dbd-40f1-baf8-e993283da897",
# META       "known_lakehouses": [
# META         {
# META           "id": "3822ad24-3aa2-434b-8d44-e4f239b1e217"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# DATA SOURCE
# -----------
# The public HAPI FHIR R4 API : "https://hapi.fhir.org/baseR4"
# Either Ingest data directly from API or download the files from API and 
# upload it to blob container and complete the rest of the assignment

# Required resources:
#   - Patient
#   - Encounter
#   - Observation
#   - Condition

import requests
import json
import os

BASE_URL = "https://hapi.fhir.org/baseR4"
RESOURCES = ["Patient", "Encounter", "Observation", "Condition"]
RAW_PATH = "/lakehouse/default/Files/raw_fhir"

os.makedirs(RAW_PATH, exist_ok=True)

def fetch_fhir_resource(resource_name, max_pages=5, count_per_page=100):
    url = f"{BASE_URL}/{resource_name}?_count={count_per_page}&_format=json"
    page = 1
    all_entries = []
    
    headers = {"Accept": "application/fhir+json"}
    
    while url and page <= max_pages:
        print(f"Fetching {resource_name} - Page {page}...")
        response = requests.get(url, headers=headers, timeout=30)
        response.raise_for_status()
        bundle = response.json()
        
        entries = bundle.get("entry", [])
        all_entries.extend([e.get("resource") for e in entries if "resource" in e])
        
        # Check for pagination 'next' link
        next_url = None
        for link in bundle.get("link", []):
            if link.get("relation") == "next":
                next_url = link.get("url")
                break
        url = next_url
        page += 1

    # Write raw JSON lines to Lakehouse Files
    output_file = f"{RAW_PATH}/{resource_name.lower()}.json"
    with open(output_file, "w", encoding="utf-8") as f:
        for record in all_entries:
            f.write(json.dumps(record) + "\n")
            
    print(f"Saved {len(all_entries)} {resource_name} records to {output_file}")

for res in RESOURCES:
    fetch_fhir_resource(res, max_pages=5, count_per_page=100)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC create SCHEMA if not exists lh_fhir_demo.bronze

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import requests
import json
import os

BASE_URL = "https://hapi.fhir.org/baseR4"
RESOURCES = ["Patient", "Encounter", "Observation", "Condition"]
RAW_PATH = "/lakehouse/default/Files/raw_fhir"

os.makedirs(RAW_PATH, exist_ok=True)

def fetch_fhir_resource(resource_name, max_pages=5, count_per_page=100):
    url = f"{BASE_URL}/{resource_name}?_count={count_per_page}&_format=json"
    page = 1
    all_entries = []
    
    headers = {"Accept": "application/fhir+json"}
    
    while url and page <= max_pages:
        print(f"Fetching {resource_name} - Page {page}...")
        response = requests.get(url, headers=headers, timeout=30)
        response.raise_for_status()
        bundle = response.json()
        
        entries = bundle.get("entry", [])
        all_entries.extend([e.get("resource") for e in entries if "resource" in e])
        
        # Check for pagination 'next' link
        next_url = None
        for link in bundle.get("link", []):
            if link.get("relation") == "next":
                next_url = link.get("url")
                break
        url = next_url
        page += 1

    # Write raw JSON lines to Lakehouse Files
    output_file = f"{RAW_PATH}/{resource_name.lower()}.json"
    with open(output_file, "w", encoding="utf-8") as f:
        for record in all_entries:
            f.write(json.dumps(record) + "\n")
            
    print(f"Saved {len(all_entries)} {resource_name} records to {output_file}")

for res in RESOURCES:
    fetch_fhir_resource(res, max_pages=5, count_per_page=100)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_patient_raw = spark.read.json(
    "abfss://fabric_DEV@onelake.dfs.fabric.microsoft.com/lh_fhir_demo.Lakehouse/Files/raw_fhir/patient.json"
)

display(df_patient_raw)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Reads ALL part_*.jsonl files inside the folder automatically
df_patient_raw = spark.read.json("abfss://fabric_DEV@onelake.dfs.fabric.microsoft.com/lh_fhir_demo.Lakehouse/Files/raw_fhir/patient.json")
df_encounter_raw = spark.read.json("abfss://fabric_DEV@onelake.dfs.fabric.microsoft.com/lh_fhir_demo.Lakehouse/Files/raw_fhir/encounter.json")
df_observation_raw = spark.read.json("abfss://fabric_DEV@onelake.dfs.fabric.microsoft.com/lh_fhir_demo.Lakehouse/Files/raw_fhir/observation.json")
df_condition_raw = spark.read.json("abfss://fabric_DEV@onelake.dfs.fabric.microsoft.com/lh_fhir_demo.Lakehouse/Files/raw_fhir/condition.json")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(df_patient_raw)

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
