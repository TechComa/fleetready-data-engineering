# Databricks notebook source
# FleetReady -Bronze Ingestion
# End to End Aviation data engineering project

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.fleetready_bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.fleetready_silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.fleetready_gold")

print("FleetReady schemas created successfully.")

# COMMAND ----------

# Create a Unity Catalog Volume for FleetReady raw source files

spark.sql("""
          CREATE VOLUME IF NOT EXISTS workspace.fleetready_bronze.raw_files
          """)
raw_path = "/Volumes/workspace/fleetready_bronze/raw_files"
print(f"FleetReady raw data volume ready: {raw_path}")/Volumes/workspace/fleetready_bronze/raw_files

# COMMAND ----------

# Verify FleetReady Source files

raw_path = "/Volumes/workspace/fleetready_bronze/raw_files"
files = dbutils.fs.ls(raw_path)

print("FleetReady Raw Source Files")
print("_" * 50)

for file in files:
    print(f"{file.name:<30} {file.size:>12,} bytes")

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit

# FleetReady Bronze Layer
# Preserve raw source records and add ingestion metadata.

raw_path = "/Volumes/workspace/fleetready_bronze/raw_files"
bronze_schema = "workspace.fleetready_bronze"

sources = {
    "aircraft": "aircraft_master.csv",
    "flights": "flight_activity.csv",
    "maintenance": "maintenance_events.csv",
    "parts": "parts_inventory.csv"
}

for table_name, file_name in sources.items():

    file_path = f"{raw_path}/{file_name}"

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(file_path)
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_file", lit(file_name))
        .withColumn("_source_path", lit(file_path))
    )

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{bronze_schema}.{table_name}")
    )

    print(
        f"Created {bronze_schema}.{table_name}: "
        f"{df.count():,} records"
    )

# COMMAND ----------

# Validate Bronze layer record counts

bronze_tables = [
    "aircraft",
    "flights",
    "maintenance",
    "parts"
]

print("FLEETREADY BRONZE VALIDATION")
print("=" * 50)

total_records = 0

for table in bronze_tables:
    df = spark.table(f"workspace.fleetready_bronze.{table}")
    count = df.count()
    total_records += count

    print(f"{table:<15} {count:>10,} records")

print("-" * 50)
print(f"{'TOTAL':<15} {total_records:>10,} records")