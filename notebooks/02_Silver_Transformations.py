# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ============================================================
# FleetReady - Silver Transformations
# Clean, validate, deduplicate, and standardize Bronze data
# ============================================================

bronze = "workspace.fleetready_bronze"
silver = "workspace.fleetready_silver"

aircraft_bronze = spark.table(f"{bronze}.aircraft")
flights_bronze = spark.table(f"{bronze}.flights")
maintenance_bronze = spark.table(f"{bronze}.maintenance")
parts_bronze = spark.table(f"{bronze}.parts")

print("FLEETREADY SILVER - SOURCE COUNTS")
print("=" * 45)
print(f"Aircraft:     {aircraft_bronze.count():,}")
print(f"Flights:      {flights_bronze.count():,}")
print(f"Maintenance:  {maintenance_bronze.count():,}")
print(f"Parts:        {parts_bronze.count():,}")

# COMMAND ----------

# ============================================================
# Bronze Data Quality Audit
# ============================================================

duplicate_flights = (
    flights_bronze
    .groupBy("flight_id")
    .count()
    .filter(F.col("count") > 1)
)

duplicate_maintenance = (
    maintenance_bronze
    .groupBy("maintenance_id")
    .count()
    .filter(F.col("count") > 1)
)

invalid_flight_hours = flights_bronze.filter(
    (F.col("flight_hours") < 0) |
    F.col("flight_hours").isNull()
)

missing_maintenance_cost = maintenance_bronze.filter(
    F.col("maintenance_cost").isNull()
)

missing_maintenance_parts = maintenance_bronze.filter(
    F.col("part_id").isNull()
)

missing_suppliers = parts_bronze.filter(
    F.col("supplier").isNull()
)

print("FLEETREADY BRONZE DATA QUALITY AUDIT")
print("=" * 55)

print(
    f"Duplicate flight IDs:          "
    f"{duplicate_flights.count():,}"
)

print(
    f"Invalid flight-hour records:   "
    f"{invalid_flight_hours.count():,}"
)

print(
    f"Duplicate maintenance IDs:     "
    f"{duplicate_maintenance.count():,}"
)

print(
    f"Missing maintenance costs:     "
    f"{missing_maintenance_cost.count():,}"
)

print(
    f"Missing maintenance part IDs:  "
    f"{missing_maintenance_parts.count():,}"
)

print(
    f"Missing part suppliers:        "
    f"{missing_suppliers.count():,}"
)

# COMMAND ----------

# ============================================================
# SILVER: Aircraft
# Standardize master aircraft records
# ============================================================

aircraft_silver = (
    aircraft_bronze
    .dropDuplicates(["aircraft_id"])
    .withColumn("aircraft_id", F.upper(F.trim("aircraft_id")))
    .withColumn("aircraft_type", F.trim("aircraft_type"))
    .withColumn("manufacturer", F.trim("manufacturer"))
    .withColumn("squadron", F.upper(F.trim("squadron")))
    .withColumn("home_base", F.trim("home_base"))
    .withColumn("status", F.initcap(F.trim("status")))
    .filter(F.col("aircraft_id").isNotNull())
)

print(f"Aircraft Bronze: {aircraft_bronze.count():,}")
print(f"Aircraft Silver: {aircraft_silver.count():,}")

# COMMAND ----------

# ============================================================
# SILVER: Flights
# Deduplicate and validate operational flight records
# ============================================================

flights_silver = (
    flights_bronze

    # Remove duplicate business keys
    .dropDuplicates(["flight_id"])

    # Standardize identifiers/text
    .withColumn("flight_id", F.upper(F.trim("flight_id")))
    .withColumn("aircraft_id", F.upper(F.trim("aircraft_id")))
    .withColumn("mission_type", F.trim("mission_type"))
    .withColumn("departure_base", F.trim("departure_base"))
    .withColumn("landing_base", F.trim("landing_base"))

    # Convert operational dates
    .withColumn("flight_date", F.to_date("flight_date"))

    # Enforce required fields
    .filter(F.col("flight_id").isNotNull())
    .filter(F.col("aircraft_id").isNotNull())
    .filter(F.col("flight_date").isNotNull())

    # Reject impossible flight durations
    .filter(
        F.col("flight_hours").isNotNull() &
        (F.col("flight_hours") >= 0)
    )
)

print(f"Flights Bronze: {flights_bronze.count():,}")
print(f"Flights Silver: {flights_silver.count():,}")
print(
    f"Records removed: "
    f"{flights_bronze.count() - flights_silver.count():,}"
)

# COMMAND ----------

# ============================================================
# SILVER: Maintenance
# Deduplicate, standardize, validate, and flag incomplete costs
# ============================================================

maintenance_silver = (
    maintenance_bronze
    .dropDuplicates(["maintenance_id"])

    .withColumn(
        "maintenance_id",
        F.upper(F.trim("maintenance_id"))
    )
    .withColumn(
        "aircraft_id",
        F.upper(F.trim("aircraft_id"))
    )
    .withColumn(
        "part_id",
        F.upper(F.trim("part_id"))
    )

    .withColumn(
        "component_category",
        F.trim("component_category")
    )
    .withColumn(
        "maintenance_type",
        F.trim("maintenance_type")
    )
    .withColumn(
        "priority",
        F.initcap(F.trim("priority"))
    )
    .withColumn(
        "maintenance_status",
        F.initcap(F.trim("maintenance_status"))
    )

    .withColumn("opened_date", F.to_date("opened_date"))
    .withColumn("closed_date", F.to_date("closed_date"))

    # Explicit data-quality flag rather than inventing cost
    .withColumn(
        "cost_missing_flag",
        F.col("maintenance_cost").isNull()
    )

    .filter(F.col("maintenance_id").isNotNull())
    .filter(F.col("aircraft_id").isNotNull())

    .filter(
        F.col("maintenance_hours").isNull() |
        (F.col("maintenance_hours") >= 0)
    )

    .filter(
        F.col("downtime_hours").isNull() |
        (F.col("downtime_hours") >= 0)
    )

    .filter(
        F.col("maintenance_cost").isNull() |
        (F.col("maintenance_cost") >= 0)
    )
)

print(f"Maintenance Bronze: {maintenance_bronze.count():,}")
print(f"Maintenance Silver: {maintenance_silver.count():,}")

print(
    "Records with unknown cost retained: "
    f"{maintenance_silver.filter(F.col('cost_missing_flag')).count():,}"
)

# COMMAND ----------

# ============================================================
# SILVER: Parts Inventory
# Standardize inventory data and handle missing suppliers
# ============================================================

parts_silver = (
    parts_bronze
    .dropDuplicates(["part_id"])

    .withColumn(
        "part_id",
        F.upper(F.trim("part_id"))
    )

    .withColumn(
        "component_category",
        F.trim("component_category")
    )

    .withColumn(
        "supplier",
        F.when(
            F.col("supplier").isNull() |
            (F.trim(F.col("supplier")) == ""),
            F.lit("Unknown")
        ).otherwise(F.trim(F.col("supplier")))
    )

    .filter(F.col("part_id").isNotNull())

    .filter(
        F.col("quantity_on_hand").isNull() |
        (F.col("quantity_on_hand") >= 0)
    )

    .filter(
        F.col("reorder_level").isNull() |
        (F.col("reorder_level") >= 0)
    )

    .filter(
        F.col("unit_cost").isNull() |
        (F.col("unit_cost") >= 0)
    )
)

print(f"Parts Bronze: {parts_bronze.count():,}")
print(f"Parts Silver: {parts_silver.count():,}")

print(
    "Unknown suppliers after cleaning: "
    f"{parts_silver.filter(F.col('supplier') == 'Unknown').count():,}"
)


# COMMAND ----------

# ============================================================
# Persist FleetReady Silver tables as Delta
# ============================================================

silver_tables = {
    "aircraft": aircraft_silver,
    "flights": flights_silver,
    "maintenance": maintenance_silver,
    "parts": parts_silver
}

for table_name, df in silver_tables.items():
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"workspace.fleetready_silver.{table_name}")
    )

    print(
        f"Created workspace.fleetready_silver.{table_name}: "
        f"{df.count():,} records"
    )

# COMMAND ----------

# ============================================================
# Silver Layer Validation
# ============================================================

print("FLEETREADY SILVER VALIDATION")
print("=" * 55)

tables = ["aircraft", "flights", "maintenance", "parts"]

for table in tables:
    bronze_count = spark.table(
        f"workspace.fleetready_bronze.{table}"
    ).count()

    silver_count = spark.table(
        f"workspace.fleetready_silver.{table}"
    ).count()

    removed = bronze_count - silver_count

    print(
        f"{table:<15} "
        f"Bronze: {bronze_count:>7,} | "
        f"Silver: {silver_count:>7,} | "
        f"Removed: {removed:>5,}"
    )