# Databricks notebook source
from pyspark.sql import functions as F

# ============================================================
# FleetReady - Gold Analytics
# Business-ready aviation operational analytics
# ============================================================

silver = "workspace.fleetready_silver"
gold = "workspace.fleetready_gold"

aircraft = spark.table(f"{silver}.aircraft")
flights = spark.table(f"{silver}.flights")
maintenance = spark.table(f"{silver}.maintenance")
parts = spark.table(f"{silver}.parts")

print("FLEETREADY GOLD - SILVER SOURCES")
print("=" * 50)
print(f"Aircraft:     {aircraft.count():,}")
print(f"Flights:      {flights.count():,}")
print(f"Maintenance:  {maintenance.count():,}")
print(f"Parts:        {parts.count():,}")

# COMMAND ----------

# ============================================================
# GOLD 1: Fleet Readiness Summary
# ============================================================

fleet_readiness = (
    aircraft
    .agg(
        F.count("*").alias("total_aircraft"),

        F.sum(
            F.when(
                F.lower(F.col("status")) == "active",
                1
            ).otherwise(0)
        ).alias("available_aircraft")
    )
    .withColumn(
        "unavailable_aircraft",
        F.col("total_aircraft") - F.col("available_aircraft")
    )
    .withColumn(
        "fleet_availability_pct",
        F.round(
            F.col("available_aircraft") /
            F.col("total_aircraft") * 100,
            2
        )
    )
)

display(fleet_readiness)


# COMMAND ----------

# ============================================================
# GOLD 2: Aircraft Operational Performance
# ============================================================

flight_metrics = (
    flights
    .groupBy("aircraft_id")
    .agg(
        F.count("*").alias("total_flights"),
        F.round(
            F.sum("flight_hours"),
            2
        ).alias("total_flight_hours")
    )
)

maintenance_metrics = (
    maintenance
    .groupBy("aircraft_id")
    .agg(
        F.count("*").alias("maintenance_events"),

        F.round(
            F.sum("maintenance_hours"),
            2
        ).alias("total_maintenance_hours"),

        F.round(
            F.sum("downtime_hours"),
            2
        ).alias("total_downtime_hours"),

        F.round(
            F.sum("maintenance_cost"),
            2
        ).alias("known_maintenance_cost")
    )
)

aircraft_performance = (
    aircraft
    .select(
        "aircraft_id",
        "aircraft_type",
        "manufacturer",
        "squadron",
        "home_base",
        "status"
    )
    .join(
        flight_metrics,
        "aircraft_id",
        "left"
    )
    .join(
        maintenance_metrics,
        "aircraft_id",
        "left"
    )
    .fillna({
        "total_flights": 0,
        "total_flight_hours": 0.0,
        "maintenance_events": 0,
        "total_maintenance_hours": 0.0,
        "total_downtime_hours": 0.0,
        "known_maintenance_cost": 0.0
    })
)

display(
    aircraft_performance
    .orderBy(
        F.col("total_downtime_hours").desc()
    )
    .limit(10)
)

# COMMAND ----------

# ============================================================
# GOLD 3: Component Reliability
# ============================================================

component_reliability = (
    maintenance
    .groupBy("component_category")
    .agg(
        F.count("*").alias("maintenance_events"),

        F.round(
            F.sum("maintenance_hours"),
            2
        ).alias("maintenance_hours"),

        F.round(
            F.sum("downtime_hours"),
            2
        ).alias("downtime_hours"),

        F.round(
            F.sum("maintenance_cost"),
            2
        ).alias("known_maintenance_cost"),

        F.sum(
            F.when(
                F.col("maintenance_type") == "Corrective",
                1
            ).otherwise(0)
        ).alias("corrective_events")
    )
    .withColumn(
        "corrective_event_pct",
        F.round(
            F.col("corrective_events") /
            F.col("maintenance_events") * 100,
            2
        )
    )
)

display(
    component_reliability
    .orderBy(
        F.col("downtime_hours").desc()
    )
)

# COMMAND ----------

# ============================================================
# GOLD 4: Parts Inventory Risk
# ============================================================

parts_risk = (
    parts
    .withColumn(
        "inventory_status",
        F.when(
            F.col("quantity_on_hand") <=
            F.col("reorder_level"),
            "REORDER"
        ).otherwise("OK")
    )
    .withColumn(
        "inventory_value",
        F.round(
            F.col("quantity_on_hand") *
            F.col("unit_cost"),
            2
        )
    )
)

reorder_risk = (
    parts_risk
    .filter(
        F.col("inventory_status") == "REORDER"
    )
    .orderBy(
        F.col("quantity_on_hand").asc()
    )
)

print(
    f"Parts requiring reorder: "
    f"{reorder_risk.count():,}"
)

display(reorder_risk)

# COMMAND ----------

# ============================================================
# Persist FleetReady Gold Analytics Tables
# ============================================================

gold_tables = {
    "fleet_readiness": fleet_readiness,
    "aircraft_performance": aircraft_performance,
    "component_reliability": component_reliability,
    "parts_inventory_risk": parts_risk
}

for table_name, df in gold_tables.items():
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"workspace.fleetready_gold.{table_name}")
    )

    print(
        f"Created workspace.fleetready_gold.{table_name}: "
        f"{df.count():,} records"
    )

# COMMAND ----------

# ============================================================
# GOLD 5: Executive FleetReady KPIs
# ============================================================

total_aircraft = aircraft.count()

active_aircraft = aircraft.filter(
    F.lower(F.col("status")) == "active"
).count()

fleet_availability_pct = round(
    (active_aircraft / total_aircraft) * 100,
    2
)

total_flights = flights.count()

total_flight_hours = (
    flights
    .agg(F.sum("flight_hours"))
    .first()[0]
)

total_maintenance_events = maintenance.count()

total_downtime_hours = (
    maintenance
    .agg(F.sum("downtime_hours"))
    .first()[0]
)

parts_requiring_reorder = reorder_risk.count()

total_parts = parts.count()

parts_reorder_pct = round(
    (parts_requiring_reorder / total_parts) * 100,
    2
)

executive_kpis = spark.createDataFrame(
    [(
        total_aircraft,
        active_aircraft,
        fleet_availability_pct,
        total_flights,
        round(float(total_flight_hours), 2),
        total_maintenance_events,
        round(float(total_downtime_hours), 2),
        total_parts,
        parts_requiring_reorder,
        parts_reorder_pct
    )],
    [
        "total_aircraft",
        "active_aircraft",
        "fleet_availability_pct",
        "total_flights",
        "total_flight_hours",
        "maintenance_events",
        "total_downtime_hours",
        "total_parts",
        "parts_requiring_reorder",
        "parts_reorder_pct"
    ]
)

display(executive_kpis)

# COMMAND ----------

(
    executive_kpis.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "workspace.fleetready_gold.executive_kpis"
    )
)

print("FleetReady Executive KPI table created successfully.")