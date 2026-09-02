from pathlib import Path
from datetime import datetime, timedelta
import random
import pandas as pd
import numpy as np


# ---------------------------------------------
# FleetReady Synthetic Data Generator
# All records are fictonal and created for testing purposes
#---------------------------------------------


SEED = 42

random.seed(SEED)
np.random.seed(SEED)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"/"sample"
DATA_DIR.mkdir(parents=True, exist_ok=True)

# Dataset Sizes
NUM_AIRCRAFT = 100
NUM_PARTS = 500
NUM_FLIGHTS = 25_000
NUM_MAINTENANCE_EVENTS = 15_000

print("FleetReady Synthetic Data Generator")
print("---------------------------------------------")
print(f"Output Directory: {DATA_DIR}")


# ---------------------------------------------
# Aircraft Master Data 
# ---------------------------------------------

aircraft_types = [
    "Type-A",
    "Type-B",
    "Type-C",
    "Type-D"
]

manufacturers = [
    "AeroWorks",
    "SkyTech",
    "Vector Aviation"
]

squadrons = [
    "SQ-01",
    "SQ-02",
    "SQ-03",
    "SQ-04"
]

bases = [
    "Base Alpha",
    "Base Bravo",
    "Base Charlie",
    "Base Delta"
]

aircraft_records =[]

for i in range(1, NUM_AIRCRAFT + 1):
    aircraft_id = f"AC-{i:04d}"

    aircraft_records.append(
    {
         "aircraft_id": aircraft_id,
         "aircraft_type": random.choice(aircraft_types),
         "manufacturer": random.choice(manufacturers),
         "manufacture_year": random.randint(2008, 2024),
         "squadron": random.choice(squadrons),
         "home_base": random.choice(bases),
         "status": random.choices(
             ["Active", "Maintenance", "Limited"],
             weights=[75, 15, 10],
             k=1
        )[0],
    }
)

aircraft_df = pd.DataFrame(aircraft_records)

aircraft_output = DATA_DIR / "aircraft_master.csv"





#---------------------------------------------
# Parts Inventory Data
#---------------------------------------------  

components_categories = [
    "Engine",
    "Avionics",
    "Hydraulics",
    "Landing Gear",
    "Fuel System", 
    "Cooling"
]

suppliers = [
    "AeroSupply Co.",
    "Vector Components",
    "Skyline Aviation Supply",
    "Precision Aero Parts",
    "Integrated Flight Systems"
]

parts_records = []

for i in range(1, NUM_PARTS + 1):
    part_id = f"PT{i:04d}"
    category = random.choice(components_categories)
    reorder_level = random.randint(5, 25)

    # Most parts will have a healthy inventory, but some will be low to simulate reorder scenarios
    # intentionally skewing distribution to fall near or below their reorder level.

    if random.random() < 0.20:
        quantity_on_hand = random.randint(0, reorder_level)
    else:
        quantity_on_hand = random.randint(
            reorder_level + 1,
            reorder_level + 75
        )
    parts_records.append(
        {
            "part_id": part_id,
            "component_name": f"{category} Component {i:03d}",
            "component_category": category,
            "quantity_on_hand": quantity_on_hand,
            "reorder_level": reorder_level,
            "unit_cost": round(
                random.uniform(250.00, 25000.00),
                2
            ),
            "supplier": random.choice(suppliers),
            "lead_time_days": random.randint(5, 60),
        }
    )
parts_df =  pd.DataFrame(parts_records)

parts_output = DATA_DIR / "parts_inventory.csv"



# ----------------------------------------------
# Flight Activity Data
# ----------------------------------------------


mission_types = [
    "Training",
    "Transport",
    "Test",
    "Patrol",
    "Support"
]

flight_records = []

start_date = datetime(2025, 1, 1)
end_date = datetime(2025, 12, 31)

date_range_days = (end_date - start_date).days

for i in range(1, NUM_FLIGHTS + 1):
    aircraft_id = random.choice(
        aircraft_df["aircraft_id"].tolist()
    )

    flight_date = start_date + timedelta(
        days=random.randint(0, date_range_days)
    )

    flight_hours = round(
        random.uniform(0.5, 8.0),
        1
    )

    departure_base = random.choice(bases)

    # Ensure arrival base is different from departure base, while some flights return to the same base.

    if random.random() < 0.75:
        landing_base = departure_base
    else:
        landing_base = random.choice(
            [base for base in bases if base != departure_base]
        )

    mission_completed = random.choices(
        [True, False],
        weights=[94, 6],
        k=1
    )[0]

    flight_records.append(
        {
            "flight_id": f"FLT{i:06d}",
            "aircraft_id": aircraft_id,
            "flight_date": flight_date.date(),
            "flight_hours": flight_hours,
            "mission_type": random.choice(mission_types),
            "departure_base": departure_base,
            "landing_base": landing_base,
            "mission_completed": mission_completed
        }
    )

flight_df = pd.DataFrame(flight_records)

flight_output = DATA_DIR / "flight_activity.csv"




#----------------------------------------------
# Maintenance Event Data
#----------------------------------------------

maintenance_types = [
    "Scheduled",
    "Unscheduled",
    "Inspection",
    "Corrective",
    "Preventive"
]

failure_codes = [
    "ENG-001",
    "AVN-002",
    "HYD-003",
    "ELE-004",
    "LG-005",
    "NAV-006",
    "FUEL-007",
    "COOL-008"
]

priorities = [
    "Low",
    "Medium",
    "High",
    "Critical"
]

maintenance_records = []

maintenance_start = datetime(2025, 1, 1)
maintenance_end = datetime(2025, 12, 31)

maintenance_date_range = (
    maintenance_end - maintenance_start
).days

for i in range(1, NUM_MAINTENANCE_EVENTS + 1):
    aircraft_id = random.choice(
        aircraft_df["aircraft_id"].tolist()
    )

    part_row = parts_df.sample(
        n=1,
        random_state=None
    ).iloc[0]

    part_id = part_row["part_id"]
    component_category = part_row["component_category"]

    opened_date = maintenance_start + timedelta(
        days=random.randint(
            0,
            maintenance_date_range
        )
    )

    repair_days = random.randint(0, 14)

    closed_date = opened_date + timedelta(
        days=repair_days
    )

    maintenance_type = random.choices(
        maintenance_types,
        weights=[25, 35, 10, 20, 10],
        k=1
    )[0]

    priority = random.choices(
        priorities,
        weights=[20, 45, 25, 10],
        k=1
    )[0]

    maintenance_hours = round(
        random.uniform(1.0, 80.8),
        1
    )

    downtime_hours = round(
        maintenance_hours
        * random.uniform(1.0, 3.0),
        1
    )

    maintenance_cost = round(
        random.uniform(500.00, 50000.00),
        2
    )

    maintenance_status = random.choices(
        ["Closed", "Open"],
        weights=[92, 8],
        k=1
    )[0]

    if maintenance_status == "Open":
        closed_date_value = None
    else:
        closed_date_value = closed_date.date()

    maintenance_records.append(
        {
            "maintenance_id": f"MNT{i:06d}",
            "aircraft_id": aircraft_id,
            "part_id": part_id,
            "component_category": component_category,
            "maintenance_type": maintenance_type,
            "failure_code": random.choice(failure_codes),
            "priority": priority,
            "opened_date": opened_date.date(),
            "closed_date": closed_date_value,
            "maintenance_hours": maintenance_hours,
            "downtime_hours": downtime_hours,
            "maintenance_cost": maintenance_cost,
            "maintenance_status": maintenance_status
            
        }
    )

maintenance_df = pd.DataFrame(
    maintenance_records
)

maintenance_output = (
    DATA_DIR/"maintenance_events.csv"
)



# =========================================================
# 5. INJECT DATA QUALITY ISSUES
# =========================================================

print("\nInjecting intentional data quality issues...")


# ----- FLIGHT DATA -----

# Invalid negative flight hours
invalid_flight_indexes = flight_df.sample(
    frac=0.005,
    random_state=SEED
).index

flight_df.loc[
    invalid_flight_indexes,
    "flight_hours"
] = -1.0


# Duplicate flight records
flight_duplicates = flight_df.sample(
    frac=0.005,
    random_state=SEED + 1
)

flight_df = pd.concat(
    [flight_df, flight_duplicates],
    ignore_index=True
)


# ----- MAINTENANCE DATA -----

# Missing maintenance costs
missing_cost_indexes = maintenance_df.sample(
    frac=0.02,
    random_state=SEED
).index

maintenance_df.loc[
    missing_cost_indexes,
    "maintenance_cost"
] = np.nan


# Missing part IDs
missing_part_indexes = maintenance_df.sample(
    frac=0.01,
    random_state=SEED + 2
).index

maintenance_df.loc[
    missing_part_indexes,
    "part_id"
] = None


# Duplicate maintenance records
maintenance_duplicates = maintenance_df.sample(
    frac=0.01,
    random_state=SEED + 3
)

maintenance_df = pd.concat(
    [maintenance_df, maintenance_duplicates],
    ignore_index=True
)


# ----- PARTS DATA -----

# Missing supplier values
missing_supplier_indexes = parts_df.sample(
    frac=0.03,
    random_state=SEED
).index

parts_df.loc[
    missing_supplier_indexes,
    "supplier"
] = None



# --------------------------------------------------------
# Final Source Files
# --------------------------------------------------------

aircraft_df.to_csv(
    DATA_DIR / "aircraft_master.csv",
    index=False
)

parts_df.to_csv(
    DATA_DIR / "parts_inventory.csv",
    index=False
)

flight_df.to_csv(
    DATA_DIR / "flight_activity.csv",
    index=False

)

maintenance_df.to_csv(
    DATA_DIR / "maintenance_events.csv",
    index=False
)

print("Final source files saved.")


#-------------------------------------------------------
# Validate generated data
# ------------------------------------------------------

print("\n======================================")
print("FleetReady Dataset Summary")
print("====================================")

print(f"Aircraft records: {len(aircraft_df):,}")
print(f"Parts records: {len(parts_df):,}")
print(f"Flight records: {len(flight_df):,}")
print(f"Maintenance records: {len(maintenance_df):,}")

print("\nData Quality Issues")
print("-------------------------------------------")

print(
    "Invalid flight hours:",
    (flight_df["flight_hours"] <= 0).sum()

)

print(
   "Duplicate flight IDs:", 
   flight_df["flight_id"].duplicated().sum() 
)

print(
    "Missing maintenace costs:",
    maintenance_df["maintenance_cost"].isna().sum()

)

print(
    "Missing maintenance part IDs:",
    maintenance_df["part_id"].isna().sum()

)

print(
    "Duplicate maintenance IDs:",
    maintenance_df["maintenance_id"].duplicated().sum()

)

print(
    "Missing part suppliers:",
    parts_df["supplier"].isna().sum()

)