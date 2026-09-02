# FleetReady Data Dictionary
## Aircraft
| Field | Description |
|---|---|
| aircraft_id | Unique aircraft identifier |
| aircraft_type | Synthetic aircraft classification |
| manufacturer | Aircraft manufacturer |
| manufacture_year | Manufacturing year |
| squadron | Assigned synthetic squadron |
| home_base | Assigned operating base |
| status | Current simulated aircraft status |

## Flight Activity

| Field | Description |
|---|---|
| flight_id | Unique flight identifier |
| aircraft_id | Aircraft performing the flight |
| flight_date | Date of flight activity |
| mission_type | Simulated mission category |
| departure_base | Flight origin |
| landing_base | Flight destination |
| flight_hours | Recorded flight duration |

## Maintenance Events

| Field | Description |
|---|---|
| maintenance_id | Unique maintenance-event identifier |
| aircraft_id | Aircraft receiving maintenance |
| part_id | Associated part when applicable |
| component_category | Aircraft system/component category |
| maintenance_type | Preventive or corrective maintenance classification |
| failure_code | Synthetic failure classification |
| priority | Maintenance priority |
| opened_date | Maintenance start date |
| closed_date | Maintenance completion date when applicable |
| maintenance_hours | Labor/activity duration |
| downtime_hours | Aircraft downtime attributed to the event |
| maintenance_cost | Recorded maintenance cost when available |
| maintenance_status | Current event status |
| cost_missing_flag | Silver quality indicator for unknown maintenance cost |

## Parts Inventory

| Field | Description |
|---|---|
| part_id | Unique inventory-part identifier |
| component_name | Synthetic component description |
| component_category | Component system/category |
| quantity_on_hand | Current simulated inventory quantity |
| reorder_level | Threshold used to identify replenishment risk |
| unit_cost | Simulated cost per unit |
| supplier | Synthetic supplier or Unknown when source value is missing |
| lead_time_days | Simulated supplier lead time |

## Ingestion Metadata

Bronze tables also contain:

| Field | Description |
|---|--- |
| _ingested_at | Databricks ingestion timestamp |
| _source_file | Original source filename |
| _source_path | Unity Catalog Volume source path |