# fleetready-data-engineering - Aviation Data Engineering Platform

FleetReady is an end to end aviation data engineering project built to demonstrate how operational aircraft, flight, maintenance, and parts inventory
data can be transformed into analytic ready information for fleet readiness .

The project uses Python generated synthetic aviation data, Azure Databricks, PySpark, Delta Lake, Unity Catalog, and Medallion Architecture to ingest, validate,
clean transform and analyze more than 40,000 operational records.

All aircraft, maintenance, supplier, cost, and operational results are simulated for portfolio.


## Business Questions
FleetReady was designed to answer:

- What percentage of the simulated fleet is currently available?
- Which aircraft experience the greates maintenance related downtime?
- How does maintenance activity compare with flight utilization?
- Which component categories contribute most to maintenance and downtime?
- Which inventory items have reached or fallen below their reorder threshold?

## Architecture
Synthetic Aviation Data Generator
             |
             v
       Raw CSV Sources
             |
             v
+---------------------------+
| BRONZE                    |
| Raw Delta Tables          |
| + ingestion metadata      |
+---------------------------+
             |
             v
+---------------------------+
| SILVER                    |
| Data quality              |
| Deduplication             |
| Validation                |
| Standardization           |
+---------------------------+
             |
             v
+---------------------------+
| GOLD                      |
| Business-ready analytics  |
+---------------------------+
             |
             +------------------+
             |                  |
             v                  v
      Fleet Readiness     Aircraft Performance
      Component Reliability
      Parts Inventory Risk
      Executive KPIs


## Technology Stack
- Azure Databricks
- Apache Spark / PySpark
- Delta Lake
- Unity Catalog
- Python
- SQL
- Databricks Serverless Compute
- Git/GitHub

## Dataset
The synthetic data generator creates four related aviation datasets:

    Dataset                  Records
---------------------------------------
- Aircraft                     100
- Flight Activity            25,125
- Maintenance Events         15,150
- Parts Inventory              500
---------------------------------------
     Total                   40,875

The generator intentionally introduces data quality problems so that the pipeline demonstrates realistc validation.

## Data Quality Engineering
The Bronze audit detected:

Quality Issue                       Detected
----------------------------------------------
Duplicate Flight IDs                   125
Invalid Flight Hours Records           125
Duplicate Maintenance IDs              150
Missing Maintenance Costs              302
Missing Maintenance Part IDs           150
Missing Part Suppliers                  15

## Silver Layer
Aplies business value transformations including deduplication identifier standardization, date conversion, operational validation,
supplier normalization and quality flags.

Missing maintenance costs are retained and flagged instead of being converted to zero because an unknown cost and true zero can represent different meanings.


## Gold Analytics
FleetReady produces five Delta Tables:
- fleet_readiness
- aircraft_performance
- component_reliability
- parts_inventory_risk
- executive_kpis

## Results
The completed pipeline produced:

   KPI                        Results
----------------------------------------
Total Aircraft                   100
Active Aircraft                   74
Fleet Availiability               74%
Valid Flight Hours              24,875
Total Flight Hours             106,055.4
Valid Maintenance Events        15,000
Total Downtime Hours         1,229,409.1
Parts Tracked                      500
Parts Requiring Reorder          90 (18%)


## Additional Findings
- Avionics generated the highest maintenance activity with 3,083 events.
- Avionics also accounted for approximately 245,912 downtime hours.
- Landing Gear recorded 2,731 maintenance events and approximately 222,759 downtime hours.
- Engine maintenance had the highest corrective event percentage versus other categories with approximately 20.29%

## Repository Structure

fleetready-data-engineering
- data/
   > sample/
- docs/
  > architecture.md
  > data_dictionary.md
  > screenshots/
- notebooks/
  > 01_Bronze_ingestion.py
  > 02_Silver_Transformations.py
  > 03_Gold_Analytics.py
- sql/
  > business_queries.sql
- src/
  > generate_data.py
- .gitignore
- LICENSE
- README.md
- requirements.txt

## Pipeline

1. Synthetic Data Generation
src/generate_data.py generates reproducible aircraft, flight, maintenance, and inventory data while intentionally injecting quality issues.
2. Bronze: Raw Ingestion
01_Bronze_ingestion.py loads the four CSV sources into Delta tables while preserving sources records and adding ingestion metadata for traceability
3. Silver: Data Quality
02_Silver_Transformations.py profiles and transforms Bronze records by applying validation, deduplication, standardization and missing data handling
4. Gold: Operational Analytics
03_Gold_Analytics.py combines the validated Silver datasets into models for fleet readiness, aircraft performance, component reliability, inventory risk, and executive KPIs.

## Future Enhancements
- Power BI fleet readiness dashboard
- Automated Databricks workflow scheduling
- Incremental ingestion
- Delta Lake change data processing
- Predictive maintenance modeling


### Created By
Julia Johnson
B.S Software Development - Big Data & Analytics 
Data Engineering | Software Development | Data Quality

Portfolio: TechComa.dev