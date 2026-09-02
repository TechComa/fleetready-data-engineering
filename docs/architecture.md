# FleetReady Architecture

## Overview
FleetReady implements a Medallion Architecture in Azure Databricks to transform synthetic aviation data into business insight.

## Data Flow 

> Synthetic Data Generator
> Raw CSV Files
> Unity Catalog Volume
> Bronze Delta Tables
> Silver Validated Delta Tables
> Gold Analytics Tables
> Fleet Readiness & Operational KPIs


## Source Data

Four synthetic source datasets are generated:
- Aircraft Master Data
- Flight Activity
- Maintenance Events
- Parts Inventory

The generator purposely introduces data quality issues to test downstram validation logic.

## Bronze Layer
Schema:
    'workspace.fleetready_bronze'
Tables:
    'aircraft'
    'flights'
    'maintenance'
    'parts'
Bronze save source records while adding:
    '_ingested_at'
    '_source_file'
    '_source_path'
Raw files are stored in the Unity Catalog Volume:
    '/volumes/workspace/fleetready_bronze/raw_files'

## Silver Layer
Schema:
    'workspace.fleetready_silver'
Silver Performs:
    > Business-key deduplication
    > Identifier Atandardization
    > Date Conversion
    > Flight hour Validation
    > Maintenance metric validation
    > Missing cost quality flagging
    > Supplier normalization
    > Inventory Validation
Tables:
    'aircraft'
    'flights'
    'maintenance'
    'parts'

## Gold Layer
Schema:
    'workspace.fleetready_gold'

Gold contains business analytical models:
    'fleet_readiness'
    'aircraft_performance'
    'component_reliability'
    'parts_inventory_risk'
    'executive_kpis'

## Design Principles
### Raw Data  Preservation
    Bronze preserves source information before business transformations are applied
### Data Quality Seperation
    Validation and standardization happens in the silver to keep from changing original source.
### Business Modeling
    Gold combines operational datasents into models designed around fleet readiness rather then source system structures.
### Traceability
    Ingestion metadata provides visibility into when and from which sources each Bronze record originated.
## Platform

- Azure Databricks
- Databricks Serverless Compute
- Apache Spark / PySpark
- Delta Lake
- Unity Catalog
- Python
- SQL
