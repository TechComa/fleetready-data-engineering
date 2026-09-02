-- FleetReady Business Analytics Queries

-- 1. Executive Fleet Readiness KPIs
SELECT *
FROM workspace.fleetready_gold.executive_kpis;


-- 2. Current Fleet Availability
SELECT
    total_aircraft,
    available_aircraft,
    unavailable_aircraft,
    fleet_availability_pct
FROM workspace.fleetready_gold.fleet_readiness;


-- 3. Aircraft With Highest Maintenance Downtime
SELECT
    aircraft_id,
    aircraft_type,
    manufacturer,
    squadron,
    home_base,
    status,
    total_flights,
    total_flight_hours,
    maintenance_events,
    total_maintenance_hours,
    total_downtime_hours,
    known_maintenance_cost
FROM workspace.fleetready_gold.aircraft_performance
ORDER BY total_downtime_hours DESC
LIMIT 10;


-- 4. Component Categories Driving Downtime
SELECT
    component_category,
    maintenance_events,
    maintenance_hours,
    downtime_hours,
    known_maintenance_cost,
    corrective_events,
    corrective_event_pct
FROM workspace.fleetready_gold.component_reliability
ORDER BY downtime_hours DESC;


-- 5. Parts Requiring Reorder
SELECT
    part_id,
    component_name,
    component_category,
    quantity_on_hand,
    reorder_level,
    unit_cost,
    supplier,
    lead_time_days,
    inventory_value
FROM workspace.fleetready_gold.parts_inventory_risk
WHERE inventory_status = 'REORDER'
ORDER BY quantity_on_hand ASC;


-- 6. Reorder Risk by Component Category
SELECT
    component_category,
    COUNT(*) AS parts_requiring_reorder,
    ROUND(SUM(inventory_value), 2) AS inventory_value_at_risk
FROM workspace.fleetready_gold.parts_inventory_risk
WHERE inventory_status = 'REORDER'
GROUP BY component_category
ORDER BY parts_requiring_reorder DESC;


-- 7. Maintenance Activity vs Flight Utilization
SELECT
    aircraft_id,
    total_flights,
    total_flight_hours,
    maintenance_events,
    total_maintenance_hours,
    total_downtime_hours
FROM workspace.fleetready_gold.aircraft_performance
ORDER BY maintenance_events DESC;