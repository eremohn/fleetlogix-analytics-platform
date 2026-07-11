-- Conectar a la base de datos
USE DATABASE FLEETLOGIX_DW;
USE SCHEMA ANALYTICS;


SELECT 'dim_date' as tabla, COUNT(*) as total FROM dim_date
UNION ALL
SELECT 'dim_vehicle', COUNT(*) FROM dim_vehicle
UNION ALL
SELECT 'dim_driver', COUNT(*) FROM dim_driver
UNION ALL
SELECT 'dim_route', COUNT(*) FROM dim_route
UNION ALL
SELECT 'dim_customer', COUNT(*) FROM dim_customer
UNION ALL
SELECT 'dim_time', COUNT(*) FROM dim_time
UNION ALL
SELECT 'fact_deliveries', COUNT(*) FROM fact_deliveries;