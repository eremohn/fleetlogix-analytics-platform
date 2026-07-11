-- 1. Ver conteo de registros por tabla
SELECT 'vehicles' as tabla, COUNT(*) as total FROM vehicles
UNION ALL
SELECT 'drivers', COUNT(*) FROM drivers
UNION ALL
SELECT 'routes', COUNT(*) FROM routes
UNION ALL
SELECT 'trips', COUNT(*) FROM trips
UNION ALL
SELECT 'deliveries', COUNT(*) FROM deliveries
UNION ALL
SELECT 'maintenance', COUNT(*) FROM maintenance
ORDER BY tabla;

-- 2. Ver una muestra de datos de cada tabla (5 registros)
SELECT * FROM vehicles LIMIT 5;
SELECT * FROM drivers LIMIT 5;
SELECT * FROM routes LIMIT 5;
SELECT * FROM trips LIMIT 5;
SELECT * FROM deliveries LIMIT 5;
SELECT * FROM maintenance LIMIT 5;

-- 3. Verificar integridad referencial (no debe haber registros huérfanos)
SELECT 
    (SELECT COUNT(*) FROM trips t LEFT JOIN vehicles v ON t.vehicle_id = v.vehicle_id WHERE v.vehicle_id IS NULL) as trips_sin_vehiculo,
    (SELECT COUNT(*) FROM trips t LEFT JOIN drivers d ON t.driver_id = d.driver_id WHERE d.driver_id IS NULL) as trips_sin_conductor,
    (SELECT COUNT(*) FROM trips t LEFT JOIN routes r ON t.route_id = r.route_id WHERE r.route_id IS NULL) as trips_sin_ruta,
    (SELECT COUNT(*) FROM deliveries d LEFT JOIN trips t ON d.trip_id = t.trip_id WHERE t.trip_id IS NULL) as deliveries_sin_trip,
    (SELECT COUNT(*) FROM maintenance m LEFT JOIN vehicles v ON m.vehicle_id = v.vehicle_id WHERE v.vehicle_id IS NULL) as maintenance_sin_vehiculo;

-- 4. Estadísticas de viajes
SELECT 
    COUNT(*) as total_viajes,
    COUNT(DISTINCT vehicle_id) as vehiculos_utilizados,
    COUNT(DISTINCT driver_id) as conductores_activos,
    COUNT(DISTINCT route_id) as rutas_utilizadas,
    MIN(departure_datetime) as primer_viaje,
    MAX(departure_datetime) as ultimo_viaje,
    AVG(total_weight_kg) as peso_promedio,
    AVG(fuel_consumed_liters) as consumo_promedio
FROM trips;

-- 5. Estadísticas de entregas
SELECT 
    COUNT(*) as total_entregas,
    COUNT(DISTINCT trip_id) as viajes_con_entregas,
    AVG(package_weight_kg) as peso_promedio_paquete,
    SUM(CASE WHEN delivery_status = 'delivered' THEN 1 ELSE 0 END) as entregas_completadas,
    SUM(CASE WHEN delivery_status = 'pending' THEN 1 ELSE 0 END) as entregas_pendientes
FROM deliveries;

-- 6. Verificar la distribución de ciudades en rutas
SELECT 
    origin_city,
    destination_city,
    COUNT(*) as total_rutas,
    AVG(distance_km) as distancia_promedio
FROM routes
GROUP BY origin_city, destination_city
ORDER BY total_rutas DESC;

-- 7. Verificar mantenimientos por vehículo
SELECT 
    v.license_plate,
    v.vehicle_type,
    COUNT(m.maintenance_id) as total_mantenimientos,
    AVG(m.cost) as costo_promedio,
    MIN(m.maintenance_date) as primer_mantenimiento,
    MAX(m.maintenance_date) as ultimo_mantenimiento
FROM vehicles v
LEFT JOIN maintenance m ON v.vehicle_id = m.vehicle_id
GROUP BY v.vehicle_id, v.license_plate, v.vehicle_type
ORDER BY total_mantenimientos DESC
LIMIT 10;