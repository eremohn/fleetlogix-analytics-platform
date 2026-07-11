-- =====================================================
-- FLEETLOGIX - ANÁLISIS DE QUERIES
-- 13 Consultas SQL organizadas por complejidad
-- =====================================================

-- =====================================================
-- QUERIES BÁSICAS (3 queries)
-- =====================================================

-- ---------------------------------------------------------------------
-- Query 1: Contar vehículos por tipo
-- Problema de negocio: Conocer la composición de la flota
-- ---------------------------------------------------------------------
EXPLAIN ANALYZE
SELECT 
    vehicle_type,
    COUNT(*) as total_vehicles,
    ROUND(COUNT(*) * 100.0 / (SELECT COUNT(*) FROM vehicles), 2) as percentage,
    COUNT(CASE WHEN status = 'active' THEN 1 END) as active_count,
    COUNT(CASE WHEN status = 'maintenance' THEN 1 END) as maintenance_count
FROM vehicles
GROUP BY vehicle_type
ORDER BY total_vehicles DESC;
-- ---------------------------------------------------------------------
-- Query 2: Listar conductores con licencia próxima a vencer
-- Problema de negocio: Prevenir problemas legales por licencias vencidas
-- ---------------------------------------------------------------------
EXPLAIN ANALYZE
SELECT 
    d.driver_id,
    d.employee_code,
    d.first_name,
    d.last_name,
    d.license_number,
    d.license_expiry,
    d.phone,
    CASE 
        WHEN d.license_expiry < CURRENT_DATE THEN 'VENCIDA'
        WHEN d.license_expiry <= CURRENT_DATE + INTERVAL '30 days' THEN 'PRÓXIMA A VENCER'
        ELSE 'VÁLIDA'
    END as license_status,
    (d.license_expiry - CURRENT_DATE) AS days_until_expiry
FROM drivers d
WHERE d.status = 'active'
  AND d.license_expiry <= CURRENT_DATE + INTERVAL '30 days'
ORDER BY d.license_expiry ASC;
-- ---------------------------------------------------------------------
-- Query 3: Total de viajes por estado de entrega
-- Problema de negocio: Monitorear operaciones en curso
-- ---------------------------------------------------------------------
EXPLAIN ANALYZE
SELECT 
    d.delivery_status,
    COUNT(*) as total_deliveries,
    ROUND(COUNT(*) * 100.0 / (SELECT COUNT(*) FROM deliveries), 2) as percentage,
    COUNT(DISTINCT d.trip_id) as trips_involved,
    SUM(d.package_weight_kg) as total_weight_kg,
    ROUND(AVG(d.package_weight_kg), 2) as avg_package_weight
FROM deliveries d
GROUP BY d.delivery_status
ORDER BY total_deliveries DESC;


-- =====================================================
-- QUERIES INTERMEDIAS (5 queries)
-- =====================================================

-- ---------------------------------------------------------------------
-- Query 4: Total de entregas por ciudad destino en los últimos 2 meses
-- Problema de negocio: Identificar demanda por ciudad para planificación de recursos
-- ---------------------------------------------------------------------
EXPLAIN ANALYZE
SELECT
    r.destination_city,
    COUNT(d.delivery_id) AS total_deliveries,
    COUNT(DISTINCT d.trip_id) AS total_trips,
    SUM(d.package_weight_kg) AS total_weight_kg,
    ROUND(AVG(d.package_weight_kg),2) AS avg_weight
FROM deliveries d
JOIN trips t 
ON d.trip_id = t.trip_id
JOIN routes r
ON t.route_id = r.route_id
WHERE d.scheduled_datetime >= CURRENT_DATE - INTERVAL '2 months'
AND d.delivery_status='delivered' 
GROUP BY r.destination_city
ORDER BY total_deliveries DESC;


-- ---------------------------------------------------------------------
-- Query 5: Conductores activos con cantidad de viajes completados
-- Problema de negocio: Evaluar carga de trabajo por conductor
-- ---------------------------------------------------------------------
EXPLAIN ANALYZE
SELECT 
    d.driver_id,
    d.employee_code,
    d.first_name || ' ' || d.last_name as full_name,
    COUNT(t.trip_id) as total_trips,
    SUM(t.total_weight_kg) as total_weight_transported,
    ROUND(AVG(t.total_weight_kg), 2) as avg_weight_per_trip,
    ROUND(SUM(t.fuel_consumed_liters), 2) as total_fuel_consumed,
    MIN(t.departure_datetime) as first_trip,
    MAX(t.departure_datetime) as last_trip,
    COUNT(DISTINCT t.route_id) as unique_routes
FROM drivers d
LEFT JOIN trips t ON d.driver_id = t.driver_id
WHERE d.status = 'active'
  AND t.status = 'completed'
GROUP BY d.driver_id, d.employee_code, d.first_name, d.last_name
HAVING COUNT(t.trip_id) > 0
ORDER BY total_trips DESC
LIMIT 20;


-- ---------------------------------------------------------------------
-- Query 6: Promedio de entregas por conductor en los últimos 6 meses
-- Problema de negocio: Medir productividad individual de conductores
-- ---------------------------------------------------------------------
EXPLAIN ANALYZE
WITH driver_deliveries AS (
    SELECT 
        d.driver_id,
        d.employee_code,
        d.first_name || ' ' || d.last_name as full_name,
        COUNT(del.delivery_id) as total_deliveries,
        COUNT(DISTINCT t.trip_id) as total_trips,
        SUM(del.package_weight_kg) as total_weight,
        COUNT(DISTINCT EXTRACT(MONTH FROM t.departure_datetime) || '/' || EXTRACT(YEAR FROM t.departure_datetime)) as active_months
    FROM drivers d
    JOIN trips t ON d.driver_id = t.driver_id
    JOIN deliveries del ON t.trip_id = del.trip_id
    WHERE d.status = 'active'
      AND t.status = 'completed'
      AND del.delivery_status = 'delivered'
      AND t.departure_datetime >= CURRENT_DATE - INTERVAL '6 months'
    GROUP BY d.driver_id, d.employee_code, d.first_name, d.last_name
)
SELECT 
    driver_id,
    employee_code,
    full_name,
    total_deliveries,
    total_trips,
    ROUND(total_deliveries::DECIMAL / NULLIF(total_trips, 0), 2) as deliveries_per_trip,
    ROUND(total_deliveries::DECIMAL / NULLIF(active_months, 0), 2) as avg_deliveries_per_month,
    ROUND(total_weight::DECIMAL / NULLIF(total_deliveries, 0), 2) as avg_package_weight
FROM driver_deliveries
ORDER BY avg_deliveries_per_month DESC
LIMIT 20;

-- ---------------------------------------------------------------------
-- Query 7: Rutas con mayor consumo de combustible por kilómetro
-- Problema de negocio: Identificar rutas ineficientes para optimización
-- ---------------------------------------------------------------------
EXPLAIN ANALYZE
SELECT 
    r.route_id,
    r.route_code,
    r.origin_city || ' → ' || r.destination_city as route_name,
    r.distance_km,
    COUNT(t.trip_id) as total_trips,
    ROUND(SUM(t.fuel_consumed_liters), 2) as total_fuel_liters,
    ROUND(SUM(t.fuel_consumed_liters) / NULLIF(SUM(r.distance_km), 0), 3) as fuel_per_km_total,
    ROUND(SUM(t.fuel_consumed_liters) / NULLIF(COUNT(t.trip_id), 0), 2) as avg_fuel_per_trip,
    ROUND(AVG(t.total_weight_kg), 2) as avg_weight
FROM routes r
JOIN trips t ON r.route_id = t.route_id
WHERE t.status = 'completed'
GROUP BY r.route_id, r.route_code, r.origin_city, r.destination_city, r.distance_km
HAVING COUNT(t.trip_id) > 10
ORDER BY fuel_per_km_total DESC
LIMIT 20;
-- ---------------------------------------------------------------------
-- Query 8: Análisis de entregas retrasadas por día de la semana
-- Problema de negocio: Identificar patrones de retraso para mejorar planificación
-- ---------------------------------------------------------------------
EXPLAIN ANALYZE
WITH delivery_analysis AS (
    SELECT 
        del.delivery_id,
        EXTRACT(DOW FROM del.scheduled_datetime) as day_of_week,
        EXTRACT(HOUR FROM del.scheduled_datetime) as hour_of_day,
        CASE 
            WHEN EXTRACT(DOW FROM del.scheduled_datetime) IN (0, 6) THEN 'Weekend'
            ELSE 'Weekday'
        END as day_type,
        del.scheduled_datetime,
        del.delivered_datetime,
        EXTRACT(EPOCH FROM (del.delivered_datetime - del.scheduled_datetime))/3600 as delivery_hours,
        CASE 
            WHEN del.delivered_datetime > del.scheduled_datetime + INTERVAL '1 hour' THEN 'Retrasado'
            ELSE 'A Tiempo'
        END as delivery_status
    FROM deliveries del
    WHERE del.delivery_status = 'delivered'
      AND del.delivered_datetime IS NOT NULL
      AND del.scheduled_datetime >= CURRENT_DATE - INTERVAL '3 months'
)
SELECT 
    CASE day_of_week
        WHEN 0 THEN 'Domingo'
        WHEN 1 THEN 'Lunes'
        WHEN 2 THEN 'Martes'
        WHEN 3 THEN 'Miércoles'
        WHEN 4 THEN 'Jueves'
        WHEN 5 THEN 'Viernes'
        WHEN 6 THEN 'Sábado'
    END as day_name,
    day_type,
    COUNT(*) as total_deliveries,
    COUNT(CASE WHEN delivery_status = 'Retrasado' THEN 1 END) as delayed_deliveries,
    ROUND(COUNT(CASE WHEN delivery_status = 'Retrasado' THEN 1 END) * 100.0 / COUNT(*), 2) as delay_percentage,
    ROUND(AVG(CASE WHEN delivery_status = 'Retrasado' THEN delivery_hours END), 2) as avg_delay_hours
FROM delivery_analysis
GROUP BY day_of_week, day_type
ORDER BY day_of_week;
-- =====================================================
-- QUERIES COMPLEJAS (5 queries)
-- =====================================================

-- ---------------------------------------------------------------------
-- Query 9: Costo de mantenimiento por kilómetro recorrido
-- Problema de negocio: Evaluar costo-beneficio de cada tipo de vehículo
-- ---------------------------------------------------------------------
EXPLAIN ANALYZE
WITH vehicle_metrics AS (
    SELECT 
        v.vehicle_id,
        v.vehicle_type,
        v.license_plate,
        COUNT(DISTINCT t.trip_id) as total_viajes,
        SUM(r.distance_km) as km_totales,
        SUM(m.cost) as costo_mantenimiento_total,
        COUNT(DISTINCT m.maintenance_id) as cantidad_mantenimientos
    FROM vehicles v
    LEFT JOIN trips t ON v.vehicle_id = t.vehicle_id
    LEFT JOIN routes r ON t.route_id = r.route_id
    LEFT JOIN maintenance m ON v.vehicle_id = m.vehicle_id
    WHERE t.status = 'completed'
    GROUP BY v.vehicle_id, v.vehicle_type, v.license_plate
)
SELECT 
    vehicle_type,
    COUNT(vehicle_id) as cantidad_vehiculos,
    SUM(total_viajes) as viajes_totales,
    SUM(km_totales) as kilometros_totales,
    SUM(costo_mantenimiento_total) as costo_total_mantenimiento,
    ROUND(SUM(costo_mantenimiento_total) / NULLIF(SUM(km_totales), 0), 2) as costo_por_km,
    ROUND(AVG(costo_mantenimiento_total / NULLIF(cantidad_mantenimientos, 0)), 2) as costo_promedio_por_mantenimiento
FROM vehicle_metrics
WHERE km_totales > 0 AND costo_mantenimiento_total > 0
GROUP BY vehicle_type
ORDER BY costo_por_km DESC;


-- ---------------------------------------------------------------------
-- Query 10: Costo de mantenimiento por kilómetro recorrido
-- Problema de negocio: Evaluar costo-beneficio de cada vehículo
-- ---------------------------------------------------------------------

EXPLAIN ANALYZE
WITH vehicle_maintenance_costs AS (
SELECT
    v.vehicle_id,
    v.license_plate,
    v.vehicle_type,
    v.capacity_kg,
    COUNT(m.maintenance_id) AS maintenance_count,
    COALESCE(SUM(m.cost),0) AS total_maintenance_cost,
    COALESCE(SUM(r.distance_km),0) AS total_distance_km,
    COALESCE(AVG(m.cost),0) AS avg_maintenance_cost
FROM vehicles v
LEFT JOIN maintenance m
ON v.vehicle_id = m.vehicle_id
LEFT JOIN trips tr
ON v.vehicle_id = tr.vehicle_id
LEFT JOIN routes r
ON tr.route_id = r.route_id
WHERE v.status='active'
GROUP BY
    v.vehicle_id,
    v.license_plate,
    v.vehicle_type,
    v.capacity_kg
)
SELECT
vehicle_id,
license_plate,
vehicle_type,
capacity_kg,
maintenance_count,
total_maintenance_cost,
total_distance_km,
ROUND(
    total_maintenance_cost / NULLIF(total_distance_km,0),
    2
) AS cost_per_km,
ROUND(
    total_maintenance_cost / NULLIF(total_distance_km,0) * 1000,
    2
) AS cost_per_100km,
ROW_NUMBER() OVER(
    ORDER BY 
    total_maintenance_cost / NULLIF(total_distance_km,0)
    ASC
) AS efficiency_rank
FROM vehicle_maintenance_costs
ORDER BY cost_per_km ASC;



-- ---------------------------------------------------------------------
-- Query 11: Ranking de conductores por eficiencia usando funciones ventana
-- Problema de negocio: Identificar top performers para incentivos
--
-- Ranking por eficiencia de combustible (efficiency_rank)
-- El ranking de eficiencia clasifica a los conductores según la cantidad de carga transportada en relación con el combustible utilizado. 
-- Un valor más alto indica un mejor aprovechamiento del combustible, permitiendo identificar conductores con prácticas operativas más eficientes.
-- 
-- Ranking por cantidad de entregas (delivery_rank)
-- El ranking de productividad clasifica a los conductores según su capacidad de completar entregas por cada viaje realizado. 
-- Esto permite identificar operadores con mayor rendimiento operativo independientemente de la cantidad total de viajes.

-- ---------------------------------------------------------------------
EXPLAIN ANALYZE
WITH driver_performance AS (
    SELECT 
        d.driver_id,
        d.employee_code,
        d.first_name || ' ' || d.last_name as full_name,
        COUNT(DISTINCT t.trip_id) as total_trips,
        COUNT(DISTINCT del.delivery_id) as total_deliveries,
        ROUND(SUM(t.fuel_consumed_liters), 2) as total_fuel,
        ROUND(SUM(t.total_weight_kg), 2) as total_weight,
        ROUND(AVG(t.fuel_consumed_liters), 2) as avg_fuel_per_trip,
        ROUND(AVG(t.total_weight_kg), 2) as avg_weight_per_trip,
        ROUND(SUM(t.total_weight_kg) / NULLIF(SUM(t.fuel_consumed_liters), 0), 2) as weight_per_fuel_efficiency,
        ROUND(COUNT(DISTINCT del.delivery_id)::DECIMAL / NULLIF(COUNT(DISTINCT t.trip_id), 0), 2) as deliveries_per_trip
    FROM drivers d
    JOIN trips t ON d.driver_id = t.driver_id
    JOIN deliveries del ON t.trip_id = del.trip_id
    WHERE d.status = 'active'
      AND t.status = 'completed'
      AND del.delivery_status = 'delivered'
      AND t.departure_datetime >= CURRENT_DATE - INTERVAL '6 months'
    GROUP BY d.driver_id, d.employee_code, d.first_name, d.last_name
    HAVING COUNT(DISTINCT t.trip_id) > 10
)
SELECT 
    driver_id,
    employee_code,
    full_name,
    total_trips,
    total_deliveries,
    total_weight,
    total_fuel,
    weight_per_fuel_efficiency,
    deliveries_per_trip,
    RANK() OVER (ORDER BY weight_per_fuel_efficiency DESC) as efficiency_rank,
    DENSE_RANK() OVER (ORDER BY deliveries_per_trip DESC) as delivery_rank,
    RANK() OVER (ORDER BY total_weight DESC) as volume_rank,
    ROUND(AVG(weight_per_fuel_efficiency) OVER (), 2) as avg_efficiency,
    ROUND(AVG(deliveries_per_trip) OVER (), 2) as avg_deliveries_per_trip,
    ROUND((weight_per_fuel_efficiency - AVG(weight_per_fuel_efficiency) OVER ()) / STDDEV(weight_per_fuel_efficiency) OVER (), 2) as z_score
FROM driver_performance
ORDER BY efficiency_rank
LIMIT 30;

-- ---------------------------------------------------------------------
-- Query 12: Análisis de tendencia de viajes con LAG y LEAD
-- Problema de negocio: Proyectar necesidades futuras basadas en tendencias

/*
 La consulta analiza la evolución mensual de los viajes completados durante los últimos 12 meses. 
 Primero agrupa la operación por mes obteniendo indicadores como cantidad de viajes,
 peso transportado, vehículos y conductores activos. 
 Luego utiliza funciones ventana LAG y LEAD para comparar períodos anteriores y posteriores, 
 permitiendo calcular variaciones porcentuales y detectar tendencias. 
 Finalmente clasifica cada período según el comportamiento de la demanda, 
 identificando crecimiento, estabilidad o descenso para facilitar la planificación operativa. 
  */
-- ---------------------------------------------------------------------
EXPLAIN ANALYZE
WITH monthly_trips AS (
    SELECT 
        DATE_TRUNC('month', departure_datetime) as month,
        COUNT(*) as total_trips,
        SUM(total_weight_kg) as total_weight,
        ROUND(AVG(total_weight_kg), 2) as avg_weight,
        COUNT(DISTINCT vehicle_id) as active_vehicles,
        COUNT(DISTINCT driver_id) as active_drivers
    FROM trips
    WHERE status = 'completed'
      AND departure_datetime >= CURRENT_DATE - INTERVAL '12 months'
    GROUP BY DATE_TRUNC('month', departure_datetime)
    ORDER BY month
),
trend_analysis AS (
    SELECT 
        month,
        total_trips,
        total_weight,
        avg_weight,
        active_vehicles,
        active_drivers,
        LAG(total_trips, 1) OVER (ORDER BY month) as prev_month_trips,
        LAG(total_trips, 2) OVER (ORDER BY month) as two_months_ago_trips,
        LEAD(total_trips, 1) OVER (ORDER BY month) as next_month_trips,
        LAG(avg_weight, 1) OVER (ORDER BY month) as prev_month_avg_weight,
        ROUND((total_trips - LAG(total_trips, 1) OVER (ORDER BY month))::DECIMAL / NULLIF(LAG(total_trips, 1) OVER (ORDER BY month), 0) * 100, 2) as mom_growth_pct,
        ROUND((total_trips - LAG(total_trips, 2) OVER (ORDER BY month))::DECIMAL / NULLIF(LAG(total_trips, 2) OVER (ORDER BY month), 0) * 100, 2) as yoy_growth_pct,
        ROUND(AVG(total_trips) OVER (ORDER BY month ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), 2) as three_month_moving_avg
    FROM monthly_trips
)
SELECT 
    TO_CHAR(month, 'YYYY-MM') as month_year,
    total_trips,
    prev_month_trips,
    COALESCE(mom_growth_pct, 0) as mom_growth_pct,
    COALESCE(yoy_growth_pct, 0) as yoy_growth_pct,
    three_month_moving_avg,
    avg_weight,
    active_vehicles,
    active_drivers,
    CASE 
        WHEN mom_growth_pct < 0 AND yoy_growth_pct < 0 THEN 'Descenso'
        WHEN mom_growth_pct > 10 AND yoy_growth_pct > 10 THEN 'Crecimiento fuerte'
        WHEN mom_growth_pct > 0 AND yoy_growth_pct > 0 THEN 'Crecimiento'
        ELSE 'Estable'
    END as trend_category
FROM trend_analysis
ORDER BY month DESC;

-- ---------------------------------------------------------------------
-- Query 13: Pivot de entregas por hora y día de la semana
-- Problema de negocio: Optimizar horarios de operación y personal
-- ---------------------------------------------------------------------
EXPLAIN ANALYZE
WITH hourly_deliveries AS (
    SELECT
        EXTRACT(DOW FROM scheduled_datetime) AS day_of_week,
        EXTRACT(HOUR FROM scheduled_datetime) AS hour_of_day,
        COUNT(*) AS total_deliveries,
        COUNT(
            CASE 
                WHEN delivery_status = 'delivered' 
                THEN 1 
            END
        ) AS completed_deliveries,
        COUNT(
            CASE 
                WHEN delivery_status = 'pending' 
                THEN 1 
            END
        ) AS pending_deliveries
    FROM deliveries
    WHERE scheduled_datetime >= CURRENT_DATE - INTERVAL '6 months'
    GROUP BY
        EXTRACT(DOW FROM scheduled_datetime),
        EXTRACT(HOUR FROM scheduled_datetime)
),
day_names AS (
    SELECT
        day_of_week,
        hour_of_day,
        total_deliveries,
        completed_deliveries,
        pending_deliveries,
        CASE day_of_week
            WHEN 0 THEN 'Domingo'
            WHEN 1 THEN 'Lunes'
            WHEN 2 THEN 'Martes'
            WHEN 3 THEN 'Miércoles'
            WHEN 4 THEN 'Jueves'
            WHEN 5 THEN 'Viernes'
            WHEN 6 THEN 'Sábado'
        END AS day_name
    FROM hourly_deliveries
),
hour_summary AS (
    SELECT
        hour_of_day,
        SUM(
            CASE 
                WHEN day_name = 'Domingo' 
                THEN total_deliveries 
                ELSE 0 
            END
        ) AS domingo,
        SUM(
            CASE 
                WHEN day_name = 'Lunes' 
                THEN total_deliveries 
                ELSE 0 
            END
        ) AS lunes,
        SUM(
            CASE 
                WHEN day_name = 'Martes' 
                THEN total_deliveries 
                ELSE 0 
            END
        ) AS martes,
        SUM(
            CASE 
                WHEN day_name = 'Miércoles' 
                THEN total_deliveries 
                ELSE 0 
            END
        ) AS miercoles,
        SUM(
            CASE 
                WHEN day_name = 'Jueves' 
                THEN total_deliveries 
                ELSE 0 
            END
        ) AS jueves,
        SUM(
            CASE 
                WHEN day_name = 'Viernes' 
                THEN total_deliveries 
                ELSE 0 
            END
        ) AS viernes,
        SUM(
            CASE 
                WHEN day_name = 'Sábado' 
                THEN total_deliveries 
                ELSE 0 
            END
        ) AS sabado,
        SUM(total_deliveries) AS total_por_hora
    FROM day_names
    GROUP BY hour_of_day
)
SELECT
    hour_of_day,
    domingo,
    lunes,
    martes,
    miercoles,
    jueves,
    viernes,
    sabado,
    total_por_hora,
    ROUND(
        total_por_hora::numeric /
        7,
        2
    ) AS avg_deliveries,
    RANK() OVER(
        ORDER BY total_por_hora DESC
    ) AS demand_rank
FROM hour_summary
ORDER BY hour_of_day;