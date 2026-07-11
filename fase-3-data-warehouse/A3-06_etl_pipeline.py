"""
FleetLogix - Pipeline ETL Incremental Diario
=============================================
Extrae las entregas del día anterior de PostgreSQL, las transforma
y las carga en el Data Warehouse de Snowflake.

Se ejecuta diariamente a las 02:00 UTC de forma automatizada.
PREREQUISITO: A3-05_historical_load.py debe haberse ejecutado al menos
una vez antes de iniciar este pipeline, para que las dimensiones y el
histórico de hechos ya existan en Snowflake.

Responsabilidades de este script vs A3-05_historical_load.py
─────────────────────────────────────────────────────────────
┌─────────────────────────┬──────────────────────────┬─────────────────────┐
│ Dimensión               │ historical_load (A3-05)  │ etl_pipeline (A3-06)│
├─────────────────────────┼──────────────────────────┼─────────────────────┤
│ dim_date                │ Carga inicial completa   │ Extiende si hay     │
│                         │                          │ fechas nuevas       │
│ dim_time                │ Carga inicial (estática) │ No toca             │
│ dim_vehicle             │ Snapshot inicial SCD2    │ SCD2: detecta y     │
│                         │                          │ aplica cambios      │
│ dim_driver              │ Snapshot inicial SCD2    │ SCD2 + recalcula    │
│                         │                          │ performance_category│
│ dim_route               │ Carga inicial (estática) │ No toca             │
│ dim_customer            │ Carga inicial completa   │ MERGE nuevos +      │
│                         │                          │ actualiza contadores│
│ fact_deliveries         │ Full load paginado       │ Incremental diario  │
│ daily_totals            │ No crea                  │ INSERT por batch    │
└─────────────────────────┴──────────────────────────┴─────────────────────┘

Convenciones compartidas con A3-05_historical_load.py
──────────────────────────────────────────────────────
- Mismas variables de entorno (DB_CONFIG / SNOWFLAKE_CONFIG).
- Mismas fórmulas de transformación (_transform_data).
- Mismo lookup de surrogate keys (_get_dimension_key_maps).
- Misma lógica SCD Type 2 para dim_vehicle y dim_driver.
- Mismo criterio de performance_category (update_driver_performance_category).
"""

import json
import logging
import os
import schedule
import time
from datetime import datetime, timedelta
from typing import Dict

import pandas as pd
import psycopg2
import snowflake.connector
from dotenv import load_dotenv

load_dotenv()

# ──────────────────────────────────────────────────────────────
# Logging
# ──────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('etl_pipeline.log'),
        logging.StreamHandler()
    ]
)

# ──────────────────────────────────────────────────────────────
# Configuración desde variables de entorno
# (misma convención que A3-05_historical_load.py y A1-01)
# ──────────────────────────────────────────────────────────────
DB_CONFIG = {
    'host':     os.getenv('DB_HOST'),
    'database': os.getenv('DB_NAME'),
    'user':     os.getenv('DB_USER'),
    'password': os.getenv('DB_PASSWORD'),
    'port':     int(os.getenv('DB_PORT', 5432))
}

SNOWFLAKE_CONFIG = {
    'user':      os.getenv('SF_USER'),
    'password':  os.getenv('SF_PASSWORD'),
    'account':   os.getenv('SF_ACCOUNT'),
    'warehouse': os.getenv('SF_WAREHOUSE'),
    'database':  os.getenv('SF_DATABASE'),
    'schema':    os.getenv('SF_SCHEMA')
}


class FleetLogixETL:

    def __init__(self):
        self.pg_conn   = None
        self.sf_conn   = None
        self.batch_id  = int(datetime.now().timestamp())
        self.metrics   = {
            'records_extracted':    0,
            'records_transformed':  0,
            'records_loaded':       0,
            'records_skipped':      0,
            'dim_vehicle_inserted': 0,   # vehículos nuevos en la dimensión
            'dim_vehicle_updated':  0,   # versiones SCD2 cerradas/abiertas
            'dim_driver_inserted':  0,   # conductores nuevos en la dimensión
            'dim_driver_updated':   0,   # versiones SCD2 cerradas/abiertas
            'dim_route_inserted':   0,   # rutas nuevas en la dimensión
            'dim_customer_upserted':0,
            'dim_date_extended':    0,
            'errors':               0
        }

    # ──────────────────────────────────────────────────────────
    # Conexiones
    # ──────────────────────────────────────────────────────────
    def connect_databases(self) -> bool:
        try:
            self.pg_conn = psycopg2.connect(**DB_CONFIG)
            logging.info(" Conectado a PostgreSQL")
            self.sf_conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
            logging.info(" Conectado a Snowflake")
            return True
        except Exception as e:
            logging.error(f" Error en conexión: {e}")
            return False

    def close_connections(self):
        if self.pg_conn:
            self.pg_conn.close()
        if self.sf_conn:
            self.sf_conn.close()
        logging.info(" Conexiones cerradas")

    # ──────────────────────────────────────────────────────────
    # EXTRACCIÓN
    # ──────────────────────────────────────────────────────────
    def extract_daily_data(self) -> pd.DataFrame:
        """
        Extrae las entregas completadas el día anterior junto con
        todos los campos de trips y routes que necesita la transformación.
        Misma query que usa A3-05_historical_load.py en load_facts_full(),
        pero con filtro de fecha en lugar de LIMIT/OFFSET.
        """
        logging.info(" Iniciando extracción de datos...")
        query = """
            SELECT
                d.delivery_id,
                d.trip_id,
                d.tracking_number,
                d.customer_name,
                d.delivery_address,
                d.package_weight_kg,
                d.scheduled_datetime,
                d.delivered_datetime,
                d.delivery_status,
                d.recipient_signature,
                t.vehicle_id,
                t.driver_id,
                t.route_id,
                t.departure_datetime,
                t.arrival_datetime,
                t.fuel_consumed_liters,
                t.total_weight_kg,
                r.route_code,
                r.origin_city,
                r.destination_city,
                r.distance_km,
                r.toll_cost
            FROM deliveries d
            JOIN trips      t ON d.trip_id  = t.trip_id
            JOIN routes     r ON t.route_id = r.route_id
            WHERE d.delivery_status   = 'delivered'
              AND d.delivered_datetime >= CURRENT_DATE - INTERVAL '1 day'
              AND d.delivered_datetime <  CURRENT_DATE
        """
        try:
            df = pd.read_sql(query, self.pg_conn)
            self.metrics['records_extracted'] = len(df)
            logging.info(f" Extraídos {len(df)} registros")
            return df
        except Exception as e:
            logging.error(f" Error en extracción: {e}")
            self.metrics['errors'] += 1
            return pd.DataFrame()

    # ──────────────────────────────────────────────────────────
    # TRANSFORMACIÓN
    # Fórmulas idénticas a _transform_batch() en A3-05_historical_load.py
    # para garantizar que la carga histórica y la incremental sean
    # matemáticamente consistentes.
    # ──────────────────────────────────────────────────────────
    def _transform_data(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Calcula todas las métricas derivadas sobre el DataFrame del día.
        Como el ETL diario trabaja con un volumen pequeño (un solo día),
        deliveries_in_trip se puede calcular directamente con groupby
        sin el pre-cálculo global que requiere la carga histórica paginada.
        """
        logging.info(" Transformando datos...")
        try:
            df['delivery_time_minutes'] = (
                (pd.to_datetime(df['delivered_datetime']) -
                 pd.to_datetime(df['scheduled_datetime'])).dt.total_seconds() / 60
            ).round(2)

            df['delay_minutes'] = df['delivery_time_minutes'].apply(
                lambda x: max(0, x) if x > 0 else 0
            )
            df['is_on_time'] = df['delay_minutes'] <= 30

            df['trip_duration_hours'] = (
                (pd.to_datetime(df['arrival_datetime']) -
                 pd.to_datetime(df['departure_datetime'])).dt.total_seconds() / 3600
            ).round(2)

            # Con un solo día en memoria, el groupby es seguro y exacto
            deliveries_per_trip = df.groupby('trip_id').size()
            df['deliveries_in_trip']  = df['trip_id'].map(deliveries_per_trip)
            df['deliveries_per_hour'] = (
                df['deliveries_in_trip'] / df['trip_duration_hours']
            ).round(2)

            df['fuel_efficiency_km_per_liter'] = (
                df['distance_km'] / df['fuel_consumed_liters']
            ).round(2)

            df['cost_per_delivery'] = (
                (df['fuel_consumed_liters'] * 5000 + df['toll_cost']) /
                df['deliveries_in_trip']
            ).round(2)

            # Revenue: $20.000 base + $500 por kg (mismo criterio que historical_load)
            df['revenue_per_delivery'] = (20000 + df['package_weight_kg'] * 500).round(2)

            # Validaciones de calidad
            df = df[df['delivery_time_minutes'] >= 0]
            df = df[(df['package_weight_kg'] > 0) & (df['package_weight_kg'] < 10000)]

            self.metrics['records_transformed'] = len(df)
            logging.info(f" Transformados {len(df)} registros")
            return df

        except Exception as e:
            logging.error(f" Error en transformación: {e}")
            self.metrics['errors'] += 1
            return pd.DataFrame()

    # ──────────────────────────────────────────────────────────
    # LOOKUP DE SURROGATE KEYS
    # Idéntico al de A3-05_historical_load.py. Se carga una sola
    # vez antes de iterar sobre las filas de hechos.
    # ──────────────────────────────────────────────────────────
    def _get_dimension_key_maps(self) -> Dict[str, Dict]:
        """
        Construye el mapping clave_natural → surrogate_key vigente
        de cada dimensión con una sola consulta por dimensión.

        - dim_vehicle y dim_driver: solo versión vigente (is_current = TRUE)
          porque son SCD Type 2 y pueden tener varias versiones históricas.
        - dim_route y dim_customer: sin historial, mapeado directo.
        """
        cur = self.sf_conn.cursor()
        key_maps = {}

        cur.execute("SELECT vehicle_id, vehicle_key FROM dim_vehicle WHERE is_current = TRUE")
        key_maps['vehicle'] = {r[0]: r[1] for r in cur.fetchall()}

        cur.execute("SELECT driver_id, driver_key FROM dim_driver WHERE is_current = TRUE")
        key_maps['driver'] = {r[0]: r[1] for r in cur.fetchall()}

        cur.execute("SELECT route_id, route_key FROM dim_route")
        key_maps['route'] = {r[0]: r[1] for r in cur.fetchall()}

        cur.execute("SELECT customer_name, customer_key FROM dim_customer")
        key_maps['customer'] = {r[0]: r[1] for r in cur.fetchall()}

        return key_maps

    # ──────────────────────────────────────────────────────────
    # MANTENIMIENTO DE DIMENSIONES
    # ──────────────────────────────────────────────────────────

    def _extend_dim_date(self, df: pd.DataFrame):
        """
        Extiende dim_date con cualquier fecha del batch que aún no exista.
        El historical_load carga hasta +1 año futuro, así que normalmente
        esta función no encontrará nada que insertar. Actúa como red de
        seguridad para fechas excepcionales (datos con fecha futura, etc.).
        """
        cur_sf = self.sf_conn.cursor()
        cur_sf.execute("SELECT date_key FROM dim_date")
        existing_keys = {r[0] for r in cur_sf.fetchall()}

        new_dates = set()
        for col in ['scheduled_datetime', 'delivered_datetime']:
            for dt in pd.to_datetime(df[col]).dt.date.unique():
                dk = int(dt.strftime('%Y%m%d'))
                if dk not in existing_keys:
                    new_dates.add(dt)

        if not new_dates:
            return

        rows = []
        for d in sorted(new_dates):
            d = pd.Timestamp(d)
            quarter = (d.month - 1) // 3 + 1
            rows.append((
                int(d.strftime('%Y%m%d')), d.date(), d.isoweekday(), d.day_name(),
                d.day, d.dayofyear, d.isocalendar()[1], d.month, d.month_name(),
                quarter, d.year, d.isoweekday() in (6, 7), False, None,
                quarter, d.year
            ))

        cur_sf.executemany("""
            INSERT INTO dim_date (
                date_key, full_date, day_of_week, day_name, day_of_month,
                day_of_year, week_of_year, month_num, month_name, quarter,
                year, is_weekend, is_holiday, holiday_name, fiscal_quarter, fiscal_year
            ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, rows)
        self.sf_conn.commit()
        self.metrics['dim_date_extended'] = len(rows)
        logging.info(f" dim_date: {len(rows)} fechas nuevas añadidas")

    def _sync_dim_vehicle(self, df: pd.DataFrame):
        """
        SCD Type 2 para dim_vehicle.

        Detecta vehículos del batch cuyo status o tipo haya cambiado en
        PostgreSQL respecto a la versión vigente en Snowflake. Si hay cambio:
          1. Cierra la versión actual (valid_to = ayer, is_current = FALSE).
          2. Inserta la nueva versión con vehicle_key = MAX(vehicle_key) + 1.

        Los campos monitoreados son status y vehicle_type porque son los
        que más frecuentemente cambian en la operación (un vehículo puede
        pasar de 'active' a 'maintenance' o cambiar de categoría).
        """
        vehicle_ids = df['vehicle_id'].unique().tolist()
        if not vehicle_ids:
            return

        # Estado actual en PostgreSQL
        placeholders = ','.join(['%s'] * len(vehicle_ids))
        cur_pg = self.pg_conn.cursor()
        cur_pg.execute(f"""
            SELECT v.vehicle_id, v.license_plate, v.vehicle_type, v.capacity_kg,
                   v.fuel_type, v.acquisition_date, v.status,
                   m.last_maintenance_date
            FROM vehicles v
            LEFT JOIN (
                SELECT vehicle_id, MAX(maintenance_date) AS last_maintenance_date
                FROM maintenance GROUP BY vehicle_id
            ) m ON v.vehicle_id = m.vehicle_id
            WHERE v.vehicle_id IN ({placeholders})
        """, vehicle_ids)
        pg_vehicles = {r[0]: r for r in cur_pg.fetchall()}

        # Estado vigente en Snowflake
        cur_sf = self.sf_conn.cursor()
        cur_sf.execute(f"""
            SELECT vehicle_id, vehicle_key, vehicle_type, status
            FROM dim_vehicle
            WHERE is_current = TRUE AND vehicle_id IN ({placeholders})
        """, vehicle_ids)
        sf_vehicles = {r[0]: r for r in cur_sf.fetchall()}

        today = datetime.now().date()
        yesterday = today - timedelta(days=1)
        updated = 0

        for vid, pg_row in pg_vehicles.items():
            sf_row = sf_vehicles.get(vid)
            if not sf_row:
                continue  # Vehículo nuevo: lo crearía una carga histórica futura

            sf_vehicle_key, sf_type, sf_status = sf_row[1], sf_row[2], sf_row[3]
            pg_type, pg_status = pg_row[2], pg_row[6]

            if pg_type == sf_type and pg_status == sf_status:
                continue  # Sin cambios

            # Cerrar versión anterior
            cur_sf.execute("""
                UPDATE dim_vehicle
                SET valid_to = %s, is_current = FALSE
                WHERE vehicle_key = %s
            """, (yesterday, sf_vehicle_key))

            # Calcular nueva vehicle_key
            cur_sf.execute("SELECT MAX(vehicle_key) FROM dim_vehicle")
            max_key = cur_sf.fetchone()[0] or 0
            new_key = max_key + 1

            acquisition_date = pg_row[5]
            age_months = (today.year - acquisition_date.year) * 12 + (today.month - acquisition_date.month)

            # Insertar nueva versión
            cur_sf.execute("""
                INSERT INTO dim_vehicle (
                    vehicle_key, vehicle_id, license_plate, vehicle_type, capacity_kg,
                    fuel_type, acquisition_date, age_months, status, last_maintenance_date,
                    valid_from, valid_to, is_current
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """, (new_key, vid, pg_row[1], pg_type, pg_row[3],
                  pg_row[4], acquisition_date, age_months, pg_status,
                  pg_row[7], today, datetime(9999, 12, 31).date(), True))
            updated += 1

        # ── Insertar vehículos que no existen en absoluto en dim_vehicle ──
        new_vehicle_ids = [vid for vid in pg_vehicles if vid not in sf_vehicles]
        inserted = 0

        if new_vehicle_ids:
            cur_sf.execute("SELECT MAX(vehicle_key) FROM dim_vehicle")
            max_key = cur_sf.fetchone()[0] or 0

            for vid in new_vehicle_ids:
                pg_row = pg_vehicles[vid]
                max_key += 1
                acquisition_date = pg_row[5]
                age_months = (
                    (today.year  - acquisition_date.year)  * 12 +
                    (today.month - acquisition_date.month)
                )
                cur_sf.execute("""
                    INSERT INTO dim_vehicle (
                        vehicle_key, vehicle_id, license_plate, vehicle_type, capacity_kg,
                        fuel_type, acquisition_date, age_months, status, last_maintenance_date,
                        valid_from, valid_to, is_current
                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                """, (max_key, vid, pg_row[1], pg_row[2], pg_row[3],
                      pg_row[4], acquisition_date, age_months, pg_row[6],
                      pg_row[7], today, datetime(9999, 12, 31).date(), True))
                inserted += 1

        self.sf_conn.commit()
        self.metrics['dim_vehicle_updated']  = updated
        self.metrics['dim_vehicle_inserted'] = inserted
        if updated:
            logging.info(f" dim_vehicle: {updated} vehículos actualizados (SCD2)")
        if inserted:
            logging.info(f" dim_vehicle: {inserted} vehículos nuevos insertados")

    def _sync_dim_driver(self, df: pd.DataFrame):
        """
        SCD Type 2 para dim_driver.

        Detecta conductores del batch cuyo status o fecha de vencimiento
        de licencia haya cambiado. Aplica el mismo patrón que _sync_dim_vehicle:
        cierra la versión anterior e inserta una nueva.

        performance_category NO se actualiza aquí sino en
        update_driver_performance_category(), que se ejecuta al final
        del ETL una vez que los nuevos hechos ya están en Snowflake.
        """
        driver_ids = df['driver_id'].unique().tolist()
        if not driver_ids:
            return

        placeholders = ','.join(['%s'] * len(driver_ids))
        cur_pg = self.pg_conn.cursor()
        cur_pg.execute(f"""
            SELECT driver_id, employee_code, first_name, last_name,
                   license_number, license_expiry, phone, hire_date, status
            FROM drivers
            WHERE driver_id IN ({placeholders})
        """, driver_ids)
        pg_drivers = {r[0]: r for r in cur_pg.fetchall()}

        cur_sf = self.sf_conn.cursor()
        cur_sf.execute(f"""
            SELECT driver_id, driver_key, status, license_expiry, performance_category
            FROM dim_driver
            WHERE is_current = TRUE AND driver_id IN ({placeholders})
        """, driver_ids)
        sf_drivers = {r[0]: r for r in cur_sf.fetchall()}

        today = datetime.now().date()
        yesterday = today - timedelta(days=1)
        updated = 0

        for did, pg_row in pg_drivers.items():
            sf_row = sf_drivers.get(did)
            if not sf_row:
                continue

            sf_driver_key  = sf_row[1]
            sf_status      = sf_row[2]
            sf_lic_expiry  = sf_row[3]
            sf_perf_cat    = sf_row[4]
            pg_status      = pg_row[8]
            pg_lic_expiry  = pg_row[5]

            if pg_status == sf_status and pg_lic_expiry == sf_lic_expiry:
                continue

            # Cerrar versión anterior
            cur_sf.execute("""
                UPDATE dim_driver
                SET valid_to = %s, is_current = FALSE
                WHERE driver_key = %s
            """, (yesterday, sf_driver_key))

            cur_sf.execute("SELECT MAX(driver_key) FROM dim_driver")
            new_key = (cur_sf.fetchone()[0] or 0) + 1

            hire_date = pg_row[7]
            experience_months = (today.year - hire_date.year) * 12 + (today.month - hire_date.month)

            cur_sf.execute("""
                INSERT INTO dim_driver (
                    driver_key, driver_id, employee_code, full_name, license_number,
                    license_expiry, phone, hire_date, experience_months, status,
                    performance_category, valid_from, valid_to, is_current
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """, (new_key, did, pg_row[1], f"{pg_row[2]} {pg_row[3]}",
                  pg_row[4], pg_lic_expiry, pg_row[6], hire_date,
                  experience_months, pg_status,
                  sf_perf_cat,   # mantener la categoría hasta el recálculo final
                  today, datetime(9999, 12, 31).date(), True))
            updated += 1

        # ── Insertar conductores que no existen en absoluto en dim_driver ──
        new_driver_ids = [did for did in pg_drivers if did not in sf_drivers]
        inserted = 0

        if new_driver_ids:
            cur_sf.execute("SELECT MAX(driver_key) FROM dim_driver")
            max_key = cur_sf.fetchone()[0] or 0

            for did in new_driver_ids:
                pg_row = pg_drivers[did]
                max_key += 1
                hire_date = pg_row[7]
                experience_months = (
                    (today.year  - hire_date.year)  * 12 +
                    (today.month - hire_date.month)
                )
                cur_sf.execute("""
                    INSERT INTO dim_driver (
                        driver_key, driver_id, employee_code, full_name, license_number,
                        license_expiry, phone, hire_date, experience_months, status,
                        performance_category, valid_from, valid_to, is_current
                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                """, (max_key, did, pg_row[1], f"{pg_row[2]} {pg_row[3]}",
                      pg_row[4], pg_row[5], pg_row[6], hire_date,
                      experience_months, pg_row[8],
                      'Medio',   # se recalculará en update_driver_performance_category()
                      today, datetime(9999, 12, 31).date(), True))
                inserted += 1

        self.sf_conn.commit()
        self.metrics['dim_driver_updated']  = updated
        self.metrics['dim_driver_inserted'] = inserted
        if updated:
            logging.info(f" dim_driver: {updated} conductores actualizados (SCD2)")
        if inserted:
            logging.info(f" dim_driver: {inserted} conductores nuevos insertados")

    def _sync_dim_route(self, df: pd.DataFrame):
        """
        Inserta rutas nuevas en dim_route.

        dim_route no usa SCD Type 2 porque las rutas son entidades
        geográficas estables (origin_city, destination_city, distance_km
        no cambian). Si FleetLogix añade una ruta nueva en PostgreSQL y
        esa ruta aparece por primera vez en un batch diario, este método
        la inserta en la dimensión antes de que load_facts() resuelva
        las surrogate keys, evitando que se descarten hechos por falta
        de route_key.

        difficulty_level y route_type se derivan de distance_km con el
        mismo criterio que A3-05_historical_load.py:
          < 150 km  → Fácil  / Urbana
          < 500 km  → Medio  / Interurbana
          >= 500 km → Difícil / Rural
        """
        route_ids = df['route_id'].unique().tolist()
        if not route_ids:
            return

        # Rutas ya presentes en Snowflake
        cur_sf = self.sf_conn.cursor()
        placeholders = ','.join(['%s'] * len(route_ids))
        cur_sf.execute(
            f"SELECT route_id FROM dim_route WHERE route_id IN ({placeholders})",
            route_ids
        )
        existing_route_ids = {r[0] for r in cur_sf.fetchall()}
        new_route_ids = [rid for rid in route_ids if rid not in existing_route_ids]

        if not new_route_ids:
            return

        # Obtener datos de PostgreSQL para las rutas nuevas
        cur_pg = self.pg_conn.cursor()
        placeholders_pg = ','.join(['%s'] * len(new_route_ids))
        cur_pg.execute(f"""
            SELECT route_id, route_code, origin_city, destination_city,
                   distance_km, estimated_duration_hours, toll_cost
            FROM routes
            WHERE route_id IN ({placeholders_pg})
        """, new_route_ids)
        new_routes = cur_pg.fetchall()

        cur_sf.execute("SELECT MAX(route_key) FROM dim_route")
        max_key = cur_sf.fetchone()[0] or 0

        def classify(distance_km):
            km = float(distance_km)
            if km < 150:
                return 'Fácil', 'Urbana'
            elif km < 500:
                return 'Medio', 'Interurbana'
            return 'Difícil', 'Rural'

        inserted = 0
        for row in new_routes:
            max_key += 1
            difficulty, route_type = classify(row[4])
            cur_sf.execute("""
                INSERT INTO dim_route (
                    route_key, route_id, route_code, origin_city, destination_city,
                    distance_km, estimated_duration_hours, toll_cost,
                    difficulty_level, route_type
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """, (max_key, row[0], row[1], row[2], row[3],
                  row[4], row[5], row[6], difficulty, route_type))
            inserted += 1

        self.sf_conn.commit()
        self.metrics['dim_route_inserted'] = inserted
        logging.info(f" dim_route: {inserted} rutas nuevas insertadas")

    def _sync_dim_customer(self, df: pd.DataFrame):
        """
        Mantenimiento de dim_customer:
        - Inserta clientes nuevos (MERGE / INSERT IF NOT EXISTS).
        - Actualiza total_deliveries y customer_category para los existentes
          sumando las entregas del batch actual.

        dim_customer no usa SCD2 porque el nombre del cliente es su
        identificador de negocio y no debería cambiar. Si cambia, se
        trataría como un cliente nuevo.
        """
        cur_sf = self.sf_conn.cursor()

        # Resumen del batch por cliente
        customer_summary = (
            df.groupby('customer_name')
            .agg(
                entregas_hoy=('delivery_id', 'count'),
                city=('destination_city', 'first')
            )
            .reset_index()
        )

        # Estado actual en Snowflake
        cur_sf.execute("SELECT customer_name, customer_key, total_deliveries FROM dim_customer")
        existing = {r[0]: (r[1], r[2]) for r in cur_sf.fetchall()}

        cur_sf.execute("SELECT MAX(customer_key) FROM dim_customer")
        max_key = cur_sf.fetchone()[0] or 0

        upserted = 0
        for row in customer_summary.itertuples():
            if row.customer_name in existing:
                # Actualizar contadores del cliente existente
                customer_key, prev_total = existing[row.customer_name]
                new_total = prev_total + row.entregas_hoy

                def categorize(n):
                    return 'Premium' if n >= 5 else ('Regular' if n >= 2 else 'Ocasional')

                cur_sf.execute("""
                    UPDATE dim_customer
                    SET total_deliveries   = %s,
                        customer_category  = %s
                    WHERE customer_key = %s
                """, (new_total, categorize(new_total), customer_key))
            else:
                # Insertar nuevo cliente
                max_key += 1
                cur_sf.execute("""
                    INSERT INTO dim_customer (
                        customer_key, customer_name, customer_type, city,
                        first_delivery_date, total_deliveries, customer_category
                    ) VALUES (%s,%s,%s,%s,%s,%s,%s)
                """, (max_key, row.customer_name, 'Individual', row.city,
                      datetime.now().date(), row.entregas_hoy,
                      'Ocasional'))
            upserted += 1

        self.sf_conn.commit()
        self.metrics['dim_customer_upserted'] = upserted
        logging.info(f" dim_customer: {upserted} clientes actualizados o insertados")

    # ──────────────────────────────────────────────────────────
    # CARGA DE HECHOS
    # ──────────────────────────────────────────────────────────
    def load_facts(self, df: pd.DataFrame):
        """
        Carga las entregas del día en fact_deliveries usando surrogate keys
        obtenidas de _get_dimension_key_maps(). Si no se encuentra la clave
        de alguna dimensión, la entrega se omite y se registra en las métricas.
        """
        logging.info(" Cargando fact_deliveries...")
        key_maps = self._get_dimension_key_maps()
        cursor   = self.sf_conn.cursor()

        fact_data    = []
        skipped_ids  = []

        for row in df.itertuples():
            vehicle_key  = key_maps['vehicle'].get(row.vehicle_id)
            driver_key   = key_maps['driver'].get(row.driver_id)
            route_key    = key_maps['route'].get(row.route_id)
            customer_key = key_maps['customer'].get(row.customer_name)

            if None in (vehicle_key, driver_key, route_key, customer_key):
                skipped_ids.append(row.delivery_id)
                continue

            date_key            = int(pd.to_datetime(row.scheduled_datetime).strftime('%Y%m%d'))
            scheduled_time_key  = pd.to_datetime(row.scheduled_datetime).hour * 100
            delivered_time_key  = pd.to_datetime(row.delivered_datetime).hour * 100

            fact_data.append((
                date_key, scheduled_time_key, delivered_time_key,
                vehicle_key, driver_key, route_key, customer_key,
                row.delivery_id, row.trip_id, row.tracking_number,
                row.package_weight_kg, row.distance_km, row.fuel_consumed_liters,
                row.delivery_time_minutes, row.delay_minutes, row.deliveries_per_hour,
                row.fuel_efficiency_km_per_liter, row.cost_per_delivery,
                row.revenue_per_delivery,
                row.is_on_time, False, row.recipient_signature,
                row.delivery_status, self.batch_id
            ))

        if skipped_ids:
            logging.warning(
                f" {len(skipped_ids)} entregas omitidas por dimensión faltante: "
                f"{skipped_ids[:10]}{'...' if len(skipped_ids) > 10 else ''}"
            )
            self.metrics['records_skipped'] = len(skipped_ids)

        if fact_data:
            try:
                cursor.executemany("""
                    INSERT INTO fact_deliveries (
                        date_key, scheduled_time_key, delivered_time_key,
                        vehicle_key, driver_key, route_key, customer_key,
                        delivery_id, trip_id, tracking_number,
                        package_weight_kg, distance_km, fuel_consumed_liters,
                        delivery_time_minutes, delay_minutes, deliveries_per_hour,
                        fuel_efficiency_km_per_liter, cost_per_delivery, revenue_per_delivery,
                        is_on_time, is_damaged, has_signature, delivery_status,
                        etl_batch_id
                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                """, fact_data)
                self.sf_conn.commit()
                self.metrics['records_loaded'] = len(fact_data)
                logging.info(f" fact_deliveries: {len(fact_data)} registros cargados")
            except Exception as e:
                logging.error(f" Error cargando hechos: {e}")
                self.sf_conn.rollback()
                self.metrics['errors'] += 1

    # ──────────────────────────────────────────────────────────
    # POST-CARGA
    # ──────────────────────────────────────────────────────────
    def update_driver_performance_category(self):
        """
        Recalcula performance_category de todos los conductores con datos
        de fact_deliveries acumulados hasta hoy.
        Mismo criterio que A3-05_historical_load.py:
          >= 90% on-time → 'Alto'
          >= 70%         → 'Medio'
          < 70%          → 'Bajo'
        Se ejecuta DESPUÉS de cargar los hechos del día para reflejar
        el rendimiento real actualizado.
        """
        logging.info(" Recalculando performance_category de conductores...")
        cur = self.sf_conn.cursor()
        cur.execute("""
            UPDATE dim_driver dr
            SET performance_category = stats.category
            FROM (
                SELECT
                    driver_key,
                    CASE
                        WHEN SUM(CASE WHEN is_on_time THEN 1 ELSE 0 END) * 100.0
                             / NULLIF(COUNT(*), 0) >= 90 THEN 'Alto'
                        WHEN SUM(CASE WHEN is_on_time THEN 1 ELSE 0 END) * 100.0
                             / NULLIF(COUNT(*), 0) >= 70 THEN 'Medio'
                        ELSE 'Bajo'
                    END AS category
                FROM fact_deliveries
                GROUP BY driver_key
            ) stats
            WHERE dr.driver_key = stats.driver_key
              AND dr.is_current = TRUE
        """)
        self.sf_conn.commit()
        logging.info(" performance_category actualizado")

    def _calculate_daily_totals(self):
        """
        Crea la tabla daily_totals si no existe e inserta un resumen
        del batch recién cargado. Permite reportes rápidos sin re-agregar
        fact_deliveries completo.
        """
        cursor = self.sf_conn.cursor()
        try:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS daily_totals (
                    batch_id                  INT PRIMARY KEY,
                    total_date                DATE,
                    total_deliveries          INT,
                    total_revenue             DECIMAL(14,2),
                    total_fuel_liters         DECIMAL(12,2),
                    avg_delivery_time_minutes DECIMAL(10,2),
                    on_time_deliveries        INT,
                    on_time_pct               DECIMAL(5,2),
                    etl_timestamp             TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
                )
            """)

            cursor.execute("""
                INSERT INTO daily_totals (
                    batch_id, total_date, total_deliveries, total_revenue,
                    total_fuel_liters, avg_delivery_time_minutes,
                    on_time_deliveries, on_time_pct
                )
                SELECT
                    %s,
                    CURRENT_DATE() - 1,
                    COUNT(*),
                    SUM(revenue_per_delivery),
                    SUM(fuel_consumed_liters),
                    ROUND(AVG(delivery_time_minutes), 2),
                    SUM(CASE WHEN is_on_time THEN 1 ELSE 0 END),
                    ROUND(
                        SUM(CASE WHEN is_on_time THEN 1 ELSE 0 END) * 100.0
                        / NULLIF(COUNT(*), 0), 2
                    )
                FROM fact_deliveries
                WHERE etl_batch_id = %s
            """, (self.batch_id, self.batch_id))

            self.sf_conn.commit()
            logging.info(" Totales diarios calculados")
        except Exception as e:
            logging.error(f" Error calculando totales: {e}")

    # ──────────────────────────────────────────────────────────
    # ORQUESTADOR PRINCIPAL
    # ──────────────────────────────────────────────────────────
    def run_etl(self):
        """
        Ejecuta el pipeline ETL completo en el orden correcto:

        1. Extracción         — datos del día anterior de PostgreSQL
        2. Transformación     — métricas calculadas y validaciones de calidad
        3. dim_date           — extensión si hay fechas nuevas
        4. dim_vehicle        — inserta nuevos + SCD2 para cambios de estado/tipo
        5. dim_driver         — inserta nuevos + SCD2 para cambios de estado/licencia
        6. dim_route          — inserta rutas nuevas (sin historial)
        7. dim_customer       — MERGE nuevos clientes + actualizar contadores
        8. fact_deliveries    — carga con surrogate keys resueltas (sin omisiones
                                por dimensión faltante gracias a los pasos 4-7)
        9. performance_cat.   — recálculo con datos acumulados del día
        10. daily_totals      — resumen del batch para reportes rápidos
        """
        start_time = datetime.now()
        logging.info(f" Iniciando ETL - Batch ID: {self.batch_id}")

        try:
            if not self.connect_databases():
                return

            # 1. Extracción
            df = self.extract_daily_data()
            if df.empty:
                logging.info(" Sin datos para procesar hoy. ETL finalizado.")
                self.close_connections()
                return

            # 2. Transformación
            df = self._transform_data(df)
            if df.empty:
                logging.warning(" Ningún registro pasó las validaciones de calidad.")
                self.close_connections()
                return

            # 3-7. Mantenimiento de dimensiones
            # El orden importa: los hechos (paso 8) dependen de que todas
            # las dimensiones estén completas y actualizadas.
            self._extend_dim_date(df)
            self._sync_dim_vehicle(df)
            self._sync_dim_driver(df)
            self._sync_dim_route(df)
            self._sync_dim_customer(df)

            # 8. Hechos
            self.load_facts(df)

            # 9-10. Post-carga
            self.update_driver_performance_category()
            self._calculate_daily_totals()

            duration = (datetime.now() - start_time).total_seconds()
            logging.info(f" ETL completado en {duration:.2f} segundos")
            logging.info(f" Métricas: {json.dumps(self.metrics, indent=2)}")

        except Exception as e:
            logging.error(f" Error fatal en ETL: {e}")
            self.metrics['errors'] += 1
        finally:
            self.close_connections()


# ──────────────────────────────────────────────────────────────
# SCHEDULER
# ──────────────────────────────────────────────────────────────
def job():
    etl = FleetLogixETL()
    etl.run_etl()

def main():
    logging.info(" Pipeline ETL FleetLogix iniciado")
    schedule.every().day.at("02:00").do(job)
    logging.info(" ETL programado para las 02:00 UTC diariamente")
    logging.info(" Presiona Ctrl+C para detener")

    # Ejecución inmediata al arrancar (útil para pruebas)
    job()

    while True:
        schedule.run_pending()
        time.sleep(60)

if __name__ == "__main__":
    main()
