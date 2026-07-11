"""
FleetLogix - Carga histórica inicial (Full Load)
==================================================
Puebla por completo el Data Warehouse de Snowflake a partir de los ~2 años
de datos sintéticos que ya existen en PostgreSQL.

Se ejecuta UNA SOLA VEZ (o cada vez que se quiera reconstruir el DW desde
cero), ANTES de dejar correr el pipeline incremental diario definido en
A3-05_etl_pipeline.py, que solo procesa "lo de ayer" y asume que las
dimensiones y el histórico de hechos ya existen.

Orden de carga (respeta las FKs del modelo estrella de A3-04_dimensional_model.sql):
    1. dim_date     - calendario completo del rango histórico + 1 año futuro
    2. dim_time     - 24 franjas horarias (time_key = hora * 100, igual
                       convención que usa A3-05 al construir los hechos)
    3. dim_vehicle  - snapshot inicial de la flota (SCD2, is_current = TRUE)
    4. dim_driver   - snapshot inicial de conductores (SCD2, is_current = TRUE)
    5. dim_route    - rutas (no maneja historial)
    6. dim_customer - clientes derivados de las entregas entregadas
    7. fact_deliveries - todas las entregas 'delivered', cargadas en lotes
    8. Recalcular dim_driver.performance_category con datos reales de los hechos

NOTA sobre duplicación de código:
Las funciones de transformación y el lookup de claves surrogate replican
la lógica de A3-05_etl_pipeline.py. No se importan directamente porque el
nombre del archivo (con guion) no es un módulo Python válido para "import".
Si más adelante se quiere evitar la duplicación, lo correcto es mover
transform_data() y _get_dimension_key_maps() a un módulo común
(p. ej. etl_common.py) e importarlo desde ambos scripts.
"""

import argparse
import os
from datetime import datetime, timedelta

import pandas as pd
import psycopg2
import snowflake.connector
from dotenv import load_dotenv
import logging

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('historical_load.log'),
        logging.StreamHandler()
    ]
)

DB_CONFIG = {
    'host': os.getenv('DB_HOST'),
    'database': os.getenv('DB_NAME'),
    'user': os.getenv('DB_USER'),
    'password': os.getenv('DB_PASSWORD'),
    'port': int(os.getenv('DB_PORT'))
}

SNOWFLAKE_CONFIG = {
    'user': os.getenv('SF_USER'),
    'password': os.getenv('SF_PASSWORD'),
    'account': os.getenv('SF_ACCOUNT'),
    'warehouse': os.getenv('SF_WAREHOUSE'),
    'database': os.getenv('SF_DATABASE'),
    'schema': os.getenv('SF_SCHEMA')
}

FACT_BATCH_SIZE = 10000  # filas por lote al extraer/cargar fact_deliveries


class FleetLogixHistoricalLoad:

    def __init__(self):
        self.pg_conn = None
        self.sf_conn = None
        self.batch_id = int(datetime.now().timestamp())
        self.metrics = {
            'dim_date': 0, 'dim_time': 0, 'dim_vehicle': 0, 'dim_driver': 0,
            'dim_route': 0, 'dim_customer': 0, 'facts_loaded': 0,
            'facts_skipped': 0, 'errors': 0
        }

    # ------------------------------------------------------------------ #
    # Conexión
    # ------------------------------------------------------------------ #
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

    # ------------------------------------------------------------------ #
    # 1. dim_date
    # ------------------------------------------------------------------ #
    def load_dim_date(self):
        logging.info(" Generando dim_date...")
        cur_pg = self.pg_conn.cursor()
        cur_pg.execute("SELECT MIN(departure_datetime)::date, MAX(arrival_datetime)::date FROM trips")
        start_date, end_date = cur_pg.fetchone()
        end_date = end_date + timedelta(days=365)  # margen hacia el futuro

        rows = []
        for d in pd.date_range(start_date, end_date, freq='D'):
            quarter = (d.month - 1) // 3 + 1
            rows.append((
                int(d.strftime('%Y%m%d')), d.date(), d.isoweekday(), d.day_name(),
                d.day, d.dayofyear, d.isocalendar()[1], d.month, d.month_name(),
                quarter, d.year, d.isoweekday() in (6, 7), False, None,
                quarter, d.year
            ))

        cur_sf = self.sf_conn.cursor()
        cur_sf.executemany("""
            INSERT INTO dim_date (
                date_key, full_date, day_of_week, day_name, day_of_month,
                day_of_year, week_of_year, month_num, month_name, quarter,
                year, is_weekend, is_holiday, holiday_name, fiscal_quarter, fiscal_year
            ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, rows)
        self.sf_conn.commit()
        self.metrics['dim_date'] = len(rows)
        logging.info(f" dim_date: {len(rows)} días cargados ({start_date} a {end_date})")

    # ------------------------------------------------------------------ #
    # 2. dim_time - granularidad horaria, time_key = hora * 100, igual
    #    convención que usa load_facts() en A3-05 (hour * 100)
    # ------------------------------------------------------------------ #
    def load_dim_time(self):
        logging.info(" Generando dim_time...")
        rows = []
        for hour in range(24):
            if hour < 6:
                time_of_day, shift = 'Madrugada', 'Turno 3'
            elif hour < 12:
                time_of_day, shift = 'Mañana', 'Turno 1'
            elif hour < 18:
                time_of_day, shift = 'Tarde', 'Turno 1' if hour < 14 else 'Turno 2'
            else:
                time_of_day, shift = 'Noche', 'Turno 2' if hour < 22 else 'Turno 3'

            am_pm = 'AM' if hour < 12 else 'PM'
            hour_12_num = hour % 12 or 12
            rows.append((
                hour * 100, hour, 0, 0, time_of_day,
                f"{hour:02d}:00", f"{hour_12_num:02d}:00 {am_pm}", am_pm,
                8 <= hour <= 18, shift
            ))

        cur_sf = self.sf_conn.cursor()
        cur_sf.executemany("""
            INSERT INTO dim_time (
                time_key, hour, minute, second, time_of_day,
                hour_24, hour_12, am_pm, is_business_hour, shift
            ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, rows)
        self.sf_conn.commit()
        self.metrics['dim_time'] = len(rows)
        logging.info(f" dim_time: {len(rows)} franjas horarias cargadas")

    # ------------------------------------------------------------------ #
    # 3. dim_vehicle - snapshot inicial, SCD2 con is_current = TRUE.
    #    vehicle_key = vehicle_id para esta primera versión (es la única
    #    versión que existe todavía). Si más adelante se insertan nuevas
    #    versiones SCD2 para un mismo vehicle_id, esa lógica deberá generar
    #    vehicle_key nuevos (p. ej. MAX(vehicle_key) + 1).
    # ------------------------------------------------------------------ #
    def load_dim_vehicle(self):
        logging.info(" Cargando dim_vehicle...")
        query = """
            SELECT v.vehicle_id, v.license_plate, v.vehicle_type, v.capacity_kg,
                   v.fuel_type, v.acquisition_date, v.status, m.last_maintenance_date
            FROM vehicles v
            LEFT JOIN (
                SELECT vehicle_id, MAX(maintenance_date) AS last_maintenance_date
                FROM maintenance
                GROUP BY vehicle_id
            ) m ON v.vehicle_id = m.vehicle_id
        """
        df = pd.read_sql(query, self.pg_conn)
        today = pd.Timestamp.now().date()

        rows = []
        for row in df.itertuples():
            age_months = (today.year - row.acquisition_date.year) * 12 + (today.month - row.acquisition_date.month)
            rows.append((
                int(row.vehicle_id), int(row.vehicle_id), row.license_plate, row.vehicle_type,
                row.capacity_kg, row.fuel_type, row.acquisition_date, int(age_months),
                row.status, row.last_maintenance_date,
                row.acquisition_date, datetime(9999, 12, 31).date(), True
            ))

        cur_sf = self.sf_conn.cursor()
        cur_sf.executemany("""
            INSERT INTO dim_vehicle (
                vehicle_key, vehicle_id, license_plate, vehicle_type, capacity_kg,
                fuel_type, acquisition_date, age_months, status, last_maintenance_date,
                valid_from, valid_to, is_current
            ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, rows)
        self.sf_conn.commit()
        self.metrics['dim_vehicle'] = len(rows)
        logging.info(f" dim_vehicle: {len(rows)} vehículos cargados")

    # ------------------------------------------------------------------ #
    # 4. dim_driver - snapshot inicial, SCD2 con is_current = TRUE.
    #    performance_category se deja en 'Medio' por defecto y se
    #    recalcula al final con datos reales (ver update_driver_performance_category).
    # ------------------------------------------------------------------ #
    def load_dim_driver(self):
        logging.info(" Cargando dim_driver...")
        query = """
            SELECT driver_id, employee_code, first_name, last_name,
                   license_number, license_expiry, phone, hire_date, status
            FROM drivers
        """
        df = pd.read_sql(query, self.pg_conn)
        today = pd.Timestamp.now().date()

        rows = []
        for row in df.itertuples():
            experience_months = (today.year - row.hire_date.year) * 12 + (today.month - row.hire_date.month)
            rows.append((
                int(row.driver_id), int(row.driver_id), row.employee_code,
                f"{row.first_name} {row.last_name}", row.license_number,
                row.license_expiry, row.phone, row.hire_date, int(experience_months),
                row.status, 'Medio',
                row.hire_date, datetime(9999, 12, 31).date(), True
            ))

        cur_sf = self.sf_conn.cursor()
        cur_sf.executemany("""
            INSERT INTO dim_driver (
                driver_key, driver_id, employee_code, full_name, license_number,
                license_expiry, phone, hire_date, experience_months, status,
                performance_category, valid_from, valid_to, is_current
            ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, rows)
        self.sf_conn.commit()
        self.metrics['dim_driver'] = len(rows)
        logging.info(f" dim_driver: {len(rows)} conductores cargados")

    # ------------------------------------------------------------------ #
    # 5. dim_route - no maneja historial, route_key = route_id.
    #    difficulty_level / route_type se derivan de distance_km (regla
    #    simple, ajustable según el negocio).
    # ------------------------------------------------------------------ #
    def load_dim_route(self):
        logging.info(" Cargando dim_route...")
        query = """
            SELECT route_id, route_code, origin_city, destination_city,
                   distance_km, estimated_duration_hours, toll_cost
            FROM routes
        """
        df = pd.read_sql(query, self.pg_conn)

        def classify(distance_km):
            distance_km = float(distance_km)
            if distance_km < 150:
                return 'Fácil', 'Urbana'
            elif distance_km < 500:
                return 'Medio', 'Interurbana'
            return 'Difícil', 'Rural'

        rows = []
        for row in df.itertuples():
            difficulty, route_type = classify(row.distance_km)
            rows.append((
                int(row.route_id), int(row.route_id), row.route_code,
                row.origin_city, row.destination_city, row.distance_km,
                row.estimated_duration_hours, row.toll_cost, difficulty, route_type
            ))

        cur_sf = self.sf_conn.cursor()
        cur_sf.executemany("""
            INSERT INTO dim_route (
                route_key, route_id, route_code, origin_city, destination_city,
                distance_km, estimated_duration_hours, toll_cost,
                difficulty_level, route_type
            ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, rows)
        self.sf_conn.commit()
        self.metrics['dim_route'] = len(rows)
        logging.info(f" dim_route: {len(rows)} rutas cargadas")

    # ------------------------------------------------------------------ #
    # 6. dim_customer - un cliente = un customer_name distinto entre las
    #    entregas entregadas. customer_key se asigna manualmente porque
    #    el DDL la declara INT PRIMARY KEY (no IDENTITY); customer_id sí
    #    es IDENTITY y se deja que Snowflake lo autogenere.
    # ------------------------------------------------------------------ #
    def load_dim_customer(self):
        logging.info(" Cargando dim_customer...")
        query = """
            SELECT
                d.customer_name,
                MAX(r.destination_city) AS city,
                MIN(d.scheduled_datetime)::date AS first_delivery_date,
                COUNT(*) AS total_deliveries
            FROM deliveries d
            JOIN trips t ON d.trip_id = t.trip_id
            JOIN routes r ON t.route_id = r.route_id
            WHERE d.delivery_status = 'delivered'
            GROUP BY d.customer_name
        """
        df = pd.read_sql(query, self.pg_conn)

        def categorize(total):
            if total >= 5:
                return 'Premium'
            elif total >= 2:
                return 'Regular'
            return 'Ocasional'

        rows = [
            (
                idx + 1, row.customer_name, 'Individual', row.city,
                row.first_delivery_date, int(row.total_deliveries),
                categorize(row.total_deliveries)
            )
            for idx, row in df.reset_index(drop=True).iterrows()
        ]

        cur_sf = self.sf_conn.cursor()
        cur_sf.executemany("""
            INSERT INTO dim_customer (
                customer_key, customer_name, customer_type, city,
                first_delivery_date, total_deliveries, customer_category
            ) VALUES (%s,%s,%s,%s,%s,%s,%s)
        """, rows)
        self.sf_conn.commit()
        self.metrics['dim_customer'] = len(rows)
        logging.info(f" dim_customer: {len(rows)} clientes cargados")

    # ------------------------------------------------------------------ #
    # Helpers compartidos con la lógica de fact_deliveries
    # ------------------------------------------------------------------ #
    def _get_deliveries_per_trip(self) -> dict:
        """Conteo de entregas por trip_id, calculado UNA VEZ sobre toda la
        tabla (no por lote). Es clave hacerlo así: si se calculara dentro
        de cada lote paginado, un viaje cuyas entregas queden repartidas
        entre dos lotes saldría con un conteo incompleto en cada uno, y
        deliveries_per_hour / cost_per_delivery quedarían mal calculados."""
        cur = self.pg_conn.cursor()
        cur.execute("""
            SELECT trip_id, COUNT(*)
            FROM deliveries
            WHERE delivery_status = 'delivered'
            GROUP BY trip_id
        """)
        return dict(cur.fetchall())

    def _get_dimension_key_maps(self) -> dict:
        """Misma lógica que _get_dimension_key_maps() en A3-05_etl_pipeline.py."""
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

    def _transform_batch(self, df: pd.DataFrame, deliveries_per_trip: dict) -> pd.DataFrame:
        """Mismas fórmulas que transform_data() en A3-05_etl_pipeline.py."""
        df['delivery_time_minutes'] = (
            (pd.to_datetime(df['delivered_datetime']) -
             pd.to_datetime(df['scheduled_datetime'])).dt.total_seconds() / 60
        ).round(2)
        df['delay_minutes'] = df['delivery_time_minutes'].apply(lambda x: max(0, x) if x > 0 else 0)
        df['is_on_time'] = df['delay_minutes'] <= 30

        df['trip_duration_hours'] = (
            (pd.to_datetime(df['arrival_datetime']) -
             pd.to_datetime(df['departure_datetime'])).dt.total_seconds() / 3600
        ).round(2)

        df['deliveries_in_trip'] = df['trip_id'].map(deliveries_per_trip)
        df['deliveries_per_hour'] = (df['deliveries_in_trip'] / df['trip_duration_hours']).round(2)

        df['fuel_efficiency_km_per_liter'] = (df['distance_km'] / df['fuel_consumed_liters']).round(2)
        df['cost_per_delivery'] = (
            (df['fuel_consumed_liters'] * 5000 + df['toll_cost']) / df['deliveries_in_trip']
        ).round(2)
        df['revenue_per_delivery'] = (20000 + df['package_weight_kg'] * 500).round(2)

        df = df[df['delivery_time_minutes'] >= 0]
        df = df[(df['package_weight_kg'] > 0) & (df['package_weight_kg'] < 10000)]
        return df

    # ------------------------------------------------------------------ #
    # 7. fact_deliveries - todo el histórico, paginado en lotes de
    #    FACT_BATCH_SIZE filas (misma query que extract_daily_data() de
    #    A3-05, sin el filtro de fecha y con LIMIT/OFFSET).
    # ------------------------------------------------------------------ #
    def load_facts_full(self):
        logging.info(" Cargando fact_deliveries en lotes...")
        deliveries_per_trip = self._get_deliveries_per_trip()
        key_maps = self._get_dimension_key_maps()

        base_query = """
            SELECT
                d.delivery_id, d.trip_id, d.tracking_number, d.customer_name,
                d.delivery_address, d.package_weight_kg, d.scheduled_datetime,
                d.delivered_datetime, d.delivery_status, d.recipient_signature,
                t.vehicle_id, t.driver_id, t.route_id, t.departure_datetime,
                t.arrival_datetime, t.fuel_consumed_liters, t.total_weight_kg,
                r.route_code, r.origin_city, r.destination_city, r.distance_km, r.toll_cost
            FROM deliveries d
            JOIN trips t ON d.trip_id = t.trip_id
            JOIN routes r ON t.route_id = r.route_id
            WHERE d.delivery_status = 'delivered'
            ORDER BY d.delivery_id
            LIMIT %s OFFSET %s
        """

        insert_sql = """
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
        """

        cur_sf = self.sf_conn.cursor()
        offset = 0
        total_loaded = 0
        total_skipped = 0

        while True:
            batch_df = pd.read_sql(base_query, self.pg_conn, params=(FACT_BATCH_SIZE, offset))
            if batch_df.empty:
                break

            batch_df = self._transform_batch(batch_df, deliveries_per_trip)

            fact_data = []
            for row in batch_df.itertuples():
                vehicle_key = key_maps['vehicle'].get(row.vehicle_id)
                driver_key = key_maps['driver'].get(row.driver_id)
                route_key = key_maps['route'].get(row.route_id)
                customer_key = key_maps['customer'].get(row.customer_name)

                if None in (vehicle_key, driver_key, route_key, customer_key):
                    total_skipped += 1
                    continue

                date_key = int(pd.to_datetime(row.scheduled_datetime).strftime('%Y%m%d'))
                scheduled_time_key = pd.to_datetime(row.scheduled_datetime).hour * 100
                delivered_time_key = pd.to_datetime(row.delivered_datetime).hour * 100

                fact_data.append((
                    date_key, scheduled_time_key, delivered_time_key,
                    vehicle_key, driver_key, route_key, customer_key,
                    row.delivery_id, row.trip_id, row.tracking_number,
                    row.package_weight_kg, row.distance_km, row.fuel_consumed_liters,
                    row.delivery_time_minutes, row.delay_minutes, row.deliveries_per_hour,
                    row.fuel_efficiency_km_per_liter, row.cost_per_delivery, row.revenue_per_delivery,
                    row.is_on_time, False, row.recipient_signature, row.delivery_status,
                    self.batch_id
                ))

            if fact_data:
                cur_sf.executemany(insert_sql, fact_data)
                self.sf_conn.commit()
                total_loaded += len(fact_data)

            logging.info(f" Lote offset={offset}: {len(fact_data)} hechos cargados "
                         f"(acumulado: {total_loaded})")
            offset += FACT_BATCH_SIZE

        self.metrics['facts_loaded'] = total_loaded
        self.metrics['facts_skipped'] = total_skipped
        logging.info(f" fact_deliveries: {total_loaded} entregas cargadas, "
                     f"{total_skipped} omitidas por dimensión faltante")

    # ------------------------------------------------------------------ #
    # 8. Recalcular el desempeño de conductores con datos reales, una vez
    #    que fact_deliveries ya tiene historial cargado.
    # ------------------------------------------------------------------ #
    def update_driver_performance_category(self):
        logging.info(" Recalculando performance_category de conductores...")
        cur = self.sf_conn.cursor()
        cur.execute("""
            UPDATE dim_driver dr
            SET performance_category = stats.category
            FROM (
                SELECT
                    driver_key,
                    CASE
                        WHEN SUM(CASE WHEN is_on_time THEN 1 ELSE 0 END) * 100.0 / COUNT(*) >= 90 THEN 'Alto'
                        WHEN SUM(CASE WHEN is_on_time THEN 1 ELSE 0 END) * 100.0 / COUNT(*) >= 70 THEN 'Medio'
                        ELSE 'Bajo'
                    END AS category
                FROM fact_deliveries
                GROUP BY driver_key
            ) stats
            WHERE dr.driver_key = stats.driver_key
        """)
        self.sf_conn.commit()
        logging.info(" performance_category actualizado")

    # ------------------------------------------------------------------ #
    # Orquestador
    # ------------------------------------------------------------------ #
    def run_full_load(self, force: bool = False):
        start = datetime.now()
        logging.info(f" Iniciando carga histórica completa - Batch ID: {self.batch_id}")

        if not self.connect_databases():
            return

        try:
            cur = self.sf_conn.cursor()
            cur.execute("SELECT COUNT(*) FROM fact_deliveries")
            existing = cur.fetchone()[0]
            if existing > 0 and not force:
                logging.warning(
                    f" fact_deliveries ya tiene {existing} registros. Si quieres "
                    f"recargar desde cero, vuelve a correr las CREATE OR REPLACE "
                    f"TABLE de A3-04_dimensional_model.sql y ejecuta este script "
                    f"con --force."
                )
                return

            self.load_dim_date()
            self.load_dim_time()
            self.load_dim_vehicle()
            self.load_dim_driver()
            self.load_dim_route()
            self.load_dim_customer()
            self.load_facts_full()
            self.update_driver_performance_category()

            duration = (datetime.now() - start).total_seconds()
            logging.info(f" Carga histórica completada en {duration:.2f} segundos")
            logging.info(f" Métricas: {self.metrics}")

        except Exception as e:
            logging.error(f" Error fatal en carga histórica: {e}")
            self.metrics['errors'] += 1
        finally:
            self.close_connections()


def main():
    parser = argparse.ArgumentParser(description="Carga histórica inicial de FleetLogix DW")
    parser.add_argument('--force', action='store_true',
                         help="Forzar la recarga aunque fact_deliveries ya tenga datos")
    args = parser.parse_args()

    loader = FleetLogixHistoricalLoad()
    loader.run_full_load(force=args.force)


if __name__ == "__main__":
    main()
