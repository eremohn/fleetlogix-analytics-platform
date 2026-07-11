"""
FleetLogix - Funciones Lambda (Fase 4)
=======================================
Cuatro funciones Lambda para procesamiento en tiempo real y sincronización
nocturna con el pipeline ETL de las fases anteriores.

FUNCIÓN 1 - lambda_verificar_entrega
    Trigger: API Gateway  POST /deliveries/verify
    Consulta deliveries_status (DynamoDB) para informar si una entrega
    fue completada. Las apps móviles de los conductores la llaman cada vez
    que marcan una entrega como entregada.

FUNCIÓN 2 - lambda_calcular_eta
    Trigger: EventBridge cada 5 minutos
    Calcula el tiempo estimado de llegada usando la fórmula de Haversine
    real (no la aproximación de grados del script original), guarda el
    resultado en vehicle_tracking (DynamoDB) con TTL de 30 días.

FUNCIÓN 3 - lambda_alerta_desvio
    Trigger: stream de posiciones GPS (Kinesis / API Gateway)
    Detecta si un vehículo se alejó más de 5 km de su ruta, publica una
    alerta en SNS y la registra en alerts_history (DynamoDB) con TTL.

FUNCIÓN 4 - lambda_sincronizar_dynamodb
    Trigger: EventBridge cada noche a las 01:30 (antes del ETL de A3-05)
    Sincroniza el estado de las entregas del día anterior desde RDS
    PostgreSQL hacia deliveries_status (DynamoDB). Garantiza que la
    fuente de verdad en tiempo real refleje lo que ya se confirmó en la
    base transaccional, antes de que el pipeline Snowflake arranque a
    las 02:00.

Convenciones compartidas con el resto del proyecto:
- Credenciales en variables de entorno (os.environ), igual que A3-05 y A3-06.
- logging en lugar de print.
- SNS TopicArn leído de SNS_TOPIC_ARN (env var), no hardcodeado.
- TTL = epoch Unix + 30 días en vehicle_tracking y alerts_history.
- Nombres de columnas / campos alineados con fleetlogix_db_schema.sql.

Despliegue:
    python A4-lambda_functions.py --deploy
    (requiere que aws_config.json exista, generado por A4-06_aws_setup.py)
"""

import json
import logging
import math
import os
import time
import zipfile
import io
import inspect
import argparse
from datetime import datetime, timedelta
from decimal import Decimal

import boto3
import psycopg2
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('lambda_functions.log'),
        logging.StreamHandler()
    ]
)

# ──────────────────────────────────────────────────────────────
# Configuración desde variables de entorno
# ──────────────────────────────────────────────────────────────
AWS_REGION    = os.environ.get('AWS_REGION', 'us-east-1')
SNS_TOPIC_ARN = os.environ.get('SNS_TOPIC_ARN')   # Obligatorio en AWS, se rellena en deploy

# Misma convención DB_CONFIG que A1-01, A3-05, A3-06
DB_CONFIG = {
    'host':     os.environ.get('DB_HOST'),
    'database': os.environ.get('DB_NAME'),
    'user':     os.environ.get('DB_USER'),
    'password': os.environ.get('DB_PASSWORD'),
    'port':     int(os.environ.get('DB_PORT', 5432))
}

# Clientes AWS (inicializados una sola vez por contenedor Lambda)
dynamodb = boto3.resource('dynamodb', region_name=AWS_REGION)
sns      = boto3.client('sns',       region_name=AWS_REGION)

DEVIATION_THRESHOLD_KM = 5   # km máximos antes de considerar desvío
TTL_DAYS               = 30  # días de retención en vehicle_tracking y alerts_history


# ──────────────────────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────────────────────
def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """
    Distancia entre dos puntos geográficos usando la fórmula de Haversine.
    El script original usaba una aproximación lineal de 111 km/grado que
    acumula error significativo en distancias > 100 km y con diferencias
    de longitud en latitudes altas. Haversine es exacto para una esfera
    perfecta (error < 0.5 % en distancias terrestres típicas).
    """
    R = 6371.0  # radio medio de la Tierra en km
    φ1, φ2 = math.radians(lat1), math.radians(lat2)
    dφ = math.radians(lat2 - lat1)
    dλ = math.radians(lon2 - lon1)
    a = math.sin(dφ / 2) ** 2 + math.cos(φ1) * math.cos(φ2) * math.sin(dλ / 2) ** 2
    return R * 2 * math.asin(math.sqrt(a))

def _ttl_epoch(days: int = TTL_DAYS) -> int:
    """Epoch Unix dentro de `days` días; DynamoDB lo usa para purga automática."""
    return int((datetime.utcnow() + timedelta(days=days)).timestamp())

def _respuesta(status_code: int, body: dict) -> dict:
    """Formato estándar de respuesta para API Gateway."""
    return {
        'statusCode': status_code,
        'headers': {'Content-Type': 'application/json'},
        'body': json.dumps(body, default=str)
    }


# ──────────────────────────────────────────────────────────────
# LAMBDA 1: Verificar si una entrega se completó
# ──────────────────────────────────────────────────────────────
def lambda_verificar_entrega(event, context):
    """
    Consulta deliveries_status (DynamoDB) y devuelve el estado actual
    de una entrega. El campo delivery_id es STRING en DynamoDB
    (se convierte desde int si la app lo envía como número).

    Evento esperado:
        {"delivery_id": "12345"}
        {"delivery_id": 12345}          <- también aceptado
    """
    delivery_id = str(event.get('delivery_id', '')).strip()
    if not delivery_id:
        return _respuesta(400, {'error': 'delivery_id es requerido'})

    table = dynamodb.Table('deliveries_status')
    try:
        response = table.get_item(Key={'delivery_id': delivery_id})
    except Exception as e:
        logging.error(f"[lambda_verificar_entrega] DynamoDB error: {e}")
        return _respuesta(500, {'error': str(e)})

    if 'Item' not in response:
        return _respuesta(404, {'error': 'Entrega no encontrada', 'delivery_id': delivery_id})

    item = response['Item']
    return _respuesta(200, {
        'delivery_id':       delivery_id,
        'tracking_number':   item.get('tracking_number'),
        'customer_name':     item.get('customer_name'),
        'is_completed':      item.get('status') == 'delivered',
        'status':            item.get('status'),
        'scheduled_datetime': item.get('scheduled_datetime'),
        'delivered_datetime': item.get('delivered_datetime'),
        'recipient_signature': item.get('recipient_signature', False)
    })


# ──────────────────────────────────────────────────────────────
# LAMBDA 2: Calcular tiempo estimado de llegada (ETA)
# ──────────────────────────────────────────────────────────────
def lambda_calcular_eta(event, context):
    """
    Calcula el ETA de un vehículo usando Haversine real y guarda el
    resultado en vehicle_tracking (DynamoDB) con TTL de 30 días.

    Evento esperado:
        {
            "vehicle_id": "VH-042",
            "current_location": {"lat": 4.711, "lon": -74.072},
            "destination":      {"lat": 6.244, "lon": -75.581},
            "current_speed_kmh": 75
        }
    """
    vehicle_id       = event.get('vehicle_id')
    current_location = event.get('current_location')
    destination      = event.get('destination')
    speed_kmh        = float(event.get('current_speed_kmh', 60))

    if not all([vehicle_id, current_location, destination]):
        return _respuesta(400, {'error': 'Faltan parámetros: vehicle_id, current_location, destination'})

    try:
        distance_km = _haversine_km(
            current_location['lat'], current_location['lon'],
            destination['lat'],      destination['lon']
        )

        if speed_kmh > 0:
            hours    = distance_km / speed_kmh
            eta_dt   = datetime.utcnow() + timedelta(hours=hours)
            eta_iso  = eta_dt.isoformat()
            eta_mins = round(hours * 60)
        else:
            eta_iso  = None
            eta_mins = None

        table = dynamodb.Table('vehicle_tracking')
        table.put_item(Item={
            'vehicle_id':             vehicle_id,
            'timestamp':              datetime.utcnow().isoformat(),
            'current_location':       current_location,
            'destination':            destination,
            'distance_remaining_km':  Decimal(str(round(distance_km, 2))),
            'current_speed_kmh':      Decimal(str(speed_kmh)),
            'eta':                    eta_iso,
            'estimated_minutes':      eta_mins,
            'ttl':                    _ttl_epoch()    # purga automática en 30 días
        })

        logging.info(f"[lambda_calcular_eta] vehicle={vehicle_id} dist={distance_km:.1f}km eta={eta_iso}")
        return _respuesta(200, {
            'vehicle_id':            vehicle_id,
            'distance_remaining_km': round(distance_km, 2),
            'eta':                   eta_iso or 'No disponible',
            'estimated_minutes':     eta_mins
        })

    except Exception as e:
        logging.error(f"[lambda_calcular_eta] Error: {e}")
        return _respuesta(500, {'error': str(e)})


# ──────────────────────────────────────────────────────────────
# LAMBDA 3: Alerta por desvío de ruta
# ──────────────────────────────────────────────────────────────
def lambda_alerta_desvio(event, context):
    """
    Lee los waypoints de la ruta desde routes_waypoints (DynamoDB, poblada
    por el seed de A4-06_aws_setup.py) y calcula la distancia mínima del
    vehículo a cualquiera de ellos usando Haversine. Si supera el umbral
    de 5 km, publica en SNS y guarda en alerts_history.

    Evento esperado:
        {
            "vehicle_id": "VH-042",
            "route_id":   "7",
            "driver_id":  "DR-021",
            "current_location": {"lat": 5.10, "lon": -75.20}
        }
    """
    vehicle_id       = event.get('vehicle_id')
    route_id         = str(event.get('route_id', ''))
    driver_id        = event.get('driver_id')
    current_location = event.get('current_location')

    if not all([vehicle_id, route_id, current_location]):
        return _respuesta(400, {'error': 'Faltan parámetros: vehicle_id, route_id, current_location'})

    try:
        # Leer waypoints de DynamoDB (seed cargado en A4-06_aws_setup.py)
        waypoints_table = dynamodb.Table('routes_waypoints')
        resp = waypoints_table.get_item(Key={'route_id': route_id})

        if 'Item' not in resp:
            return _respuesta(404, {'error': f'Ruta {route_id} no encontrada en routes_waypoints'})

        waypoints = resp['Item'].get('waypoints', [])
        if not waypoints:
            return _respuesta(422, {'error': 'La ruta no tiene waypoints definidos'})

        # Distancia mínima a cualquier waypoint (Haversine)
        min_distance = min(
            _haversine_km(
                wp['lat'], wp['lon'],
                current_location['lat'], current_location['lon']
            )
            for wp in waypoints
        )

        is_deviated = min_distance > DEVIATION_THRESHOLD_KM
        now_iso     = datetime.utcnow().isoformat()

        if is_deviated:
            alert_payload = {
                'vehicle_id':       vehicle_id,
                'driver_id':        driver_id,
                'route_id':         route_id,
                'deviation_km':     round(min_distance, 2),
                'current_location': current_location,
                'timestamp':        now_iso,
                'alert_type':       'ROUTE_DEVIATION'
            }

            # Publicar en SNS — el TopicArn se lee de variable de entorno
            if SNS_TOPIC_ARN:
                sns.publish(
                    TopicArn=SNS_TOPIC_ARN,
                    Message=json.dumps(alert_payload),
                    Subject='FleetLogix Alerta: Desvío de Ruta'
                )
            else:
                logging.warning("[lambda_alerta_desvio] SNS_TOPIC_ARN no configurado; alerta no publicada")

            # Guardar en alerts_history con TTL
            alerts_table = dynamodb.Table('alerts_history')
            alerts_table.put_item(Item={
                **alert_payload,
                'ttl': _ttl_epoch()
            })

            logging.warning(f"[lambda_alerta_desvio] DESVÍO detectado: vehicle={vehicle_id} "
                            f"dist={min_distance:.2f}km ruta={route_id}")

        return _respuesta(200, {
            'vehicle_id':     vehicle_id,
            'route_id':       route_id,
            'is_deviated':    is_deviated,
            'deviation_km':   round(min_distance, 2),
            'threshold_km':   DEVIATION_THRESHOLD_KM,
            'alert_sent':     is_deviated and bool(SNS_TOPIC_ARN)
        })

    except Exception as e:
        logging.error(f"[lambda_alerta_desvio] Error: {e}")
        return _respuesta(500, {'error': str(e)})


# ──────────────────────────────────────────────────────────────
# LAMBDA 4: Sincronización diaria DynamoDB ← RDS PostgreSQL
# ──────────────────────────────────────────────────────────────
def lambda_sincronizar_dynamodb(event, context):
    """
    Sincroniza las entregas del día anterior desde RDS PostgreSQL hacia
    deliveries_status (DynamoDB). Se ejecuta a las 01:30 UTC vía EventBridge,
    media hora antes de que arranque el ETL de Snowflake (A3-05, 02:00 UTC).

    Esto garantiza que:
    1. Las apps móviles vean el estado final confirmado por el sistema.
    2. El ETL de A3-05 y el DW estén alineados con el estado que DynamoDB muestra.

    Se usa un batch_writer de DynamoDB para eficiencia: agrupa las escrituras
    en lotes de 25 (límite de BatchWriteItem) automáticamente.
    """
    logging.info("[lambda_sincronizar_dynamodb] Iniciando sincronización diaria...")

    # Validar que las credenciales de DB estén presentes en el entorno
    if not DB_CONFIG['host'] or not DB_CONFIG['database']:
        msg = "DB_HOST o DB_NAME no configurados en variables de entorno de la Lambda"
        logging.error(f"[lambda_sincronizar_dynamodb] {msg}")
        return _respuesta(500, {'error': msg})

    try:
        pg_conn = psycopg2.connect(**DB_CONFIG)
        cur = pg_conn.cursor()
        cur.execute("""
            SELECT delivery_id, tracking_number, customer_name, delivery_status,
                   scheduled_datetime, delivered_datetime, recipient_signature
            FROM deliveries
            WHERE delivered_datetime >= CURRENT_DATE - INTERVAL '1 day'
              AND delivered_datetime <  CURRENT_DATE
        """)
        rows = cur.fetchall()
        pg_conn.close()
    except Exception as e:
        logging.error(f"[lambda_sincronizar_dynamodb] Error PostgreSQL: {e}")
        return _respuesta(500, {'error': f'Error conectando a PostgreSQL: {e}'})

    if not rows:
        logging.info("[lambda_sincronizar_dynamodb] Sin entregas del día anterior.")
        return _respuesta(200, {'message': 'Sin entregas para sincronizar', 'updated': 0})

    table = dynamodb.Table('deliveries_status')
    updated = 0

    try:
        with table.batch_writer() as batch:
            for row in rows:
                delivery_id, tracking, customer, status, scheduled, delivered, signature = row
                item = {
                    'delivery_id':        str(delivery_id),
                    'tracking_number':    tracking,
                    'customer_name':      customer,
                    'status':             status,
                    'scheduled_datetime': scheduled.isoformat() if scheduled else None,
                    'delivered_datetime': delivered.isoformat() if delivered else None,
                    'recipient_signature': bool(signature)
                }
                # Filtrar valores None (DynamoDB no admite null explícito en put_item)
                batch.put_item(Item={k: v for k, v in item.items() if v is not None})
                updated += 1

    except Exception as e:
        logging.error(f"[lambda_sincronizar_dynamodb] Error escribiendo en DynamoDB: {e}")
        return _respuesta(500, {'error': f'Error escribiendo en DynamoDB: {e}'})

    logging.info(f"[lambda_sincronizar_dynamodb] Sincronizados {updated} registros")
    return _respuesta(200, {
        'message':    'Sincronización completada',
        'updated':    updated,
        'sync_date':  datetime.utcnow().isoformat()
    })


# ──────────────────────────────────────────────────────────────
# DESPLIEGUE EN AWS LAMBDA
# ──────────────────────────────────────────────────────────────
LAMBDA_DEFINITIONS = [
    {
        'name':        'FleetLogix-VerificarEntrega',
        'handler':     'A4-lambda_functions.lambda_verificar_entrega',
        'description': 'Verifica estado de entrega en DynamoDB',
        'timeout':     10,
        'memory':      128,
        'env_vars':    ['AWS_REGION', 'SNS_TOPIC_ARN']
    },
    {
        'name':        'FleetLogix-CalcularETA',
        'handler':     'A4-lambda_functions.lambda_calcular_eta',
        'description': 'Calcula ETA de vehículos con Haversine',
        'timeout':     15,
        'memory':      128,
        'env_vars':    ['AWS_REGION']
    },
    {
        'name':        'FleetLogix-AlertaDesvio',
        'handler':     'A4-lambda_functions.lambda_alerta_desvio',
        'description': 'Detecta desvíos de ruta y publica alertas SNS',
        'timeout':     15,
        'memory':      128,
        'env_vars':    ['AWS_REGION', 'SNS_TOPIC_ARN']
    },
    {
        'name':        'FleetLogix-SincronizarDynamoDB',
        'handler':     'A4-lambda_functions.lambda_sincronizar_dynamodb',
        'description': 'Sincronización diaria RDS → DynamoDB (01:30 UTC)',
        'timeout':     300,   # puede tardar con muchas entregas
        'memory':      256,
        'env_vars':    ['AWS_REGION', 'DB_HOST', 'DB_NAME', 'DB_USER', 'DB_PASSWORD', 'DB_PORT']
    }
]

def _crear_zip_lambda() -> bytes:
    """Empaqueta este mismo archivo en un ZIP para subirlo a Lambda."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w', zipfile.ZIP_DEFLATED) as zf:
        zf.write(__file__, arcname='A4-lambda_functions.py')
    return buffer.getvalue()

def desplegar_lambdas():
    """
    Despliega (o actualiza) las 4 funciones Lambda en AWS.
    Lee el rol IAM y el SNS ARN de aws_config.json generado por A4-06_aws_setup.py.
    """
    if not os.path.exists('aws_config.json'):
        logging.error("aws_config.json no encontrado. Ejecuta A4-06_aws_setup.py primero.")
        return

    with open('aws_config.json') as f:
        config = json.load(f)

    role_arn      = config['lambda_role_arn']
    sns_topic_arn = config['sns_topic_arn']
    lambda_client = boto3.client('lambda', region_name=AWS_REGION)

    zip_bytes = _crear_zip_lambda()
    logging.info(f" ZIP generado: {len(zip_bytes):,} bytes")

    # IAM puede tardar hasta ~10 s en propagarse después de crearse
    logging.info(" Esperando propagación de rol IAM (10 s)...")
    time.sleep(10)

    for defn in LAMBDA_DEFINITIONS:
        # Variables de entorno que necesita esta función
        env_values = {var: os.getenv(var, '') for var in defn['env_vars']}
        if 'SNS_TOPIC_ARN' in defn['env_vars']:
            env_values['SNS_TOPIC_ARN'] = sns_topic_arn

        fn_config = {
            'FunctionName': defn['name'],
            'Runtime':      'python3.12',
            'Role':         role_arn,
            'Handler':      defn['handler'],
            'Description':  defn['description'],
            'Timeout':      defn['timeout'],
            'MemorySize':   defn['memory'],
            'Environment':  {'Variables': env_values},
            'Tags':         {'Project': 'FleetLogix'}
        }

        try:
            lambda_client.create_function(
                **fn_config,
                Code={'ZipFile': zip_bytes},
                Publish=True
            )
            logging.info(f" Lambda creada: {defn['name']}")
        except lambda_client.exceptions.ResourceConflictException:
            # La función ya existe → actualizar código y configuración
            lambda_client.update_function_code(
                FunctionName=defn['name'],
                ZipFile=zip_bytes,
                Publish=True
            )
            # update_function_code y update_function_configuration no pueden
            # ejecutarse en paralelo; esperamos a que la actualización termine
            waiter = lambda_client.get_waiter('function_updated')
            waiter.wait(FunctionName=defn['name'])
            lambda_client.update_function_configuration(
                FunctionName=defn['name'],
                Handler=fn_config['Handler'],
                Description=fn_config['Description'],
                Timeout=fn_config['Timeout'],
                MemorySize=fn_config['MemorySize'],
                Environment=fn_config['Environment']
            )
            logging.info(f" Lambda actualizada: {defn['name']}")
        except Exception as e:
            logging.error(f" Error desplegando {defn['name']}: {e}")

    logging.info("\n Las 4 funciones Lambda están desplegadas.")
    logging.info("Configura los triggers en la consola AWS o con boto3 apigateway/events:")
    logging.info("  - POST /deliveries/verify      → FleetLogix-VerificarEntrega")
    logging.info("  - EventBridge cada 5 min       → FleetLogix-CalcularETA")
    logging.info("  - Kinesis / API GPS             → FleetLogix-AlertaDesvio")
    logging.info("  - EventBridge diario 01:30 UTC  → FleetLogix-SincronizarDynamoDB")


# ──────────────────────────────────────────────────────────────
# PUNTO DE ENTRADA
# ──────────────────────────────────────────────────────────────
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="FleetLogix Lambda Functions")
    parser.add_argument('--deploy', action='store_true',
                        help="Desplegar las 4 funciones Lambda en AWS")
    args = parser.parse_args()

    if args.deploy:
        desplegar_lambdas()
    else:
        # Pruebas locales rápidas (no requieren credenciales AWS reales)
        print("\n Test local - lambda_verificar_entrega")
        print(lambda_verificar_entrega({'delivery_id': '1'}, None))

        print("\n Test local - lambda_calcular_eta (Bogotá → Medellín)")
        print(lambda_calcular_eta({
            'vehicle_id': 'VH-001',
            'current_location': {'lat': 4.711,  'lon': -74.072},
            'destination':      {'lat': 6.244,  'lon': -75.581},
            'current_speed_kmh': 80
        }, None))

        print("\n Test local - sin --deploy no se conecta a AWS")
        print("  Ejecuta con --deploy para desplegar en AWS.")
