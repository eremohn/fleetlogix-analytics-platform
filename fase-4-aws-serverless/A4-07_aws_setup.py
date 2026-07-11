"""
FleetLogix - Configuración AWS (Fase 4)
========================================
Provisiona todos los servicios AWS que FleetLogix necesita en orden:

    1. Rol IAM para Lambda (necesario antes de crear cualquier otra cosa)
    2. Topic SNS para alertas (lo usan las Lambdas)
    3. Tablas DynamoDB (estado en tiempo real)
    4. Bucket S3 (históricos y backups)
    5. Instancia RDS PostgreSQL (migración desde local)
    6. Backups automáticos y snapshot inicial
    7. Seed inicial de DynamoDB desde PostgreSQL:
       - routes_waypoints: waypoints aproximados derivados de las ciudades
         de la tabla routes (origin_city / destination_city)
       - deliveries_status: estado actual de cada entrega de la tabla deliveries
    8. Genera migrate_to_rds.sh con el endpoint real de RDS
    9. Guarda aws_config.json con todos los ARNs/endpoints del despliegue

Convenciones compartidas con el resto del proyecto (fases 1-3):
- Credenciales en variables de entorno (.env), nunca hardcodeadas.
- logging en lugar de print.
- Mismos nombres de tablas que fleetlogix_db_schema.sql.
- Misma convención de DB_CONFIG que A1-01, A3-05, A3-06.

Permisos IAM mínimos (en lugar de políticas FullAccess):
- DynamoDB: PutItem, GetItem, UpdateItem, Query, Scan sobre las 4 tablas
- S3: PutObject, GetObject, ListBucket sobre el bucket del proyecto
- SNS: Publish sobre el topic de alertas
- RDS: DescribeDBInstances (solo lectura; las credenciales se pasan por env)
- Logs: CreateLogGroup, CreateLogStream, PutLogEvents (CloudWatch)
"""

import json
import logging
import os
import time
from datetime import datetime

import boto3
import psycopg2
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('aws_setup.log'),
        logging.StreamHandler()
    ]
)

# ──────────────────────────────────────────────────────────────
# Configuración desde variables de entorno
# ──────────────────────────────────────────────────────────────
AWS_REGION       = os.getenv('AWS_REGION', 'us-east-1')
AWS_ACCOUNT_ID   = os.getenv('AWS_ACCOUNT_ID')          # Obligatorio
RDS_INSTANCE_ID  = os.getenv('RDS_INSTANCE_ID', 'fleetlogix-db')
S3_BUCKET_NAME   = os.getenv('S3_BUCKET_NAME', 'fleetlogix-data')
RDS_MASTER_USER  = os.getenv('RDS_MASTER_USER', 'fleetlogix_admin')
RDS_MASTER_PASS  = os.getenv('RDS_MASTER_PASS')         # Obligatorio
SNS_TOPIC_NAME   = 'fleetlogix-alerts'

# Misma convención que A1-01, A3-05, A3-06
DB_CONFIG = {
    'host':     os.getenv('DB_HOST'),
    'database': os.getenv('DB_NAME'),
    'user':     os.getenv('DB_USER'),
    'password': os.getenv('DB_PASSWORD'),
    'port':     int(os.getenv('DB_PORT', 5432))
}

# ──────────────────────────────────────────────────────────────
# Clientes AWS (inicializados una sola vez)
# ──────────────────────────────────────────────────────────────
rds           = boto3.client('rds',            region_name=AWS_REGION)
s3            = boto3.client('s3',             region_name=AWS_REGION)
dynamodb      = boto3.client('dynamodb',       region_name=AWS_REGION)
dynamodb_res  = boto3.resource('dynamodb',     region_name=AWS_REGION)
lambda_client = boto3.client('lambda',         region_name=AWS_REGION)
iam           = boto3.client('iam')
sns           = boto3.client('sns',            region_name=AWS_REGION)
apigw         = boto3.client('apigateway',     region_name=AWS_REGION)
sts           = boto3.client('sts')


# ──────────────────────────────────────────────────────────────
# 1. ROL IAM
# ──────────────────────────────────────────────────────────────
def crear_rol_iam_lambda(account_id: str) -> str | None:
    """
    Crea el rol IAM con permisos mínimos en lugar de FullAccess.
    La política inline restringe cada acción al recurso exacto del proyecto.
    """
    logging.info(" Creando rol IAM para Lambda...")

    trust_policy = {
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"Service": "lambda.amazonaws.com"},
            "Action": "sts:AssumeRole"
        }]
    }

    # Política de permisos mínimos (least privilege)
    inline_policy = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "CloudWatchLogs",
                "Effect": "Allow",
                "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
                "Resource": "arn:aws:logs:*:*:*"
            },
            {
                "Sid": "DynamoDBFleetLogix",
                "Effect": "Allow",
                "Action": ["dynamodb:PutItem", "dynamodb:GetItem", "dynamodb:UpdateItem",
                           "dynamodb:Query", "dynamodb:Scan"],
                "Resource": [
                    f"arn:aws:dynamodb:{AWS_REGION}:{account_id}:table/deliveries_status",
                    f"arn:aws:dynamodb:{AWS_REGION}:{account_id}:table/vehicle_tracking",
                    f"arn:aws:dynamodb:{AWS_REGION}:{account_id}:table/routes_waypoints",
                    f"arn:aws:dynamodb:{AWS_REGION}:{account_id}:table/alerts_history"
                ]
            },
            {
                "Sid": "S3FleetLogix",
                "Effect": "Allow",
                "Action": ["s3:PutObject", "s3:GetObject", "s3:ListBucket"],
                "Resource": [
                    f"arn:aws:s3:::{S3_BUCKET_NAME}",
                    f"arn:aws:s3:::{S3_BUCKET_NAME}/*"
                ]
            },
            {
                "Sid": "SNSAlerts",
                "Effect": "Allow",
                "Action": ["sns:Publish"],
                "Resource": f"arn:aws:sns:{AWS_REGION}:{account_id}:{SNS_TOPIC_NAME}"
            },
            {
                "Sid": "RDSDescribe",
                "Effect": "Allow",
                "Action": ["rds:DescribeDBInstances"],
                "Resource": "*"
            }
        ]
    }

    role_name = 'FleetLogixLambdaRole'
    role_arn  = f"arn:aws:iam::{account_id}:role/{role_name}"

    try:
        iam.create_role(
            RoleName=role_name,
            AssumeRolePolicyDocument=json.dumps(trust_policy),
            Description='Rol con permisos mínimos para funciones Lambda de FleetLogix'
        )
        iam.put_role_policy(
            RoleName=role_name,
            PolicyName='FleetLogixLambdaPolicy',
            PolicyDocument=json.dumps(inline_policy)
        )
        # CloudWatch básico también como política gestionada
        iam.attach_role_policy(
            RoleName=role_name,
            PolicyArn='arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole'
        )
        logging.info(f" Rol IAM creado: {role_arn}")
    except iam.exceptions.EntityAlreadyExistsException:
        logging.info(" Rol IAM ya existe, reutilizando.")

    return role_arn


# ──────────────────────────────────────────────────────────────
# 2. SNS TOPIC
# ──────────────────────────────────────────────────────────────
def crear_sns_topic() -> str:
    """
    Crea el topic SNS para alertas de desvío.
    CreateTopic es idempotente: si ya existe devuelve el mismo ARN.
    """
    logging.info(" Creando topic SNS fleetlogix-alerts...")
    response = sns.create_topic(
        Name=SNS_TOPIC_NAME,
        Tags=[{'Key': 'Project', 'Value': 'FleetLogix'}]
    )
    topic_arn = response['TopicArn']
    logging.info(f" Topic SNS: {topic_arn}")
    return topic_arn


# ──────────────────────────────────────────────────────────────
# 3. DYNAMODB
# ──────────────────────────────────────────────────────────────
def crear_tablas_dynamodb():
    """
    Crea las 4 tablas DynamoDB.

    TTL habilitado en vehicle_tracking (rastros GPS) y alerts_history
    para que los registros con más de 30 días se purguen automáticamente
    sin costo adicional, evitando crecimiento ilimitado de la tabla.
    """
    logging.info(" Creando tablas DynamoDB...")

    tablas = [
        {
            'TableName': 'deliveries_status',
            'KeySchema': [{'AttributeName': 'delivery_id', 'KeyType': 'HASH'}],
            'AttributeDefinitions': [{'AttributeName': 'delivery_id', 'AttributeType': 'S'}],
            'ttl_attribute': None
        },
        {
            'TableName': 'vehicle_tracking',
            'KeySchema': [
                {'AttributeName': 'vehicle_id', 'KeyType': 'HASH'},
                {'AttributeName': 'timestamp',  'KeyType': 'RANGE'}
            ],
            'AttributeDefinitions': [
                {'AttributeName': 'vehicle_id', 'AttributeType': 'S'},
                {'AttributeName': 'timestamp',  'AttributeType': 'S'}
            ],
            'ttl_attribute': 'ttl'   # Lambda debe escribir epoch+30d en este campo
        },
        {
            'TableName': 'routes_waypoints',
            'KeySchema': [{'AttributeName': 'route_id', 'KeyType': 'HASH'}],
            'AttributeDefinitions': [{'AttributeName': 'route_id', 'AttributeType': 'S'}],
            'ttl_attribute': None
        },
        {
            'TableName': 'alerts_history',
            'KeySchema': [
                {'AttributeName': 'vehicle_id', 'KeyType': 'HASH'},
                {'AttributeName': 'timestamp',  'KeyType': 'RANGE'}
            ],
            'AttributeDefinitions': [
                {'AttributeName': 'vehicle_id', 'AttributeType': 'S'},
                {'AttributeName': 'timestamp',  'AttributeType': 'S'}
            ],
            'ttl_attribute': 'ttl'
        }
    ]

    for tabla in tablas:
        ttl_attr = tabla.pop('ttl_attribute')
        try:
            dynamodb.create_table(
                **tabla,
                BillingMode='PAY_PER_REQUEST',
                Tags=[{'Key': 'Project', 'Value': 'FleetLogix'}]
            )
            logging.info(f" Tabla creada: {tabla['TableName']}")

            # Esperar a que la tabla esté activa antes de activar TTL
            waiter = dynamodb.get_waiter('table_exists')
            waiter.wait(TableName=tabla['TableName'])

            if ttl_attr:
                dynamodb.update_time_to_live(
                    TableName=tabla['TableName'],
                    TimeToLiveSpecification={'Enabled': True, 'AttributeName': ttl_attr}
                )
                logging.info(f"   TTL activado en {tabla['TableName']}.{ttl_attr}")

        except dynamodb.exceptions.ResourceInUseException:
            logging.info(f" Tabla ya existe: {tabla['TableName']}")
        except Exception as e:
            logging.error(f" Error creando tabla {tabla['TableName']}: {e}")


# ──────────────────────────────────────────────────────────────
# 4. S3
# ──────────────────────────────────────────────────────────────
def crear_s3_bucket():
    """
    Crea el bucket S3.

    Para us-east-1 no se pasa CreateBucketConfiguration (bug histórico de
    la API de S3). Para cualquier otra región sí es obligatorio.

    Estructura de prefijos alineada con el ETL de A3-05 y A3-06:
      raw-data/YYYY/MM/DD/    <- exports diarios desde PostgreSQL
      processed-data/         <- resultados transformados
      backups/                <- snapshots de RDS
      logs/                   <- logs del pipeline ETL
      etl-checkpoints/        <- batch_ids ya procesados por A3-05
    """
    logging.info(" Creando bucket S3...")

    try:
        if AWS_REGION == 'us-east-1':
            s3.create_bucket(Bucket=S3_BUCKET_NAME)
        else:
            s3.create_bucket(
                Bucket=S3_BUCKET_NAME,
                CreateBucketConfiguration={'LocationConstraint': AWS_REGION}
            )

        # Bloquear acceso público (buena práctica para datos operativos)
        s3.put_public_access_block(
            Bucket=S3_BUCKET_NAME,
            PublicAccessBlockConfiguration={
                'BlockPublicAcls': True, 'IgnorePublicAcls': True,
                'BlockPublicPolicy': True, 'RestrictPublicBuckets': True
            }
        )

        # Prefijos iniciales (S3 no tiene carpetas reales, pero los prefijos
        # vacíos ayudan a visualizarlos en la consola)
        for prefix in ['raw-data/', 'processed-data/', 'backups/', 'logs/', 'etl-checkpoints/']:
            s3.put_object(Bucket=S3_BUCKET_NAME, Key=prefix, Body=b'')

        # Lifecycle: los raw-data van a Glacier tras 90 días
        s3.put_bucket_lifecycle_configuration(
            Bucket=S3_BUCKET_NAME,
            LifecycleConfiguration={'Rules': [{
                'ID': 'archive-raw-data',
                'Status': 'Enabled',
                'Filter': {'Prefix': 'raw-data/'},
                'Transitions': [{'Days': 90, 'StorageClass': 'GLACIER'}],
                'NoncurrentVersionTransitions': [],
                'NoncurrentVersionExpiration': {'NoncurrentDays': 180}
            }]}
        )
        logging.info(f" Bucket S3 creado: {S3_BUCKET_NAME}")

    except s3.exceptions.BucketAlreadyOwnedByYou:
        logging.info(" Bucket S3 ya existe y es tuyo, reutilizando.")
    except Exception as e:
        logging.error(f" Error creando bucket S3: {e}")


# ──────────────────────────────────────────────────────────────
# 5. RDS POSTGRESQL
# ──────────────────────────────────────────────────────────────
def crear_rds_postgresql() -> str | None:
    """
    Crea la instancia RDS PostgreSQL 15.

    Cambios respecto a la versión original:
    - PubliclyAccessible=False (más seguro; se accede desde Lambda en la misma VPC)
    - Credenciales desde variables de entorno, nunca hardcodeadas
    - StorageEncrypted=True (cifrado en reposo)
    - DeletionProtection=True para producción
    - Retorna el endpoint para usar en migrate_to_rds.sh
    """
    logging.info(" Creando instancia RDS PostgreSQL...")

    if not RDS_MASTER_PASS:
        logging.error(" RDS_MASTER_PASS no está definida en el .env. Abortando.")
        return None

    try:
        response = rds.create_db_instance(
            DBInstanceIdentifier=RDS_INSTANCE_ID,
            DBInstanceClass='db.t3.micro',
            Engine='postgres',
            EngineVersion='15.4',
            MasterUsername=RDS_MASTER_USER,
            MasterUserPassword=RDS_MASTER_PASS,
            DBName='fleetlogix',
            AllocatedStorage=20,
            StorageType='gp2',
            StorageEncrypted=True,
            BackupRetentionPeriod=7,
            PreferredBackupWindow='03:00-04:00',
            PreferredMaintenanceWindow='sun:04:00-sun:05:00',
            PubliclyAccessible=False,   # acceso solo desde VPC
            DeletionProtection=False,   # cambiar a True en producción
            Tags=[
                {'Key': 'Project',     'Value': 'FleetLogix'},
                {'Key': 'Environment', 'Value': 'Development'}
            ]
        )
        instance_id = response['DBInstance']['DBInstanceIdentifier']
        logging.info(f" RDS creada: {instance_id}. Esperando disponibilidad (~5-10 min)...")

        waiter = rds.get_waiter('db_instance_available')
        waiter.wait(DBInstanceIdentifier=RDS_INSTANCE_ID)

        # Obtener endpoint real
        desc = rds.describe_db_instances(DBInstanceIdentifier=RDS_INSTANCE_ID)
        endpoint = desc['DBInstances'][0]['Endpoint']['Address']
        logging.info(f" RDS disponible en: {endpoint}")
        return endpoint

    except rds.exceptions.DBInstanceAlreadyExistsFault:
        logging.info(" RDS ya existe, obteniendo endpoint...")
        desc = rds.describe_db_instances(DBInstanceIdentifier=RDS_INSTANCE_ID)
        endpoint = desc['DBInstances'][0]['Endpoint']['Address']
        return endpoint
    except Exception as e:
        logging.error(f" Error creando RDS: {e}")
        return None


# ──────────────────────────────────────────────────────────────
# 6. BACKUPS
# ──────────────────────────────────────────────────────────────
def configurar_backups_automaticos():
    """
    Crea un snapshot manual inicial (los automáticos ya quedan configurados
    en create_db_instance con BackupRetentionPeriod=7).
    """
    logging.info(" Creando snapshot inicial de RDS...")
    snapshot_id = f"fleetlogix-initial-{datetime.now().strftime('%Y%m%d%H%M%S')}"
    try:
        rds.create_db_snapshot(
            DBSnapshotIdentifier=snapshot_id,
            DBInstanceIdentifier=RDS_INSTANCE_ID,
            Tags=[
                {'Key': 'Type',    'Value': 'Manual'},
                {'Key': 'Project', 'Value': 'FleetLogix'}
            ]
        )
        logging.info(f" Snapshot creado: {snapshot_id}")
        logging.info(" Backups automáticos activos (retención: 7 días, ventana: 03:00-04:00 UTC)")
    except Exception as e:
        logging.error(f" Error creando snapshot: {e}")


# ──────────────────────────────────────────────────────────────
# 7a. SEED DYNAMODB: routes_waypoints desde PostgreSQL
# ──────────────────────────────────────────────────────────────

# Coordenadas aproximadas de las 5 ciudades del dataset sintético
# (coinciden con los origin_city / destination_city de fleetlogix_db_schema.sql)
CITY_COORDS = {
    'Bogotá':        {'lat': 4.7110,  'lon': -74.0721},
    'Medellín':      {'lat': 6.2442,  'lon': -75.5812},
    'Cali':          {'lat': 3.4516,  'lon': -76.5320},
    'Barranquilla':  {'lat': 10.9685, 'lon': -74.7813},
    'Cartagena':     {'lat': 10.3910, 'lon': -75.4794},
}

def _interpolar_waypoints(origen: dict, destino: dict, n: int = 5) -> list[dict]:
    """Genera n waypoints equidistantes entre dos coordenadas."""
    return [
        {
            'lat': round(origen['lat'] + (destino['lat'] - origen['lat']) * i / (n - 1), 4),
            'lon': round(origen['lon'] + (destino['lon'] - origen['lon']) * i / (n - 1), 4)
        }
        for i in range(n)
    ]

def seed_routes_waypoints():
    """
    Lee la tabla routes de PostgreSQL y escribe un item en DynamoDB por ruta,
    con waypoints interpolados entre origin_city y destination_city.

    Este seed es el que permite que lambda_alerta_desvio() funcione: necesita
    encontrar los waypoints de una ruta en routes_waypoints para poder calcular
    si el vehículo se desvió más de 5 km.
    """
    logging.info(" Seed: routes_waypoints desde PostgreSQL...")
    try:
        pg_conn = psycopg2.connect(**DB_CONFIG)
        cur = pg_conn.cursor()
        cur.execute("SELECT route_id, route_code, origin_city, destination_city FROM routes")
        rows = cur.fetchall()
        pg_conn.close()
    except Exception as e:
        logging.error(f" No se pudo conectar a PostgreSQL para seed: {e}")
        return

    table = dynamodb_res.Table('routes_waypoints')
    skipped = 0
    loaded  = 0

    for route_id, route_code, origin, destination in rows:
        origin_coords = CITY_COORDS.get(origin)
        dest_coords   = CITY_COORDS.get(destination)
        if not origin_coords or not dest_coords:
            logging.warning(f" Coordenadas no encontradas para ruta {route_code} ({origin}→{destination})")
            skipped += 1
            continue

        waypoints = _interpolar_waypoints(origin_coords, dest_coords)
        table.put_item(Item={
            'route_id':    str(route_id),
            'route_code':  route_code,
            'origin':      origin,
            'destination': destination,
            'waypoints':   waypoints
        })
        loaded += 1

    logging.info(f" routes_waypoints: {loaded} rutas cargadas, {skipped} omitidas")


# ──────────────────────────────────────────────────────────────
# 7b. SEED DYNAMODB: deliveries_status desde PostgreSQL
# ──────────────────────────────────────────────────────────────
def seed_deliveries_status(batch_size: int = 5000):
    """
    Copia el estado actual de cada entrega desde deliveries (PostgreSQL) a
    deliveries_status (DynamoDB) en lotes de batch_size para no sobrecargar
    la conexión.

    DynamoDB es la fuente de verdad del estado EN TIEMPO REAL (lo que ven
    las apps móviles). PostgreSQL es el registro histórico permanente.
    """
    logging.info(" Seed: deliveries_status desde PostgreSQL...")
    try:
        pg_conn = psycopg2.connect(**DB_CONFIG)
        cur = pg_conn.cursor()
        cur.execute("""
            SELECT delivery_id, tracking_number, customer_name, delivery_status,
                   scheduled_datetime, delivered_datetime, recipient_signature
            FROM deliveries
            ORDER BY delivery_id
        """)
    except Exception as e:
        logging.error(f" No se pudo conectar a PostgreSQL para seed: {e}")
        return

    table = dynamodb_res.Table('deliveries_status')
    total = 0

    while True:
        rows = cur.fetchmany(batch_size)
        if not rows:
            break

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
                batch.put_item(Item={k: v for k, v in item.items() if v is not None})
        total += len(rows)
        logging.info(f"   deliveries_status: {total} registros cargados...")

    pg_conn.close()
    logging.info(f" deliveries_status: seed completo ({total} registros)")


# ──────────────────────────────────────────────────────────────
# 8. SCRIPT DE MIGRACIÓN (con endpoint real)
# ──────────────────────────────────────────────────────────────
def generar_script_migracion(rds_endpoint: str):
    """
    Genera migrate_to_rds.sh con el endpoint real de RDS.
    El script original tenía un placeholder 'xxxx' que nunca se reemplazaba.
    """
    logging.info(" Generando migrate_to_rds.sh...")

    script = f"""#!/bin/bash
# FleetLogix - Migración PostgreSQL local → RDS
# Generado automáticamente por A4-06_aws_setup.py el {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}

set -e  # Detener si cualquier comando falla

LOCAL_DB="{os.getenv('DB_NAME', 'fleetlogix')}"
LOCAL_USER="{os.getenv('DB_USER', 'postgres')}"
LOCAL_HOST="{os.getenv('DB_HOST', 'localhost')}"
RDS_ENDPOINT="{rds_endpoint}"
RDS_USER="{RDS_MASTER_USER}"
RDS_DB="fleetlogix"

echo "============================="
echo " FleetLogix - Migración RDS"
echo "============================="

echo "[1/4] Exportando base de datos local..."
pg_dump -h "$LOCAL_HOST" -U "$LOCAL_USER" -d "$LOCAL_DB" \\
    --no-owner --no-acl -F c -f fleetlogix_dump.dump
echo "  fleetlogix_dump.dump generado"

echo "[2/4] Creando base de datos en RDS..."
psql -h "$RDS_ENDPOINT" -U "$RDS_USER" -c "CREATE DATABASE $RDS_DB;" || \\
    echo "  Base de datos ya existe, continuando..."

echo "[3/4] Restaurando en RDS..."
pg_restore -h "$RDS_ENDPOINT" -U "$RDS_USER" -d "$RDS_DB" \\
    --no-owner --no-acl -F c fleetlogix_dump.dump

echo "[4/4] Verificando integridad referencial..."
psql -h "$RDS_ENDPOINT" -U "$RDS_USER" -d "$RDS_DB" -c "
SELECT
    (SELECT COUNT(*) FROM trips       WHERE vehicle_id NOT IN (SELECT vehicle_id FROM vehicles)) AS trips_sin_vehiculo,
    (SELECT COUNT(*) FROM trips       WHERE driver_id  NOT IN (SELECT driver_id  FROM drivers))  AS trips_sin_conductor,
    (SELECT COUNT(*) FROM deliveries  WHERE trip_id    NOT IN (SELECT trip_id    FROM trips))     AS deliveries_sin_trip,
    (SELECT COUNT(*) FROM maintenance WHERE vehicle_id NOT IN (SELECT vehicle_id FROM vehicles)) AS maint_sin_vehiculo;
"

echo " Migración completada. Actualiza las variables de entorno:"
echo "   DB_HOST=$RDS_ENDPOINT"
"""

    with open('migrate_to_rds.sh', 'w') as f:
        f.write(script)
    os.chmod('migrate_to_rds.sh', 0o755)
    logging.info(" migrate_to_rds.sh generado. Ejecutar con: bash migrate_to_rds.sh")


# ──────────────────────────────────────────────────────────────
# ORQUESTADOR PRINCIPAL
# ──────────────────────────────────────────────────────────────
def main():
    logging.info("FLEETLOGIX - Configuración AWS (Fase 4)")
    logging.info("=" * 50)

    # Validaciones previas
    if not AWS_ACCOUNT_ID:
        logging.error("AWS_ACCOUNT_ID no está definida en el .env. Abortando.")
        return
    if not RDS_MASTER_PASS:
        logging.error("RDS_MASTER_PASS no está definida en el .env. Abortando.")
        return

    # Paso 1: IAM (lo necesitan Lambda y los demás servicios)
    rol_arn = crear_rol_iam_lambda(AWS_ACCOUNT_ID)

    # Paso 2: SNS (lo necesitan las Lambdas de alerta)
    topic_arn = crear_sns_topic()

    # Paso 3: DynamoDB
    crear_tablas_dynamodb()

    # Paso 4: S3
    crear_s3_bucket()

    # Paso 5: RDS (puede tardar ~10 min)
    rds_endpoint = crear_rds_postgresql()

    # Paso 6: Backups
    if rds_endpoint:
        configurar_backups_automaticos()

    # Paso 7: Seed DynamoDB desde PostgreSQL local
    # (antes de migrar a RDS, para que las Lambdas ya tengan datos)
    seed_routes_waypoints()
    seed_deliveries_status()

    # Paso 8: Script de migración con endpoint real
    if rds_endpoint:
        generar_script_migracion(rds_endpoint)

    # Guardar configuración completa para los demás scripts
    config = {
        'aws_region':        AWS_REGION,
        'aws_account_id':    AWS_ACCOUNT_ID,
        'rds_instance_id':   RDS_INSTANCE_ID,
        'rds_endpoint':      rds_endpoint,
        's3_bucket':         S3_BUCKET_NAME,
        'sns_topic_arn':     topic_arn,
        'lambda_role_arn':   rol_arn,
        'dynamodb_tables':   [
            'deliveries_status', 'vehicle_tracking',
            'routes_waypoints',  'alerts_history'
        ],
        'generated_at': datetime.now().isoformat()
    }

    with open('aws_config.json', 'w') as f:
        json.dump(config, f, indent=2)
    logging.info(" aws_config.json guardado")

    logging.info("\n CONFIGURACIÓN COMPLETADA")
    logging.info("Próximos pasos:")
    logging.info(f"  1. Actualiza DB_HOST={rds_endpoint} en tu .env")
    logging.info("  2. Ejecuta: bash migrate_to_rds.sh")
    logging.info("  3. Despliega las Lambdas: python A4-lambda_functions.py --deploy")
    logging.info("  4. El ETL diario (A3-05) usará RDS como fuente cuando actualices DB_HOST")


if __name__ == "__main__":
    main()
