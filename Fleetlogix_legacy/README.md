# Fleetlogix_legacy — Registro de Evolución del Proyecto

> Esta carpeta contiene las versiones originales e incompletas de los archivos con los que se inició el proyecto FleetLogix. Se conservan como referencia histórica del proceso de desarrollo y para documentar las decisiones técnicas tomadas en cada fase.

---

## ¿Por qué existe esta carpeta?

El proyecto FleetLogix comenzó con un conjunto de archivos base que tenían secciones marcadas como `#TO DO#`, problemas de seguridad (credenciales en texto plano), bugs lógicos y funciones incompletas. En lugar de eliminar esos archivos, se conservan aquí para que cualquier colaborador pueda entender:

- Qué problemas tenían los archivos originales
- Qué decisiones se tomaron para resolverlos
- Por qué los archivos de producción tienen la estructura que tienen

---

## Índice de archivos legacy

| Archivo legacy | Archivo final | Estado original |
|---|---|---|
| `A1-01_data_generation_legacy.py` | `fase-1-data-generation/A1-01_data_generation.py` | Incompleto — 4 queries `#TO DO#`, bug en estados de entrega |
| `fleetlogix_db_schema.sql` | `fase-1-data-generation/fleetlogix_db_schema.sql` | Sin cambios — ya estaba correcto |
| `A2-03_optimization_indexes.sql` | `fase-2-sql-queries/A2-03_optimization_indexes.sql` | Sin cambios significativos |
| `A3-04_dimensional_model.sql` | `fase-3-data-warehouse/A3-04_dimensional_model.sql` | Sin cambios — modelo completo |
| `A3-05_etl_pipeline_legacy.py` | `fase-3-data-warehouse/A3-06_etl_pipeline.py` | Incompleto — 3 secciones `#TO DO#`, credenciales hardcodeadas, sin surrogate key lookup, sin mantenimiento de dimensiones |
| `A4-lambda_functions_legacy.py` | `fase-4-aws-serverless/A4-lambda_functions.py` | Incompleto — distancia incorrecta, SNS hardcodeado, faltaba Lambda 4 |
| `A4-06_aws_setup_legacy.py` | `fase-4-aws-serverless/A4-07_aws_setup.py` | Inseguro — contraseñas en código, permisos FullAccess, sin seed |

> **Archivos nuevos creados durante el proyecto** (no tienen versión legacy):
> - `fase-1-data-generation/verificacion_db_fleetlogix.sql` — creado para validar integridad
> - `fase-3-data-warehouse/A3-05_historical_load.py` — creado porque el ETL diario no podía cargar el histórico

---

## A1-01_data_generation_legacy.py → A1-01_data_generation.py

### Problemas encontrados y soluciones aplicadas

**1. Seguridad — credenciales en texto plano**
```python
# LEGACY (inseguro)
DB_CONFIG = {'password': 'mi_contraseña_123'}

# FINAL (seguro)
from dotenv import load_dotenv
DB_CONFIG = {'password': os.getenv('DB_PASSWORD')}
```

**2. `generate_vehicles()` — query de inserción vacía**

La inserción en la tabla `vehicles` estaba marcada `#TO DO#`. Se completó con todos los campos del esquema: `license_plate`, `vehicle_type`, `capacity_kg`, `fuel_type`, `acquisition_date`, `status`. Se eliminó también una variable `prob` que se declaraba pero nunca se usaba.

**3. `generate_deliveries()` — bug crítico en estados de entrega**

Este era el problema más grave del archivo original. La lógica solo procesaba viajes con estado `'completed'`, lo que hacía que **todas las entregas generadas tuviesen estado `'delivered'`** — un dataset poco realista que no permitía analizar fallos ni pendientes.

```python
# LEGACY — solo completed, todas las entregas quedan 'delivered'
cursor.execute("SELECT ... FROM trips WHERE status = 'completed'")
delivery_status = 'delivered'

# FINAL — incluye in_progress, genera estados realistas
# Viajes completed: pueden generar delivered (87%) o failed (13%)
# Viajes in_progress: generan pending o in_transit
```

La query de extracción de viajes también estaba marcada `#TO DO#`. Se completó incluyendo `t.trip_id`, `t.departure_datetime`, `t.arrival_datetime`, `t.total_weight_kg`, `r.origin_city`.

**4. `generate_maintenance()` — query de estadísticas vacía**

La consulta para obtener estadísticas de vehículos estaba marcada `#TO DO#`. Se completó incluyendo `vehicle_id`, `vehicle_type`, `COUNT(trip_id)`, `MIN(departure_datetime)`, `MAX(departure_datetime)`, con cláusula `HAVING COUNT(trip_id) > 0` para evitar procesar vehículos sin viajes.

Se añadió además manejo del caso `operation_days = 0` (cuando `first_trip == last_trip`) asignando un valor predeterminado de 30 días.

**5. `generate_summary_report()` — errores con valores NULL**

Se añadió `COALESCE` en las consultas de estadísticas para evitar que el reporte fallara cuando las consultas devolvían `NULL` en lugar de `0`.

**6. Manejo de errores**

```python
# LEGACY — excepción sin detalle
except Exception as e:
    print(f"Error: {e}")

# FINAL — stack trace completo para debugging
import traceback
except Exception as e:
    logging.error(f"Error: {e}")
    traceback.print_exc()
    if conn: conn.rollback()
```

**7. `_distribute_weight()` — división por cero**

Se añadió validación para retornar lista vacía cuando `num_packages = 0`, evitando `ZeroDivisionError` en la normalización de pesos. El resultado también se convirtió a `.tolist()` para compatibilidad de tipos.

### Resumen de cambios

| Área | Legacy | Final |
|---|---|---|
| Credenciales | Texto plano en código | Variables de entorno `.env` |
| `generate_vehicles` | `#TO DO#` (sin INSERT) | INSERT completo con 6 campos |
| `generate_deliveries` | Solo estado `delivered` | Estados realistas: `delivered`, `pending`, `in_transit`, `failed` |
| `generate_maintenance` | `#TO DO#` (sin query) | Query completa con HAVING |
| Manejo de errores | `print(e)` | `logging` + `traceback.print_exc()` |
| División por cero | Sin protección | Validación en `_distribute_weight` |
| Archivos generados | Ninguno | `data_generation.txt` + `generation_summary.json` |

---

## verificacion_db_fleetlogix.sql — Archivo nuevo (sin versión legacy)

Este script **no existía en los archivos originales** y fue creado durante el análisis inicial al detectar que no había ninguna forma de verificar la integridad de los datos después de ejecutar el script de generación.

### Qué verifica

| Sección | Propósito | Resultado esperado |
|---|---|---|
| 1. Conteo por tabla | Confirmar volúmenes generados | ~505.561 registros totales |
| 2. Muestra de datos | Inspección visual de estructura | 5 registros por tabla |
| 3. Integridad referencial | Detectar registros huérfanos | **0 en todas las columnas** |
| 4. Estadísticas de viajes | Verificar rangos y cobertura | 100.000 viajes, 186 vehículos, 385 conductores |
| 5. Estadísticas de entregas | Verificar distribución de estados | 400.001 entregas, 87.89% delivered |
| 6. Distribución de rutas | Verificar cobertura geográfica | 5 ciudades × 5 ciudades = 20 pares |
| 7. Mantenimiento por vehículo | Top 10 por frecuencia | ~29 mantenimientos c/u en el top |

### Cuándo ejecutarlo

1. **Después de `A1-01_data_generation.py`** — verificar carga inicial
2. **Después de `A3-05_historical_load.py`** — verificar datos en Snowflake
3. **Antes de iniciar el ETL diario** — confirmar que el origen es válido
4. **En auditorías periódicas** — detectar degradación de integridad

---

## A3-05_etl_pipeline_legacy.py → A3-06_etl_pipeline.py

El script ETL pasó por **tres etapas de evolución** antes de llegar a su versión final. Se documenta el proceso completo porque cada etapa resolvió una capa diferente de problemas.

### Etapa 1 — Problema de naming y `#TO DO#`

El archivo legacy se llamaba `A3-05_etl_pipeline_legacy.py`. Se renombró a `A3-06_etl_pipeline.py` para dejar el número `A3-05` libre para `A3-05_historical_load.py`, el script de carga histórica que debe ejecutarse **antes** que el ETL incremental.

**`extract_daily_data()` — query marcada como `#TO DO#`**

```python
# LEGACY
query = """
#TO DO#
"""

# FINAL — JOIN de 3 tablas con filtro de fecha
query = """
    SELECT d.delivery_id, d.tracking_number, d.customer_name, ...
    FROM deliveries d
    JOIN trips t ON d.trip_id = t.trip_id
    JOIN routes r ON t.route_id = r.route_id
    WHERE d.delivery_status = 'delivered'
      AND d.delivered_datetime >= CURRENT_DATE - INTERVAL '1 day'
      AND d.delivered_datetime < CURRENT_DATE
"""
```

**`_calculate_daily_totals()` — dos secciones `#TO DO#`**

```python
# LEGACY
cursor.execute("""#TO DO#""")
cursor.execute("""#TO DO#""", (self.batch_id,))

# FINAL — CREATE TABLE IF NOT EXISTS + INSERT con 6 KPIs:
# total_deliveries, total_revenue, total_fuel_liters,
# avg_delivery_time_minutes, on_time_deliveries, on_time_pct
```

**Bugs de variables de entorno**

```python
# LEGACY — POSTGRES_CONFIG no estaba definida; 'ANALYTICS' no es una env var
self.pg_conn = psycopg2.connect(**POSTGRES_CONFIG)
'schema': os.getenv('ANALYTICS')

# FINAL — nombres consistentes con el resto del proyecto
self.pg_conn = psycopg2.connect(**DB_CONFIG)
'schema': os.getenv('SF_SCHEMA')
```

---

### Etapa 2 — Surrogate key lookup real

El problema más crítico del archivo original no era sintáctico sino de modelo: `load_facts()` insertaba `vehicle_id`, `driver_id` y `route_id` (claves naturales del sistema operacional) directamente en las columnas `vehicle_key`, `driver_key` y `route_key` de `fact_deliveries`. Esas columnas deben contener las surrogate keys de cada dimensión, no las claves del origen.

```python
# LEGACY — inserta IDs operacionales como si fueran surrogate keys
fact_data.append((
    ...
    row['vehicle_id'],   # ← INCORRECTO: debería ser vehicle_key de dim_vehicle
    row['driver_id'],    # ← INCORRECTO: debería ser driver_key de dim_driver
    row['route_id'],     # ← INCORRECTO: debería ser route_key de dim_route
    1,                   # ← customer_key placeholder inventado
    ...
))

# FINAL — lookup de surrogate keys con una sola consulta por dimensión
def _get_dimension_key_maps(self) -> Dict[str, Dict]:
    cur.execute("SELECT vehicle_id, vehicle_key FROM dim_vehicle WHERE is_current = TRUE")
    key_maps['vehicle'] = {r[0]: r[1] for r in cur.fetchall()}
    # ídem para driver, route, customer
    return key_maps

vehicle_key  = key_maps['vehicle'].get(row.vehicle_id)
driver_key   = key_maps['driver'].get(row.driver_id)
route_key    = key_maps['route'].get(row.route_id)
customer_key = key_maps['customer'].get(row.customer_name)
```

El lookup se hace **una sola vez antes de iterar** sobre las filas, no una consulta por cada fila (que sería inviable a escala).

---

### Etapa 3 — Mantenimiento completo de dimensiones

La segunda iteración cargaba hechos con las claves correctas, pero si aparecía un `vehicle_id`, `driver_id` o `route_id` nuevo en el batch — un vehículo incorporado recientemente, un conductor nuevo, una ruta nueva — simplemente omitía todas las entregas asociadas. El ETL final resuelve esto en cuatro métodos nuevos:

**`_sync_dim_vehicle()` — SCD Type 2 + inserción de nuevos**

```python
# Detecta vehículos cuyo status o vehicle_type cambió en PostgreSQL
# → Cierra la versión anterior (valid_to = ayer, is_current = FALSE)
# → Inserta nueva versión con vehicle_key = MAX(vehicle_key) + 1

# Detecta vehículos que no existen en absoluto en dim_vehicle
# → Los inserta directamente como primera versión SCD2
new_vehicle_ids = [vid for vid in pg_vehicles if vid not in sf_vehicles]
```

**`_sync_dim_driver()` — SCD Type 2 + inserción de nuevos**

Mismo patrón que vehículos. Monitorea cambios en `status` y `license_expiry`. La `performance_category` se preserva durante el cierre/apertura SCD2 y se recalcula al final con datos reales del día.

**`_sync_dim_route()` — inserción de rutas nuevas**

```python
# Las rutas no usan SCD2 (la distancia Bogotá-Medellín no cambia)
# Solo detecta route_ids ausentes en Snowflake y los inserta
new_route_ids = [rid for rid in route_ids if rid not in existing_route_ids]
# difficulty_level y route_type derivados de distance_km
# (mismo criterio que A3-05_historical_load.py)
```

**`_sync_dim_customer()` — MERGE + actualización de contadores**

Además de insertar clientes nuevos, ahora suma las entregas del batch al `total_deliveries` acumulado del cliente y recalcula su `customer_category` (Premium/Regular/Ocasional).

**`update_driver_performance_category()` — recálculo post-carga**

Ejecutado después de cargar los hechos del día. Actualiza `performance_category` en `dim_driver` basándose en el porcentaje real de entregas `is_on_time` acumulado en `fact_deliveries`. Mismo criterio que `A3-05_historical_load.py`:

```python
CASE
    WHEN pct_on_time >= 90 THEN 'Alto'
    WHEN pct_on_time >= 70 THEN 'Medio'
    ELSE 'Bajo'
END
```

**Orden del orquestador `run_etl()`**

```
1.  extract_daily_data()              # datos del día anterior
2.  _transform_data()                 # métricas + validaciones
3.  _extend_dim_date()                # red de seguridad para fechas nuevas
4.  _sync_dim_vehicle()               # SCD2 + nuevos vehículos
5.  _sync_dim_driver()                # SCD2 + nuevos conductores
6.  _sync_dim_route()                 # rutas nuevas
7.  _sync_dim_customer()              # MERGE + actualizar contadores
8.  load_facts()                      # surrogate keys resueltas, sin omisiones
9.  update_driver_performance_category()
10. _calculate_daily_totals()
```

Los pasos 3-7 garantizan que cuando `load_facts()` ejecuta `_get_dimension_key_maps()`, **todos** los IDs del batch tienen su surrogate key en Snowflake. La advertencia de "entrega omitida" pasa de ser la regla a ser una verdadera excepción.

### Tabla comparativa final

| Característica | Legacy | A3-06 primera versión | A3-06 final |
|---|---|---|---|
| Credenciales | Hardcodeadas | Variables de entorno | Variables de entorno |
| `extract_daily_data` | `#TO DO#` | JOIN 3 tablas + filtro fecha | JOIN 3 tablas + filtro fecha |
| `_calculate_daily_totals` | `#TO DO#` | CREATE + INSERT 6 KPIs | CREATE + INSERT 6 KPIs |
| Surrogate key lookup | ❌ IDs directos | ❌ IDs directos | ✅ `_get_dimension_key_maps()` |
| `dim_vehicle` SCD2 | ❌ | ❌ | ✅ actualiza + inserta nuevos |
| `dim_driver` SCD2 | ⚠️ parcial | ⚠️ parcial | ✅ actualiza + inserta nuevos |
| `dim_route` nuevas | ❌ | ❌ | ✅ `_sync_dim_route()` |
| `dim_customer` | ✅ solo inserta | ✅ solo inserta | ✅ MERGE + actualiza contadores |
| Nuevos miembros dim | ❌ omite entregas | ❌ omite entregas | ✅ inserta y continúa |
| `performance_category` | ❌ | ❌ | ✅ recálculo post-carga |
| `daily_totals` | `#TO DO#` | ✅ | ✅ |

---

## A3-05_historical_load.py — Archivo nuevo (sin versión legacy)

Este script **no existía** y fue necesario crearlo porque `A3-06_etl_pipeline.py` solo procesa datos del día anterior. Sin un mecanismo de carga histórica, el Data Warehouse de Snowflake arrancaría vacío y el ETL incremental nunca podría construir sobre una base histórica.

### Por qué es un script separado y no una función dentro del ETL

| Criterio | ETL diario (A3-06) | Carga histórica (A3-05) |
|---|---|---|
| Frecuencia de ejecución | Cada noche (02:00 UTC) | Una sola vez |
| Volumen por ejecución | ~1 día de datos | ~2 años (~400k entregas) |
| Riesgo de duplicar datos | Bajo (filtro por fecha) | Alto (requiere guardia `--force`) |
| Paginación necesaria | No | Sí (lotes de 10.000 filas) |
| Seed de dimensiones | No (ya existen) | Sí (las crea desde cero) |

### Orden estricto de carga (respeta FKs del modelo estrella)

```
1. dim_date      → rango histórico + 1 año futuro
2. dim_time      → 24 franjas horarias (time_key = hora × 100)
3. dim_vehicle   → SCD Type 2, is_current = TRUE
4. dim_driver    → SCD Type 2, performance_category = 'Medio' (provisional)
5. dim_route     → sin historial, route_key = route_id
6. dim_customer  → derivados de entregas, clasificados Premium/Regular/Ocasional
7. fact_deliveries → lotes de 10.000 filas, con lookup de surrogate keys
8. UPDATE dim_driver.performance_category con % on-time real de los hechos
```

### Decisión técnica clave: `deliveries_per_trip` pre-calculado

Un viaje con 4 entregas podría quedar partido entre dos lotes de 10.000 filas, haciendo que cada lote calculara solo 2 entregas para ese viaje en lugar de 4. La solución fue calcular el conteo de entregas por viaje **una sola vez antes de iniciar la paginación**, no dentro de cada lote.

```python
# Se calcula UNA VEZ sobre toda la tabla (~100k filas, trivial)
deliveries_per_trip = self._get_deliveries_per_trip()

# Cada lote lo usa como diccionario de consulta constante
df['deliveries_in_trip'] = df['trip_id'].map(deliveries_per_trip)
```

---

## A4-lambda_functions_legacy.py → A4-lambda_functions.py

### Problemas encontrados y soluciones

**1. Distancia calculada con aproximación incorrecta**

```python
# LEGACY — error acumulado de hasta 15% en rutas largas
distance_km = ((lat_diff**2 + lon_diff**2)**0.5) * 111

# FINAL — fórmula de Haversine, error < 0.5%
def _haversine_km(lat1, lon1, lat2, lon2):
    R = 6371.0
    φ1, φ2 = math.radians(lat1), math.radians(lat2)
    dφ = math.radians(lat2 - lat1)
    dλ = math.radians(lon2 - lon1)
    a = math.sin(dφ/2)**2 + math.cos(φ1)*math.cos(φ2)*math.sin(dλ/2)**2
    return R * 2 * math.asin(math.sqrt(a))
```

En la ruta Bogotá→Cartagena (~1.016 km), la aproximación lineal daba ~940 km — 76 km de error. Haversine da 1.016 km con <5 km de margen.

**2. SNS TopicArn hardcodeado con account ID falso**

```python
# LEGACY — account ID inventado, fallaría en producción
sns.publish(TopicArn='arn:aws:sns:us-east-1:123456789012:fleetlogix-alerts', ...)

# FINAL — leído desde variable de entorno, inyectado al desplegar
SNS_TOPIC_ARN = os.environ.get('SNS_TOPIC_ARN')
```

**3. Sin TTL en DynamoDB — crecimiento ilimitado**

```python
# LEGACY — item sin TTL, se acumula indefinidamente
table.put_item(Item={'vehicle_id': vehicle_id, ...})

# FINAL — TTL de 30 días en vehicle_tracking y alerts_history
def _ttl_epoch(days=30):
    return int((datetime.utcnow() + timedelta(days=days)).timestamp())

table.put_item(Item={'vehicle_id': vehicle_id, ..., 'ttl': _ttl_epoch()})
```

**4. Sin sincronización entre PostgreSQL y DynamoDB**

El archivo original no tenía ningún mecanismo para mantener `deliveries_status` actualizado con los datos de la base transaccional. Se creó `lambda_sincronizar_dynamodb` como **cuarta función Lambda**, con trigger EventBridge a las 01:30 UTC (30 minutos antes del ETL de Snowflake).

**5. Sin sistema de despliegue — cada función tenía que subirse manualmente**

```bash
# LEGACY — subida manual en la consola AWS

# FINAL — despliegue automatizado
python A4-lambda_functions.py --deploy
# Empaqueta el archivo en ZIP, crea o actualiza las 4 funciones,
# inyecta variables de entorno, lee rol IAM y SNS ARN de aws_config.json
```

**6. Formato de respuesta inconsistente entre funciones**

Se creó el helper `_respuesta(status_code, body)` que estandariza el formato de salida para API Gateway con `Content-Type: application/json` y serialización `default=str`.

### Comparativa de las 3 funciones originales vs las 4 finales

| | Legacy | Final |
|---|---|---|
| λ1 VerificarEntrega | Básica, sin logging | Validación `delivery_id` como string, campos adicionales en respuesta |
| λ2 CalcularETA | Distancia ~111 km/grado | Haversine real + TTL 30 días en DynamoDB |
| λ3 AlertaDesvío | SNS hardcodeado, sin TTL | SNS desde env var, TTL 30 días, manejo de ruta sin waypoints |
| λ4 SincronizarDynamoDB | **No existía** | Nueva — RDS → DynamoDB diario a 01:30 UTC |

---

## A4-06_aws_setup_legacy.py → A4-07_aws_setup.py

### Problemas de seguridad críticos en el original

```python
# LEGACY — contraseña en texto plano en el código
MasterUserPassword='FleetLogix2024!'

# LEGACY — RDS expuesto a internet
PubliclyAccessible=True

# LEGACY — sin cifrado en reposo
# (StorageEncrypted no configurado)

# LEGACY — permisos excesivos
iam.attach_role_policy(PolicyArn='arn:aws:iam::aws:policy/AmazonDynamoDBFullAccess')
iam.attach_role_policy(PolicyArn='arn:aws:iam::aws:policy/AmazonS3FullAccess')
iam.attach_role_policy(PolicyArn='arn:aws:iam::aws:policy/AmazonSNSFullAccess')
```

```python
# FINAL — todo desde variables de entorno
MasterUserPassword=os.getenv('RDS_MASTER_PASS')

# FINAL — RDS solo accesible desde VPC
PubliclyAccessible=False
StorageEncrypted=True

# FINAL — política inline con mínimo privilegio
# DynamoDB: solo las 4 tablas del proyecto
# S3: solo el bucket fleetlogix-data
# SNS: solo el topic fleetlogix-alerts
# RDS: solo DescribeDBInstances
```

### Orden de ejecución incorrecto en el original

```python
# LEGACY — RDS antes que IAM (las Lambdas necesitan el rol para conectarse a RDS)
crear_rds_postgresql()     # ← primero
crear_tablas_dynamodb()
crear_s3_bucket()
crear_rol_iam_lambda()     # ← último (demasiado tarde)

# FINAL — orden correcto con dependencias respetadas
crear_rol_iam_lambda()     # 1. IAM primero (todos los demás lo necesitan)
crear_sns_topic()          # 2. SNS (lo necesitan las Lambdas)
crear_tablas_dynamodb()    # 3. DynamoDB
crear_s3_bucket()          # 4. S3
crear_rds_postgresql()     # 5. RDS (puede tardar ~10 min)
configurar_backups()       # 6. Backups (RDS debe estar disponible)
seed_routes_waypoints()    # 7. Seed desde PostgreSQL
seed_deliveries_status()   # 8. Seed desde PostgreSQL
generar_script_migracion() # 9. Script con endpoint REAL
```

### Funcionalidades completamente nuevas

| Función | Por qué se necesitaba |
|---|---|
| `crear_sns_topic()` | El original nunca creaba el topic SNS que `lambda_alerta_desvio` necesita para publicar. Sin esta función, la Lambda fallaba siempre |
| `seed_routes_waypoints()` | Sin waypoints en DynamoDB, `lambda_alerta_desvio` retornaba 404 en cada llamada |
| `seed_deliveries_status()` | Las apps móviles no podían ver estado de entregas hasta sincronización manual |
| `generar_script_migracion()` | El original generaba `migrate_to_rds.sh` con `xxxx` como endpoint, unusable |
| `_interpolar_waypoints()` | Helper para calcular waypoints entre coordenadas de ciudades |

### Script de migración antes/después

```bash
# LEGACY — placeholder no reemplazado
RDS_ENDPOINT="fleetlogix-db.xxxx.us-east-1.rds.amazonaws.com"  # ← inútil

# FINAL — endpoint real extraído de AWS después de la creación
RDS_ENDPOINT="fleetlogix-db.abc123xyz.us-east-1.rds.amazonaws.com"
# + set -e (detener en errores)
# + verificación de integridad referencial al final
# + timestamp de generación del script
```

---

## Resumen global del proceso de evolución

```
ARCHIVOS LEGACY (punto de partida)          ARCHIVOS FINALES (producción)
─────────────────────────────────           ─────────────────────────────────────────────────
A1-01_data_generation_legacy.py      →      fase-1-data-generation/A1-01_data_generation.py
                                     →      fase-1-data-generation/verificacion_db_fleetlogix.sql  [NUEVO]
A2-03_optimization_indexes.sql       →      fase-2-sql-queries/A2-03_optimization_indexes.sql
                                     →      fase-2-sql-queries/A2-02_queries_analysis.sql          [NUEVO]
A3-04_dimensional_model.sql          →      fase-3-data-warehouse/A3-04_dimensional_model.sql
                                     →      fase-3-data-warehouse/A3-05_historical_load.py         [NUEVO]
A3-05_etl_pipeline_legacy.py         →      fase-3-data-warehouse/A3-06_etl_pipeline.py           [3 etapas]
A4-06_aws_setup_legacy.py            →      fase-4-aws-serverless/A4-07_aws_setup.py
A4-lambda_functions_legacy.py        →      fase-4-aws-serverless/A4-lambda_functions.py
```

> **Nota sobre A3-06_etl_pipeline.py:** Es el único archivo que evolucionó en tres etapas documentadas en este README. El legacy tenía `#TO DO#` y credenciales hardcodeadas; la primera versión completó esas secciones; la versión final añadió surrogate key lookup, SCD Type 2 completo e inserción de nuevos miembros en todas las dimensiones.

### Patrón común en todas las transformaciones

Todos los archivos legacy compartían los mismos tipos de problemas, resueltos de forma consistente en las versiones finales:

| Problema | Solución aplicada |
|---|---|
| Credenciales hardcodeadas | `python-dotenv` + `.env` en todos los scripts |
| `#TO DO#` sin implementar | Completado con lógica de negocio real |
| `print()` para mensajes | `logging` con archivo + consola |
| Sin manejo de errores | `try/except` con `traceback` o rollback |
| Orden de operaciones incorrecto | Refactorizado respetando dependencias |
| Permisos excesivos (FullAccess) | Políticas de mínimo privilegio |
| Sin validación de datos de entrada | Validaciones con mensajes de error claros |
