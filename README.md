# FleetLogix Analytics Platform

> Modernización completa de infraestructura de datos para una empresa de transporte y logística: desde datos sintéticos en PostgreSQL hasta un Data Warehouse en Snowflake y arquitectura serverless en AWS.

[![Python](https://img.shields.io/badge/Python-3.12-3776AB?style=flat&logo=python&logoColor=white)](https://www.python.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-336791?style=flat&logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Snowflake](https://img.shields.io/badge/Snowflake-DW-29B5E8?style=flat&logo=snowflake&logoColor=white)](https://www.snowflake.com/)
[![AWS](https://img.shields.io/badge/AWS-Cloud-FF9900?style=flat&logo=amazon-aws&logoColor=white)](https://aws.amazon.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

---

## Índice

- [Contexto del proyecto](#contexto-del-proyecto)
- [Arquitectura general](#arquitectura-general)
- [Estructura del repositorio](#estructura-del-repositorio)
- [Fases del proyecto](#fases-del-proyecto)
  - [Fase 1 — Generación de datos sintéticos](#fase-1--generación-de-datos-sintéticos)
  - [Fase 2 — Análisis SQL y optimización](#fase-2--análisis-sql-y-optimización)
  - [Fase 3 — Data Warehouse en Snowflake](#fase-3--data-warehouse-en-snowflake)
  - [Fase 4 — Arquitectura serverless en AWS](#fase-4--arquitectura-serverless-en-aws)
- [Requisitos previos](#requisitos-previos)
- [Instalación y configuración](#instalación-y-configuración)
- [Variables de entorno](#variables-de-entorno)
- [Guía de ejecución](#guía-de-ejecución)
- [Modelo de datos](#modelo-de-datos)
- [Pipeline ETL](#pipeline-etl)
- [Tecnologías utilizadas](#tecnologías-utilizadas)

---

## Contexto del proyecto

**FleetLogix** es una empresa de transporte y logística que opera una flota de **200 vehículos** realizando entregas de última milla en **5 ciudades principales** de Colombia (Bogotá, Medellín, Cali, Barranquilla y Cartagena).

La empresa operaba con sistemas legacy y hojas de cálculo. Este proyecto moderniza su infraestructura de datos de extremo a extremo:

- Base de datos relacional PostgreSQL con **505.561 registros sintéticos**
- **13 queries SQL** para resolver problemas operativos reales con análisis de planes de ejecución
- **Data Warehouse** en Snowflake con modelo estrella y pipeline ETL automatizado
- **Arquitectura serverless** en AWS con 4 funciones Lambda, DynamoDB, RDS, S3 y SNS

---

## Arquitectura general

![Arquitectura AWS FleetLogix](images/fleetlogix_aws_architecture.png)

El pipeline completo fluye a través de 6 capas:

```
Apps móviles / GPS / EventBridge / API Gateway
           ↓
    AWS Lambda (4 funciones)
           ↓
  DynamoDB (estado en tiempo real)
           ↓
  RDS PostgreSQL + S3 + IAM (almacenamiento persistente)
           ↓
  ETL diario (A3-06) + Carga histórica (A3-05)
           ↓
  Snowflake Data Warehouse — FLEETLOGIX_DW
```

---

## Estructura del repositorio

```
fleetlogix-analytics-platform/
│
├── images/
│   ├── fleetlogix_aws_architecture.png   # Diagrama de arquitectura AWS
│   ├── postgres_FleetLogix_diagrama_ER.png
│   ├── SF_catalog.png                    # Capturas Snowflake — setup
│   ├── SF_Database_Explorer.png
│   ├── SF_home.png
│   ├── SF_home_catalog.png
│   ├── SF_paso_1_projects.png
│   ├── SF_paso_2_workspaces.png
│   ├── SF_paso_3_add_new.png
│   ├── SF_paso_4_sql_file.png
│   └── SF_paso_5_seleccionar_run_all.png
│
├── fase-1-data-generation/
│   ├── fleetlogix_db_schema.sql          # Esquema relacional (6 tablas)
│   ├── A1-01_data_generation.py          # Generación de 505k registros
│   ├── verificacion_db_fleetlogix.sql    # Validación de integridad
│   ├── data_generation.txt               # Resumen generado automáticamente
│   └── generation_summary.json           # Métricas de generación (JSON)
│
├── fase-2-sql-queries/
│   ├── README.md                         # analisis de queries 
│   ├── A2-02_queries_analysis.sql        # 13 queries con EXPLAIN ANALYZE
│   └── A2-03_optimization_indexes.sql    # 5 índices de optimización
│
├── fase-3-data-warehouse/
│   ├── A3-04_dimensional_model.sql       # Modelo estrella en Snowflake
│   ├── A3-05_historical_load.py          # Carga histórica completa (full load)
│   ├── A3-06_etl_pipeline.py             # ETL incremental diario (02:00 UTC)
│   ├── verificacion_db_fleetlogix_SF.sql # Validación en Snowflake
│   ├── historical_load.log               # Log generado por A3-05
│   └── etl_pipeline.log                  # Log generado por A3-06
│
├── fase-4-aws-serverless/
│   ├── A4-07_aws_setup.py                # Provisionamiento de servicios AWS
│   └── A4-lambda_functions.py            # 4 funciones Lambda
│
├── Fleetlogix_legacy/                    # Versiones originales sin completar
│   ├── A1-01_data_generation_legacy.py
│   ├── A2-03_optimization_indexes.sql
│   ├── A3-04_dimensional_model.sql
│   ├── A3-05_etl_pipeline_legacy.py
│   ├── A4-lambda_functions_legacy.py
│   ├── README.md                         # 
│   └── fleetlogix_db_schema.sql
│
├── .env.example                          # Plantilla de variables de entorno
├── requirements.txt                      # Dependencias Python
└── README.md
```

> **Nota:** Los archivos `*.log`, `.env` y `venv/` están excluidos del repositorio mediante `.gitignore`.

---

## Fases del proyecto

### Fase 1 — Generación de datos sintéticos

**Objetivo:** Poblar la base de datos relacional con más de 500.000 registros sintéticos coherentes y con integridad referencial completa.

**Archivos clave:**
- `fase-1-data-generation/fleetlogix_db_schema.sql` — crea las 6 tablas con sus relaciones y 3 índices base
- `fase-1-data-generation/A1-01_data_generation.py` — genera y carga todos los datos
- `fase-1-data-generation/verificacion_db_fleetlogix.sql` — valida integridad tras la carga

**Datos generados:**

| Tabla | Registros | Descripción |
|---|---|---|
| `vehicles` | 200 | 4 tipos: Camión Grande, Camión Mediano, Van, Motocicleta |
| `drivers` | 400 | Conductores con licencias válidas y fechas coherentes |
| `routes` | 50 | Rutas entre 5 ciudades principales |
| `trips` | 100.000 | 2 años de operación histórica (jun 2024 – may 2026) |
| `deliveries` | 400.001 | 2–6 entregas por viaje (distribución centrada en 4) |
| `maintenance` | 4.912 | 6 tipos de mantenimiento, cada ~20 viajes |

**Resultados de validación:**

```
✔ Integridad referencial: 0 registros huérfanos en todas las tablas
✔ Consistencia temporal: arrival_datetime > departure_datetime en todos los viajes
✔ 186 vehículos utilizados · 385 conductores activos · 48 rutas usadas
✔ Peso promedio por viaje: 1.560 kg · Consumo promedio: 65.9 L
```

**Mejoras sobre la versión legacy:**
- Credenciales mediante `python-dotenv` (sin contraseñas en código)
- Todas las queries `#TO DO#` completadas
- Estados de entrega realistas: `delivered`, `pending`, `in_transit`, `failed`
- Manejo robusto de errores con `traceback` completo
- Generación automática de `data_generation.txt` y `generation_summary.json`

---

### Fase 2 — Análisis SQL y optimización

**Objetivo:** Transformar los datos en información operativa mediante 13 queries organizadas por complejidad, analizar planes de ejecución y medir mejoras de performance con índices.

**Archivos clave:**
- `fase-2-sql-queries/A2-02_queries_analysis.sql` — 13 queries con `EXPLAIN ANALYZE`
- `fase-2-sql-queries/A2-03_optimization_indexes.sql` — 5 índices de optimización

**Queries por nivel de complejidad:**

| Nivel | Cantidad | Ejemplos |
|---|---|---|
| **Básicas** | 3 | Composición de flota, licencias próximas a vencer, distribución de estados |
| **Intermedias** | 5 | Eficiencia por conductor, rendimiento de rutas, análisis de costos |
| **Complejas** | 5 | CTEs, Window Functions (RANK, LAG, LEAD), subconsultas correlacionadas |

**Resultados destacados:**

```sql
-- Composición de la flota
Camión Mediano   57 vehículos  (28.5%)
Motocicleta      51 vehículos  (25.5%)
Camión Grande    49 vehículos  (24.5%)
Van              43 vehículos  (21.5%)

-- Estado de entregas
delivered   351.576  (87.89%)
pending      24.295   (6.07%)
failed       24.130   (6.03%)
```

**Índices creados y justificación:**

| Índice | Tabla | Mejora |
|---|---|---|
| `idx_trips_composite_joins` | `trips` | JOINs frecuentes en queries 4–11 |
| `idx_deliveries_scheduled_datetime` | `deliveries` | Análisis temporal (queries 8, 12) |
| `idx_maintenance_vehicle_cost` | `maintenance` | Consultas de costo por vehículo |
| `idx_drivers_status_license` | `drivers` | Filtrado de conductores activos |
| `idx_routes_metrics` | `routes` | Métricas de eficiencia por ruta |

---

### Fase 3 — Data Warehouse en Snowflake

**Objetivo:** Diseñar e implementar un modelo estrella en Snowflake y construir un pipeline ETL automatizado que mantenga el DW actualizado diariamente.

**Archivos clave:**
- `fase-3-data-warehouse/A3-04_dimensional_model.sql` — modelo estrella completo en Snowflake
- `fase-3-data-warehouse/A3-05_historical_load.py` — carga inicial completa (ejecutar una sola vez)
- `fase-3-data-warehouse/A3-06_etl_pipeline.py` — ETL incremental diario (programado a las 02:00 UTC)
- `fase-3-data-warehouse/verificacion_db_fleetlogix_SF.sql` — validación en Snowflake

**Modelo estrella:**

```
                    dim_date ──────────────────────┐
                    dim_time ──────────────────┐   │
                 dim_vehicle ──────────────┐   │   │
                  dim_driver ──────────┐   │   │   │
                   dim_route ──────┐   │   │   │   │
                dim_customer ──┐   │   │   │   │   │
                               ↓   ↓   ↓   ↓   ↓   ↓
                          ┌─────────────────────────┐
                          │      fact_deliveries     │
                          │   (~400k entregas)       │
                          │   Métricas: tiempo,      │
                          │   distancia, combustible,│
                          │   ingresos, KPIs         │
                          └─────────────────────────┘
```

**Configuración de Snowflake:**

```
Warehouse : FLEETLOGIX_WH  (XSMALL, auto-suspend 60s)
Database  : FLEETLOGIX_DW
Schema    : ANALYTICS
Time Travel: 30 días en todas las tablas
```

**Vistas seguras por rol:**

| Vista | Rol | Acceso |
|---|---|---|
| `v_sales_deliveries` | `SALES_ANALYST` | Datos de clientes (excluye Gobierno) |
| `v_operations_deliveries` | `OPERATIONS_ANALYST` | Vista completa operacional |

**Pipeline ETL — orden de ejecución:**

```
A3-05 (una sola vez):
  1. dim_date    → calendario completo del rango histórico + 1 año futuro
  2. dim_time    → 24 franjas horarias
  3. dim_vehicle → snapshot SCD Type 2 (is_current = TRUE)
  4. dim_driver  → snapshot SCD Type 2 + performance_category
  5. dim_route   → rutas con difficulty_level y route_type
  6. dim_customer → clientes derivados de entregas
  7. fact_deliveries → carga paginada en lotes de 10.000 filas
  8. update performance_category con datos reales

A3-06 (diario a las 02:00 UTC):
  → Extrae entregas del día anterior de PostgreSQL
  → Transforma (Haversine, métricas, validaciones)
  → Actualiza dimensiones SCD Type 2
  → Carga en fact_deliveries
  → Recalcula daily_totals
```

**Setup en Snowflake (paso a paso):**

1. **Projects** — Home → Projects  
   ![Paso 1: Projects](/images/SF_paso_1_projects.png)

2. **Workspaces** — Projects → Workspaces  
   ![Paso 2: Workspaces](/images/SF_paso_2_workspaces.png)

3. **Add new** — Add new  
   ![Paso 3: Add new](/images/SF_paso_3_add_new.png)

4. **SQL file** — SQL file  
   ![Paso 4: SQL file](/images/SF_paso_4_sql_file.png)

5. **Pegar script en el editor** — 
   - Abre el archivo `A3-04_dimensional_model.sql` en tu editor de texto
   - Selecciona y copia **todo** su contenido (Ctrl+A → Ctrl+C)
   - Pega el contenido en el editor SQL de Snowflake que creaste en el paso anterior
   - Verifica que no haya errores de copiado (debe verse exactamente igual)

6. **Ejecutar todo** — Una vez pegado el script, haz clic en `Run All` para ejecutarlo  
   ![Paso 6: Run all](/images/SF_paso_6_seleccionar_run_all.png)

---

### Fase 4 — Arquitectura serverless en AWS

**Objetivo:** Desplegar una arquitectura cloud que permita procesar datos de la flota en tiempo real mediante funciones Lambda, DynamoDB y API Gateway.

> **Diagrama de referencia:** Consulta el [diagrama de arquitectura general](#arquitectura-general) al inicio del documento para visualizar cómo encaja esta fase en el pipeline completo.

**Archivos clave:**
- `fase-4-aws-serverless/A4-07_aws_setup.py` — provisiona todos los servicios AWS en el orden correcto
- `fase-4-aws-serverless/A4-lambda_functions.py` — 4 funciones Lambda + función de despliegue automático

**Servicios AWS aprovisionados:**

```
IAM  →  SNS  →  DynamoDB  →  S3  →  RDS  →  Backups  →  Seed DynamoDB
```

**Funciones Lambda:**

| Función | Trigger | Timeout | Descripción |
|---|---|---|---|
| `λ1 VerificarEntrega` | API Gateway POST | 10 s | Consulta estado de entrega en DynamoDB |
| `λ2 CalcularETA` | EventBridge cada 5 min | 15 s | Calcula ETA con fórmula Haversine real |
| `λ3 AlertaDesvío` | GPS stream | 15 s | Detecta desvíos > 5 km y publica en SNS |
| `λ4 SincronizarDynamoDB` | EventBridge 01:30 UTC | 300 s | Sincroniza RDS → DynamoDB antes del ETL |

**Tablas DynamoDB:**

| Tabla | Descripción | TTL |
|---|---|---|
| `deliveries_status` | Estado en tiempo real de entregas | — |
| `vehicle_tracking` | ETA y posición GPS de vehículos | 30 días |
| `routes_waypoints` | Waypoints interpolados de cada ruta | — |
| `alerts_history` | Historial de alertas de desvío | 30 días |

**Flujo nocturno coordinado:**

```
01:30 UTC  →  λ4 sincroniza RDS → DynamoDB
02:00 UTC  →  ETL diario A3-06: PostgreSQL → Snowflake
```

**Prácticas de seguridad implementadas:**
- Credenciales exclusivamente en variables de entorno (`.env`)
- RDS con `PubliclyAccessible=False` (acceso solo desde VPC)
- Cifrado en reposo (`StorageEncrypted=True`)
- Política IAM de mínimo privilegio (no `FullAccess`)
- S3 con bloqueo de acceso público
- TTL automático en DynamoDB para purga de datos históricos

---

## Requisitos previos

- Python 3.12+
- PostgreSQL 15 (local o AWS RDS)
- Cuenta Snowflake con permisos `ACCOUNTADMIN`
- Cuenta AWS con permisos para crear IAM, RDS, S3, DynamoDB, Lambda, SNS
- DBeaver (opcional, para visualizar la base de datos)

---

## Instalación y configuración

```bash
# 1. Clonar el repositorio
git clone https://github.com/eremohn/fleetlogix-analytics-platform.git
cd fleetlogix-analytics-platform

# 2. Crear y activar entorno virtual
python -m venv venv
source venv/bin/activate          # Linux / macOS
source venv/Scripts/activate      # Windows

# 3. Instalar dependencias
pip install -r requirements.txt

# 4. Configurar variables de entorno
cp .env.example .env
# Editar .env con tus credenciales (ver sección siguiente)
```

---

## Variables de entorno

Copiar `.env.example` a `.env` y completar:

```env
# PostgreSQL local
DB_HOST=localhost
DB_PORT=5432
DB_NAME=FleetLogix
DB_USER=tu_usuario
DB_PASSWORD=tu_contraseña

# Snowflake
SF_ACCOUNT=orgname-accountname
SF_USER=tu_usuario_snowflake
SF_PASSWORD=tu_contraseña_snowflake
SF_ROLE=tu_role
SF_WAREHOUSE=FLEETLOGIX_WH
SF_DATABASE=FLEETLOGIX_DW
SF_SCHEMA=ANALYTICS

# AWS (completar antes de ejecutar fase 4)
AWS_ACCESS_KEY_ID=...
AWS_SECRET_ACCESS_KEY=...
AWS_REGION=us-east-1
AWS_ACCOUNT_ID=123456789012
RDS_INSTANCE_ID=fleetlogix-db
RDS_MASTER_USER=fleetlogix_admin
RDS_MASTER_PASS=...
S3_BUCKET_NAME=fleetlogix-data-123456789012

# Completar DESPUÉS de ejecutar A4-07_aws_setup.py
RDS_ENDPOINT=pendiente_ejecutar_aws_setup
SNS_TOPIC_ARN=pendiente_ejecutar_aws_setup
```

> ⚠️ **Nunca subir el archivo `.env` al repositorio.** Solo `.env.example`.

---

## Guía de ejecución

### Fase 1 — Base de datos y datos sintéticos

```bash
cd fase-1-data-generation

# 1. Crear tablas en PostgreSQL (ejecutar en DBeaver o psql)
psql -U tu_usuario -d FleetLogix -f fleetlogix_db_schema.sql

# 2. Generar y cargar 505k registros (~5-10 min)
python A1-01_data_generation.py

# 3. Verificar integridad (ejecutar en DBeaver o psql)
psql -U tu_usuario -d FleetLogix -f verificacion_db_fleetlogix.sql
```

### Fase 2 — Análisis SQL

```bash
# Ejecutar en DBeaver o psql (requiere la BD poblada de la fase 1)
psql -U tu_usuario -d FleetLogix -f fase-2-sql-queries/A2-02_queries_analysis.sql
psql -U tu_usuario -d FleetLogix -f fase-2-sql-queries/A2-03_optimization_indexes.sql
```

### Fase 3 — Snowflake

```bash
# 1. Crear el modelo en Snowflake (pegar y ejecutar en la UI de Snowflake)
#    Ver capturas en images/SF_paso_*.png

# 2. Carga histórica completa (ejecutar UNA SOLA VEZ, ~15-30 min)
cd fase-3-data-warehouse
python A3-05_historical_load.py

# 3. Verificar en Snowflake
#    Pegar y ejecutar verificacion_db_fleetlogix_SF.sql en Snowflake

# 4. ETL diario (se programa automáticamente a las 02:00 UTC)
python A3-06_etl_pipeline.py
```

### Fase 4 — AWS

```bash
cd fase-4-aws-serverless

# 1. Provisionar todos los servicios AWS (~10-15 min por RDS)
python A4-07_aws_setup.py

# 2. Actualizar RDS_ENDPOINT y SNS_TOPIC_ARN en .env con los valores de aws_config.json

# 3. Migrar datos a RDS
bash migrate_to_rds.sh

# 4. Desplegar las 4 funciones Lambda
python A4-lambda_functions.py --deploy
```

---

## Modelo de datos

![Diagrama ER PostgreSQL](images/postgres_FleetLogix_diagrama_ER.png)

**Modelo relacional (PostgreSQL):**

```
vehicles ──< trips >── drivers
              │
              └── routes

trips ──< deliveries

vehicles ──< maintenance
```

**Modelo dimensional (Snowflake — estrella):**

```
dim_date, dim_time, dim_vehicle, dim_driver, dim_route, dim_customer
                              ↓
                       fact_deliveries
                    (400k filas · 24 métricas)
```

---

## Pipeline ETL

El pipeline ETL opera en dos modos complementarios:

```
─── CARGA INICIAL (A3-05 · una sola vez) ───────────────────────────────────
PostgreSQL  →  dim_date · dim_time · dim_vehicle · dim_driver
            →  dim_route · dim_customer · fact_deliveries (paginado 10k)
            →  UPDATE performance_category con datos reales

─── ETL INCREMENTAL DIARIO (A3-06 · 02:00 UTC) ─────────────────────────────
PostgreSQL  ──→  1. Extracción: entregas del día anterior (JOIN 3 tablas)
                 2. Transformación: métricas + validaciones de calidad
                 3. dim_date:     extensión si hay fechas nuevas
                 4. dim_vehicle:  SCD2 (detecta cambios) + inserta nuevos
                 5. dim_driver:   SCD2 (detecta cambios) + inserta nuevos
                 6. dim_route:    inserta rutas nuevas
                 7. dim_customer: MERGE nuevos + actualiza contadores
                 8. fact_deliveries: carga con surrogate keys resueltas
                 9. performance_category: recálculo post-carga
                10. daily_totals: resumen del batch para reportes rápidos
            ──→  Snowflake DW
```

**Responsabilidad por dimensión:**

| Dimensión | A3-05 historical_load | A3-06 etl_pipeline |
|---|---|---|
| `dim_date` | Carga inicial completa | Extiende si hay fechas nuevas |
| `dim_time` | Carga inicial (estática) | No toca |
| `dim_vehicle` | Snapshot inicial SCD2 | SCD2 + inserta vehículos nuevos |
| `dim_driver` | Snapshot inicial SCD2 | SCD2 + inserta conductores nuevos + recalcula `performance_category` |
| `dim_route` | Carga inicial | Inserta rutas nuevas |
| `dim_customer` | Carga inicial completa | MERGE nuevos + actualiza `total_deliveries` y categoría |
| `fact_deliveries` | Full load paginado | Incremental con surrogate keys |
| `daily_totals` | No crea | INSERT por batch |

**Flujo nocturno coordinado con AWS:**

```
01:30 UTC  →  λ4 sincroniza RDS → DynamoDB (estado en tiempo real)
02:00 UTC  →  A3-06 ETL diario: PostgreSQL → Snowflake DW
```

**Métricas calculadas en cada entrega:**

| Métrica | Fórmula |
|---|---|
| `delivery_time_minutes` | `(delivered - scheduled) / 60` |
| `delay_minutes` | `max(0, delivery_time_minutes)` |
| `is_on_time` | `delay_minutes ≤ 30` |
| `fuel_efficiency_km_per_liter` | `distance_km / fuel_consumed_liters` |
| `deliveries_per_hour` | `entregas_en_viaje / trip_duration_hours` |
| `cost_per_delivery` | `(fuel × 5.000 + toll) / entregas_en_viaje` |
| `revenue_per_delivery` | `20.000 + package_weight_kg × 500` |

---

## Tecnologías utilizadas

| Categoría | Tecnología |
|---|---|
| Lenguaje | Python 3.12 |
| Base de datos transaccional | PostgreSQL 15 |
| Data Warehouse | Snowflake |
| Cómputo cloud | AWS Lambda |
| Base de datos NoSQL | Amazon DynamoDB |
| Almacenamiento | Amazon S3 |
| Base de datos cloud | Amazon RDS (PostgreSQL) |
| Mensajería | Amazon SNS |
| API | Amazon API Gateway |
| Scheduling | Amazon EventBridge |
| Seguridad | AWS IAM |
| Generación de datos | Faker, NumPy, pandas |
| Conectores | psycopg2, snowflake-connector-python, boto3 |
| ETL scheduling | schedule |
| Entorno | python-dotenv, venv |
