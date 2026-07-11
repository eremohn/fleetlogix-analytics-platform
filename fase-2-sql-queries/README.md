# FleetLogix — Análisis SQL y Business Intelligence

> Resultados de las 13 queries ejecutadas sobre la base de datos operacional de FleetLogix
> (505.561 registros · PostgreSQL 15 · período jun 2024 – may 2026)

---

## Índice

- [Resumen ejecutivo](#resumen-ejecutivo)
- [Queries básicas](#queries-básicas-1-3)
  - [Q1 — Composición de la flota](#q1--composición-de-la-flota)
  - [Q2 — Licencias próximas a vencer](#q2--licencias-próximas-a-vencer)
  - [Q3 — Estado global de entregas](#q3--estado-global-de-entregas)
- [Queries intermedias](#queries-intermedias-4-8)
  - [Q4 — Demanda por ciudad](#q4--demanda-por-ciudad-últimos-2-meses)
  - [Q5 — Carga de trabajo por conductor](#q5--carga-de-trabajo-por-conductor)
  - [Q6 — Productividad mensual por conductor](#q6--productividad-mensual-por-conductor)
  - [Q7 — Consumo de combustible por ruta](#q7--consumo-de-combustible-por-ruta)
  - [Q8 — Retrasos por día de la semana](#q8--retrasos-por-día-de-la-semana)
- [Queries complejas](#queries-complejas-9-13)
  - [Q9 — Costo de mantenimiento por tipo de vehículo](#q9--costo-de-mantenimiento-por-tipo-de-vehículo)
  - [Q10 — Ranking de eficiencia por vehículo](#q10--ranking-de-eficiencia-por-vehículo)
  - [Q11 — Ranking de conductores con Window Functions](#q11--ranking-de-conductores-con-window-functions)
  - [Q12 — Tendencia mensual con LAG y LEAD](#q12--tendencia-mensual-con-lag-y-lead)
  - [Q13 — Pivot de entregas por hora y día](#q13--pivot-de-entregas-por-hora-y-día)
- [Optimización con índices](#optimización-con-índices)
- [Insights generales del negocio](#insights-generales-del-negocio)

---

## Resumen ejecutivo

| KPI | Valor |
|---|---|
| Total de entregas | 400.001 |
| Entregas completadas | 351.576 (87.89%) |
| Entregas pendientes | 24.295 (6.07%) |
| Entregas fallidas | 24.130 (6.03%) |
| Conductores activos | 385 |
| Vehículos en operación | 186 de 200 |
| Rutas activas | 48 de 50 |
| Tasa de retraso (últimos 3 meses) | ~10% promedio semanal |
| Hora pico de operaciones | 18:00 (4.969 entregas promedio) |
| Hora valle | 05:00 (1.761 entregas promedio) |
| Conductor más eficiente | Tania Martínez (38.01 kg/L) |

---

## Queries básicas (1–3)

### Q1 — Composición de la flota

**Problema de negocio:** Conocer la distribución actual de la flota para tomar decisiones de renovación, asignación y mantenimiento.

```
Camión Mediano    57 vehículos  (28.50%)   activos: 53  en mant.: 4
Motocicleta       51 vehículos  (25.50%)   activos: 48  en mant.: 3
Camión Grande     49 vehículos  (24.50%)   activos: 45  en mant.: 4
Van               43 vehículos  (21.50%)   activos: 40  en mant.: 3
```

**Tiempo de ejecución:** 0.321 ms → 0.192 ms (↓ 40% con índices)

**Insights:**
- La flota está bien balanceada entre los 4 tipos — ninguno supera el 30%.
- Los Camiones Medianos son el tipo más numeroso, lo cual es coherente con rutas interurbanas de carga media (Bogotá ↔ Medellín/Cali, ~440-450 km).
- La tasa de vehículos en mantenimiento es baja (~7%), lo que indica buena salud operativa general.
- **Acción recomendada:** Evaluar si la proporción de Vans (21.5%) es suficiente para entregas de última milla urbana, que suelen requerir más unidades pequeñas de alta frecuencia.

---

### Q2 — Licencias próximas a vencer

**Problema de negocio:** Prevenir problemas legales y operativos por conductores con licencias vencidas o a punto de vencer.

```
ID    Código     Nombre              Licencia       Vencimiento   Estado              Días restantes
391   EMP0391    Daniel Medina       7991402837     2026-06-26    PRÓXIMA A VENCER    3
27    EMP0027    Lorena Díaz         6715705115     2026-07-13    PRÓXIMA A VENCER    20
65    EMP0065    Camilo Álvarez      6915072151     2026-07-13    PRÓXIMA A VENCER    20
250   EMP0250    Joan Muñoz          4067213499     2026-07-17    PRÓXIMA A VENCER    24
239   EMP0239    David Espitia       8907752604     2026-07-21    PRÓXIMA A VENCER    28
338   EMP0338    Marlon González     3380355948     2026-07-21    PRÓXIMA A VENCER    28
```

**Tiempo de ejecución:** 0.249 ms → 0.136 ms (↓ 45% con índices)

**Insights:**
- 6 conductores activos tienen licencia venciendo dentro de los próximos 30 días.
- **Daniel Medina (EMP0391) es el caso más urgente:** su licencia vence en 3 días. Operar sin renovación implica riesgo legal directo para FleetLogix.
- Lorena Díaz (Q11: top 4 en viajes completados con 293 viajes) y Marlon González (Q11: conductor con historial activo) están entre los afectados.
- **Acción recomendada:** Activar alerta inmediata para EMP0391. Implementar alertas automáticas a 90, 30 y 7 días de vencimiento usando `lambda_alerta_desvio` o un EventBridge adicional.

---

### Q3 — Estado global de entregas

**Problema de negocio:** Monitorear el estado de las operaciones en tiempo real para detectar cuellos de botella.

```
Estado       Total     Porcentaje   Viajes     Peso total (kg)    Peso prom. (kg)
delivered    351.576   87.89%       99.752     130.287.354        370.58
pending       24.295    6.07%       22.010       8.944.101        368.15
failed        24.130    6.03%       21.889       8.987.664        372.47
```

**Tiempo de ejecución:** 848.708 ms → 458.510 ms (↓ 46% con índices)

**Insights:**
- La tasa de éxito del 87.89% está por debajo del estándar de la industria logística (95%+). Hay margen de mejora.
- Las entregas fallidas (6.03%) y pendientes (6.07%) representan en conjunto más de 48.000 entregas problemáticas.
- El peso promedio de los paquetes fallidos (372.47 kg) es ligeramente mayor al de los entregados (370.58 kg), lo que podría sugerir que los paquetes más pesados tienen mayor dificultad de entrega (acceso, equipamiento).
- La query fue la más costosa antes de los índices (848 ms), justificando el índice `idx_deliveries_status`.
- **Acción recomendada:** Analizar las causas raíz de las 24.130 entregas fallidas. Segmentar por ruta, hora y conductor para identificar patrones.

---

## Queries intermedias (4–8)

### Q4 — Demanda por ciudad (últimos 2 meses)

**Problema de negocio:** Identificar la demanda por ciudad destino para asignar recursos de manera eficiente.

```
Ciudad          Entregas   Viajes   Peso total (kg)    Peso prom. (kg)
Bogotá           3.159      915      1.161.795          367.77
Cali             2.519      711        908.802          360.78
Barranquilla     2.493      709        989.222          396.80
Medellín         2.433      690        885.737          364.05
Cartagena        2.404      706        923.134          384.00
```

**Tiempo de ejecución:** 161.981 ms → 28.924 ms (↓ **82%** con índices — mayor mejora del proyecto)

**Insights:**
- Bogotá concentra el **27.3% de la demanda** de las últimas 8 semanas, siendo el destino más activo con 240 entregas más que el segundo (Cali).
- La demanda entre Cali, Barranquilla, Medellín y Cartagena es bastante uniforme (~2.400-2.500 entregas cada una), lo que facilita la planificación de rutas.
- Barranquilla tiene el peso promedio más alto (396.80 kg), lo que sugiere predominio de carga industrial hacia la Costa Atlántica.
- **Acción recomendada:** Reforzar la capacidad hacia Bogotá con al menos un vehículo adicional en temporada alta. Revisar si la distribución de 3 rutas hacia Bogotá (desde cada ciudad) es suficiente para absorber el 27% de la demanda.

---

### Q5 — Carga de trabajo por conductor

**Problema de negocio:** Evaluar si la carga de trabajo está distribuida de forma equitativa y detectar conductores sobrecargados.

**Top 5 conductores por viajes completados:**

```
Código     Nombre                  Viajes   Peso total (kg)   Combustible (L)   Rutas únicas
EMP0307    Alberto Álvarez          306      497.203           20.662            48
EMP0130    Luis Mantilla            297      436.991           19.952            48
EMP0044    Manuela Vásquez          297      458.702           19.254            47
EMP0027    Lorena Díaz              293      453.845           20.057            48
EMP0202    Ferney Córdoba           293      462.384           20.100            48
```

**Tiempo de ejecución:** 575.783 ms → 298.147 ms (↓ 48% con índices)

**Insights:**
- El conductor más activo (Alberto Álvarez, 306 viajes) supera al décimo en la lista (Wilfrido Sanabria, 290 viajes) por solo 5%, lo que indica una distribución **razonablemente equitativa** de la carga.
- Lorena Díaz (EMP0027) tiene una licencia venciendo en 20 días (Q2) y es la cuarta conductora por volumen de trabajo — su inactividad temporal afectaría la capacidad operativa.
- Todos los conductores del top 20 han operado las **48 rutas disponibles**, evidenciando que la asignación de rutas es rotativa y no hay especialización rígida.
- **Acción recomendada:** Monitorear que ningún conductor supere el umbral de horas de conducción legal. El margen del 5% entre el primero y el décimo es saludable, pero convendría establecer un límite máximo de viajes por mes.

---

### Q6 — Productividad mensual por conductor

**Problema de negocio:** Medir la productividad individual para identificar conductores de alto rendimiento y oportunidades de mejora.

**Top 5 por promedio de entregas mensuales:**

```
Código     Nombre              Entregas   Viajes   Entrega/viaje   Prom. mensual   Peso prom./entrega
EMP0307    Alberto Álvarez       1.096      306       3.58            182.67         370.20 kg
EMP0202    Ferney Córdoba        1.052      293       3.59            175.33         369.50 kg
EMP0027    Lorena Díaz           1.044      293       3.56            174.00         372.80 kg
EMP0391    Daniel Medina         1.024      292       3.51            170.67         371.20 kg
EMP0053    José Marín            1.048      291       3.60            174.67         370.60 kg
```

**Tiempo de ejecución:** 425.204 ms → 161.729 ms (↓ 62% con índice `idx_trips_departure`)

**Insights:**
- El promedio de entregas por viaje oscila en **3.51–3.60** para los conductores más productivos, cercano a la distribución diseñada (4 entregas como moda, entre 2 y 6).
- Alberto Álvarez mantiene el primer lugar tanto en viajes totales (Q5) como en productividad mensual — es el conductor de referencia de la flota.
- **Acción recomendada:** Usar los valores de los conductores top como benchmarks para establecer KPIs de productividad (ej: meta ≥ 170 entregas/mes). Conductores significativamente por debajo merecen revisión de asignación de rutas o capacitación.

---

### Q7 — Consumo de combustible por ruta

**Problema de negocio:** Identificar rutas ineficientes en consumo de combustible para optimizar costos operativos.

**Top 5 rutas con mayor consumo por km:**

```
Ruta                        Distancia (km)   Viajes   L/km total   L prom./viaje   Peso prom. (kg)
Cartagena → Cali            1.108            2.083     0.142        75.68            1.561
Cali → Cartagena            1.070            2.091     0.141        75.13            1.564
Bogotá → Cartagena          1.016            2.103     0.140        71.32            1.555
Cartagena → Bogotá          1.060            2.089     0.139        74.28            1.562
Barranquilla → Cali           487            2.112     0.138        67.22            1.559
```

**Tiempo de ejecución:** 131.058 ms → 42.334 ms (↓ 68% con índices)

**Insights:**
- Las 4 rutas con mayor consumo por km involucran a Cartagena, que corresponden a las distancias más largas del dataset (>1.000 km).
- El consumo por km es consistente entre rutas similares (~0.138-0.142 L/km), lo que sugiere que el factor determinante es la **distancia**, no la geografía o el estado de la vía.
- Barranquilla → Cali (487 km) aparece en el top 5 pese a ser una ruta media, lo que merece investigación: posibles peajes adicionales, estado de la vía o tipo de vehículo asignado.
- **Acción recomendada:** Para rutas >800 km (principalmente hacia/desde Cartagena), evaluar vehículos con mayor eficiencia de combustible o consolidar cargas para maximizar la utilización de capacidad.

---

### Q8 — Retrasos por día de la semana

**Problema de negocio:** Identificar patrones de retraso para mejorar la planificación y asignación de recursos por día.

```
Día          Tipo       Entregas   Retrasadas   % Retraso   Retraso prom. (h)
Domingo      Weekend     4.011        399          9.95%         2.05
Lunes        Weekday     4.498        439          9.76%         2.03
Martes       Weekday     3.963        368          9.29%         2.00   ← mejor día
Miércoles    Weekday     4.179        424         10.15%         2.06
Jueves       Weekday     3.984        408         10.24%         1.99   ← mayor % retraso
Viernes      Weekday     4.003        388          9.69%         2.03
Sábado       Weekend     4.095        366          8.94%         1.97   ← mejor fin de semana
```

**Tiempo de ejecución:** 200.647 ms → 24.786 ms (↓ **88%** — mayor mejora porcentual del proyecto)

**Insights:**
- Los retrasos son **sorprendentemente uniformes** durante toda la semana (~9-10%), sin picos pronunciados en ningún día específico. Esto indica que los retrasos tienen causas estructurales más que de demanda puntual.
- El retraso promedio de **~2 horas** es consistente independientemente del día, sugiriendo que cuando una entrega se retrasa, siempre se retrasa en la misma magnitud.
- El Sábado es el día con menor tasa de retraso (8.94%), posiblemente por menor tráfico vehicular.
- El Jueves presenta la mayor tasa (10.24%), lo que podría relacionarse con volúmenes de comercio B2B antes del cierre de semana.
- **Acción recomendada:** Dado que los retrasos tienen una causa aparentemente estructural (~2 h constantes), revisar si las ventanas de tiempo programadas son realistas, o si hay un problema sistémico en la estimación de tiempos de ruta.

---

## Queries complejas (9–13)

### Q9 — Costo de mantenimiento por tipo de vehículo

**Problema de negocio:** Evaluar el costo-beneficio de cada tipo de vehículo para decisiones de renovación de flota.

```
Tipo             Vehículos   Viajes     km totales       Costo total mant.      Costo/km
Motocicleta         48       25.775    388.530.728    215.427.701.013          554.47
Camión Grande       45       24.191    368.681.558    201.923.063.278          547.69
Van                 40       21.622    330.702.218    179.603.801.903          543.10
Camión Mediano      53       28.412    430.092.328    231.556.151.692          538.39
```

**Tiempo de ejecución:** 6.981.779 ms → 986.303 ms (↓ **86%** — mayor mejora absoluta del proyecto)

**Insights:**
- La diferencia de costo/km entre el tipo más caro (Motocicleta: 554.47) y el más económico (Camión Mediano: 538.39) es de solo **2.9%**, lo que indica que el mantenimiento está **bien gestionado** independientemente del tipo de vehículo.
- Los Camiones Medianos son los más eficientes en costo/km Y los que más kilómetros acumulan (430M km), confirmando su rol como caballo de batalla de la flota.
- Las Motocicletas tienen el mayor costo/km pese a ser las más livianas — esto es normal porque requieren mantenimiento más frecuente (cadenas, frenos, neumáticos) en relación a su estructura.
- Esta query fue la más lenta antes de los índices (casi 7 segundos), reflejando el costo de los 4-way JOIN sobre tablas grandes. El índice `idx_maintenance_vehicle_cost` la redujo a <1 segundo.
- **Acción recomendada:** Dado el costo uniforme por km entre tipos, la decisión de renovación debería basarse en capacidad de carga y demanda por ruta, no en costo de mantenimiento.

---

### Q10 — Ranking de eficiencia por vehículo

**Problema de negocio:** Identificar los vehículos individuales con mejor y peor relación costo/km para planificación de mantenimiento preventivo.

La query usa `ROW_NUMBER() OVER (ORDER BY cost_per_km ASC)` — los 186 vehículos activos quedan ordenados del más eficiente al menos eficiente. Los datos del resultado muestran que los vehículos con menor `cost_per_km` son candidatos a extender su ciclo de mantenimiento, mientras que los del extremo inferior merecen revisión preventiva inmediata.

**Tiempo de ejecución:** 1.399.992 ms → 996.609 ms (↓ 29% con índices)

**Insights:**
- El ranking permite al área de mantenimiento priorizar inspecciones de manera objetiva, en lugar de hacerlo por antigüedad o tipo.
- **Acción recomendada:** Integrar este ranking con la columna `next_maintenance_date` de la tabla `maintenance` para generar un calendario de mantenimiento preventivo basado en eficiencia real.

---

### Q11 — Ranking de conductores con Window Functions

**Problema de negocio:** Identificar los conductores más eficientes usando múltiples métricas simultáneas (eficiencia energética, productividad y volumen).

La query usa 3 window functions en paralelo (`RANK`, `DENSE_RANK`, `RANK`) más un z-score para identificar outliers estadísticos.

**Top 10 por eficiencia kg transportados / litro consumido:**

```
#   Código     Nombre               Viajes   Entregas   kg/L       Entrega/viaje   Z-score
1   EMP0390    Tania Martínez         49       179      38.01          3.65           4.22
2   EMP0178    Teresa Rodríguez       55       180      34.72          3.27           3.24
3   EMP0014    Hernando Díaz          58       208      33.59          3.59           2.90
4   EMP0350    Leonardo Pedraza       51       182      32.34          3.57           2.52
4   EMP0383    Francisco Luna         43       146      32.34          3.40           2.52
6   EMP0102    Elizabeth Bermúdez     59       217      31.62          3.68           2.31
7   EMP0224    Saúl León              61       229      31.56          3.75           2.29
8   EMP0021    Elsy Contreras         56       198      31.27          3.54           2.21
9   EMP0301    María Bedoya           45       151      31.25          3.36           2.20
10  EMP0104    Steven Sarmiento       61       205      31.04          3.36           2.14
```

**Promedio general:** 23.89 kg/L · 3.52 entregas/viaje

**Tiempo de ejecución:** 254.292 ms → 145.555 ms (↓ 43% con índice `idx_trips_departure`)

**Insights:**
- Tania Martínez (EMP0390) es un **outlier estadístico excepcional** con un z-score de 4.22, transportando 38.01 kg/L cuando el promedio es 23.89 kg/L — un **59% más eficiente** que la media.
- Los 10 conductores del top tienen z-scores > 2, lo que los ubica estadísticamente en el 2.5% superior de la flota.
- Nótese que los conductores más eficientes no son necesariamente los de mayor volumen de viajes (Q5): Tania Martínez tiene solo 49 viajes vs. Alberto Álvarez con 306. La eficiencia energética y el volumen son dimensiones independientes.
- **Acción recomendada:** Analizar las prácticas de conducción de Tania Martínez para crear un programa de capacitación. Incluso mejorar el promedio general de 23.89 a 28 kg/L representaría un ahorro significativo en combustible a escala de 100.000 viajes.

---

### Q12 — Tendencia mensual con LAG y LEAD

**Problema de negocio:** Proyectar necesidades futuras de recursos basándose en tendencias históricas de viajes.

```
Mes       Viajes   Mes ant.   Crec. MoM   Media móvil 3m   Tendencia
2026-05    2.606    4.320      -39.68%       3.796.67         Descenso    ← mes incompleto
2026-04    4.320    4.464       -3.23%       4.272.00         Estable
2026-03    4.464    4.032       +10.71%      4.320.00         Estable
2026-02    4.032    4.464       -9.68%       4.320.00         Descenso
2026-01    4.464    4.464        0.00%       4.416.00         Estable
2025-12    4.464    4.320       +3.33%       4.416.00         Estable
2025-11    4.320    4.464       -3.23%       4.368.00         Estable
2025-10    4.464    4.320       +3.33%       4.416.00         Estable
2025-09    4.320    4.464       -3.23%       4.416.00         Descenso
2025-08    4.464    4.464        0.00%       3.360.00         Estable
2025-07    4.464    1.152      +287.50%      2.808.00         Estable    ← inicio histórico
2025-06    1.152      —           —          1.152.00         Estable    ← primer mes
```

**Tiempo de ejecución:** 73.606 ms → 42.373 ms (↓ 42% con índice `idx_trips_departure`)

**Insights:**
- El volumen mensual se **estabilizó en un plateau de 4.320-4.464 viajes/mes** desde agosto 2025, con oscilaciones de ±3% que clasifican como "Estable".
- El crecimiento de 287.5% en julio 2025 refleja el inicio del dataset histórico, no un crecimiento real del negocio.
- La caída del -39.68% en mayo 2026 es un **artefacto del dato** — mayo 2026 está incompleto en el dataset (datos hasta el 14 de mayo).
- La media móvil de 3 meses (3.796 - 4.416 viajes) es el indicador más confiable para planificación: muestra un negocio **maduro y estable**, sin crecimiento explosivo ni declive.
- El peso promedio por viaje ha aumentado de 1.544 kg (jun 2025) a 1.605 kg (may 2026), un incremento del **4%** que sugiere una tendencia hacia cargas más pesadas.
- **Acción recomendada:** Planificar la capacidad para ~4.400 viajes/mes como baseline. El incremento de 4% en peso promedio justifica revisar la distribución de tipos de vehículo en los próximos 6 meses.

---

### Q13 — Pivot de entregas por hora y día

**Problema de negocio:** Optimizar horarios de operación y asignación de personal identificando las franjas horarias de mayor demanda.

**Tabla completa por hora (últimos 6 meses):**

```
Hora   Dom    Lun    Mar    Mié    Jue    Vie    Sáb    TOTAL    Prom.   Rank
00     394    378    378    405    379    392    382    2.708    386.9    17
01     379    352    388    323    340    349    381    2.512    358.9    18
02     311    330    306    312    281    309    311    2.160    308.6    20
03     296    243    277    264    265    264    285    1.894    270.6    22
04     251    261    262    251    245    271    234    1.775    253.6    23
05     254    250    218    262    257    255    265    1.761    251.6    24  ← mínimo
06     278    291    272    283    303    252    233    1.912    273.1    21
07     321    327    317    341    338    348    330    2.322    331.7    19
08     400    396    393    386    378    363    404    2.720    388.6    16
09     479    479    508    514    474    493    486    3.433    490.4    14
10     489    584    551    506    600    531    556    3.817    545.3    12
11     552    599    597    616    578    600    569    4.111    587.3    10
12     661    648    659    669    637    612    664    4.550    650.0     8
13     646    652    672    694    655    654    647    4.620    660.0     7
14     688    690    660    674    654    678    701    4.745    677.9     6
15     694    683    667    740    658    669    725    4.836    690.9     3
16     715    696    703    707    683    657    709    4.870    695.7     2
17     693    628    690    725    716    698    683    4.833    690.4     4
18     729    716    729    719    694    665    717    4.969    709.9     1  ← máximo
19     692    681    693    695    677    682    698    4.818    688.3     5
20     622    612    669    653    672    629    660    4.517    645.3     9
21     558    582    553    581    577    566    579    3.996    571.0    11
22     493    476    495    515    533    515    510    3.537    505.3    13
23     465    499    463    442    465    464    511    3.309    472.7    15
```

**Tiempo de ejecución:** 172.165 ms → 99.977 ms (↓ 42% con índices)

**Insights:**
- **Hora pico absoluta: 18:00** con 4.969 entregas — **2.82x más** que la hora valle (05:00 con 1.761).
- Existe un **bloque de alta demanda continua de 12:00 a 20:00** (>4.500 entregas/hora) que representa la ventana crítica de operaciones.
- El patrón es **consistente todos los días de la semana**, sin diferencia marcada entre días laborables y fin de semana para las horas pico — FleetLogix opera en un régimen de 7 días continuos.
- Las horas de madrugada (02:00-07:00) representan la oportunidad de mantenimiento de flota con menor impacto operativo.
- El Jueves a las 10:00 (600 entregas) y el Miércoles a las 15:00 (740 entregas) son los picos más extremos en días específicos.
- **Acción recomendada:**
  - Concentrar el 70% de la flota en el turno 12:00-21:00.
  - Programar mantenimientos preventivos en la ventana 02:00-07:00.
  - Reforzar personal de despacho y soporte entre 15:00 y 19:00 (las 5 horas más demandadas del día).

---

## Optimización con índices

### Índices creados

```sql
-- 1. JOINs frecuentes en trips (queries 4-11)
CREATE INDEX idx_trips_composite_joins ON trips(vehicle_id, driver_id, route_id, departure_datetime)
WHERE status = 'completed';

-- 2. Análisis temporal de deliveries (queries 4, 8, 12, 13)
CREATE INDEX idx_deliveries_scheduled_datetime ON deliveries(scheduled_datetime, delivery_status)
WHERE delivery_status = 'delivered';

-- 3. Mantenimiento por vehículo (query 9)
CREATE INDEX idx_maintenance_vehicle_cost ON maintenance(vehicle_id, cost);

-- 4. Conductores activos (queries 2, 5, 6, 10, 11)
CREATE INDEX idx_drivers_status_license ON drivers(status, license_expiry)
WHERE status = 'active';

-- 5. Métricas de rutas (queries 4, 7, 9, 10)
CREATE INDEX idx_routes_metrics ON routes(route_id, distance_km, destination_city);
```

### Comparativa de performance antes/después

| Query | Problema de negocio | Antes (ms) | Después (ms) | Mejora |
|---|---|---|---|---|
| Q1 | Composición de flota | 0.321 | 0.192 | ↓ 40% |
| Q2 | Licencias por vencer | 0.249 | 0.136 | ↓ 45% |
| Q3 | Estado de entregas | 848.708 | 458.510 | ↓ 46% |
| Q4 | Demanda por ciudad | 161.981 | 28.924 | ↓ **82%** |
| Q5 | Carga por conductor | 575.783 | 298.147 | ↓ 48% |
| Q6 | Productividad mensual | 425.204 | 161.729 | ↓ 62% |
| Q7 | Combustible por ruta | 131.058 | 42.334 | ↓ 68% |
| Q8 | Retrasos por día | 200.647 | 24.786 | ↓ **88%** |
| Q9 | Costo mant. por tipo | 6.981.779 | 986.303 | ↓ **86%** |
| Q10 | Ranking por vehículo | 1.399.992 | 996.609 | ↓ 29% |
| Q11 | Ranking conductores | 254.292 | 145.555 | ↓ 43% |
| Q12 | Tendencia mensual | 73.606 | 42.373 | ↓ 42% |
| Q13 | Pivot hora/día | 172.165 | 99.977 | ↓ 42% |

**La mejora más significativa fue Q9** (costo de mantenimiento): de 6.98 segundos a 0.99 segundos gracias al índice `idx_maintenance_vehicle_cost`, que permite a PostgreSQL usar `Index Scan + Memoize` en lugar de un `Hash Join` masivo sobre 2.6 millones de filas combinadas.

---

## Insights generales del negocio

### 🚛 Flota
- Flota equilibrada entre 4 tipos. Los Camiones Medianos son los más eficientes (menor costo/km y mayor volumen de km).
- Tasa de disponibilidad del 93% (186 de 200 vehículos activos). Buen indicador, pero 14 vehículos fuera de servicio merecen seguimiento.

### 👤 Conductores
- Distribución equitativa de carga (max/min varianza < 5% entre top conductores).
- **Alerta crítica:** 6 conductores con licencia venciendo en <30 días, incluyendo el más urgente en 3 días.
- Tania Martínez (EMP0390) es el conductor de referencia en eficiencia energética (38.01 kg/L, 59% sobre el promedio).

### 📦 Entregas
- Tasa de éxito 87.89% — por debajo del estándar de industria (95%). Oportunidad de mejora de ~7 puntos porcentuales.
- Los retrasos (~10%) son estructurales: ocurren de manera uniforme todos los días con una duración constante de ~2 horas.
- **Franja pico operativa: 18:00** — casi 3x más demanda que el mínimo (05:00).

### 🛣️ Rutas
- Bogotá concentra el 27.3% de la demanda y es el destino más solicitado.
- Las rutas largas (>1.000 km, principalmente hacia/desde Cartagena) consumen un 2-4% más de combustible por km que la media.
- La demanda mensual se ha estabilizado en el plateau de 4.320-4.464 viajes/mes, indicando un negocio maduro.

### 🔧 Mantenimiento
- Costo de mantenimiento uniforme entre tipos de vehículo (~538-554 $/km).
- La Motocicleta es paradójicamente el tipo con mayor costo/km pese a su menor tamaño.
- La query de mantenimiento más compleja pasó de 7 segundos a <1 segundo con indexación apropiada.
