# Ejercicio Práctico: Configurar Monitoreo Completo para Pipeline

## Objetivo del Ejercicio

Implementar un sistema completo de monitoreo para un pipeline de datos ETL, configurando métricas personalizadas, dashboards interactivos y alertas inteligentes.

**Duración estimada**: 2-3 horas

## Requisitos Previos

- Apache Airflow instalado y configurado
- Prometheus y Grafana en ejecución
- Python 3.8+
- Conocimientos básicos de DAGs de Airflow
- Familiaridad con PromQL (opcional)

## Parte 1: Configurar Métricas en el DAG (45 minutos)

### Paso 1.1: Crear el archivo del DAG

Crea un nuevo archivo `pipeline_monitoring_demo.py` en tu carpeta `dags/`:

```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.metrics import Stats
from datetime import datetime, timedelta
import logging
import random

logger = logging.getLogger(__name__)

def extract_with_metrics(**context):
    """Extracción con métricas detalladas"""
    try:
        # Simular extracción de datos
        records = random.randint(900, 1100)
        duration = round(random.uniform(40.0, 50.0), 2)
        
        # Registrar métricas
        Stats.gauge('pipeline.extract.records', records)
        Stats.timer('pipeline.extract.duration', duration)
        
        # Log estructurado
        logger.info(f"Extract completed: {records} records in {duration}s", 
                   extra={'records': records, 'duration': duration, 'stage': 'extract'})
        
        return {'records': records, 'duration': duration}
        
    except Exception as e:
        Stats.incr('pipeline.extract.errors')
        logger.error(f"Extract failed: {e}")
        raise e

def transform_with_metrics(**context):
    """Transformación con tracking de calidad"""
    ti = context['task_instance']
    input_data = ti.xcom_pull(task_ids='extract')
    
    try:
        # Simular transformación con pérdida de datos
        loss_percentage = random.uniform(0.03, 0.08)
        output_records = int(input_data['records'] * (1 - loss_percentage))
        quality_score = round(random.uniform(0.92, 0.99), 2)
        
        # Métricas de calidad
        Stats.gauge('pipeline.transform.quality', quality_score)
        Stats.gauge('pipeline.transform.output_records', output_records)
        Stats.gauge('pipeline.transform.data_loss_pct', loss_percentage * 100)
        
        # Alertas basadas en calidad
        if quality_score < 0.9:
            logger.warning(f"Low quality score: {quality_score}")
            Stats.incr('pipeline.transform.quality_warnings')
        
        logger.info(f"Transform completed: {output_records} records, quality: {quality_score}",
                   extra={'output_records': output_records, 'quality': quality_score, 'stage': 'transform'})
        
        return {'output_records': output_records, 'quality': quality_score}
        
    except Exception as e:
        Stats.incr('pipeline.transform.errors')
        raise e

def load_with_metrics(**context):
    """Carga con métricas de performance"""
    ti = context['task_instance']
    transform_data = ti.xcom_pull(task_ids='transform')
    
    try:
        # Simular carga
        records_loaded = transform_data['output_records']
        load_time = round(random.uniform(10.0, 15.0), 2)
        
        Stats.gauge('pipeline.load.records_loaded', records_loaded)
        Stats.timer('pipeline.load.duration', load_time)
        
        # Calcular throughput
        throughput = round(records_loaded / load_time, 2)
        Stats.gauge('pipeline.load.throughput', throughput)
        
        logger.info(f"Load completed: {records_loaded} records in {load_time}s, throughput: {throughput} rec/s",
                   extra={'loaded': records_loaded, 'load_time': load_time, 'throughput': throughput, 'stage': 'load'})
        
        return {'loaded': records_loaded, 'throughput': throughput}
        
    except Exception as e:
        Stats.incr('pipeline.load.errors')
        raise e

# Callbacks de monitoreo
def dag_success_callback(context):
    """Callback cuando DAG completa exitosamente"""
    dag_run = context['dag_run']
    duration = (dag_run.end_date - dag_run.start_date).total_seconds()
    
    Stats.timer('pipeline.dag.duration', duration)
    Stats.incr('pipeline.dag.success')
    
    logger.info(f"DAG completed successfully in {duration}s",
               extra={'dag_id': context['dag'].dag_id, 'duration': duration, 'status': 'success'})

def dag_failure_callback(context):
    """Callback cuando DAG falla"""
    dag_run = context['dag_run']
    Stats.incr('pipeline.dag.failure')
    
    # Obtener información del error
    task_instance = context.get('task_instance')
    exception = context.get('exception')
    
    logger.error(f"DAG failed: {context['dag'].dag_id}",
                extra={
                    'dag_id': context['dag'].dag_id,
                    'task_id': task_instance.task_id if task_instance else 'unknown',
                    'error': str(exception) if exception else 'unknown',
                    'status': 'failure'
                })

def sla_miss_callback(dag, task_list, blocking_task_list, slas, blocking_tis):
    """Callback cuando se viola SLA"""
    Stats.incr('pipeline.sla.violations')
    logger.warning(f"SLA missed for DAG: {dag.dag_id}",
                  extra={'dag_id': dag.dag_id, 'tasks': [t.task_id for t in task_list]})

# Configurar DAG con monitoreo completo
dag = DAG(
    'pipeline_monitoring_demo',
    description='Pipeline con métricas y monitoreo completos',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={
        'owner': 'data-team',
        'retries': 2,
        'retry_delay': timedelta(minutes=5),
        'execution_timeout': timedelta(hours=2),
        'sla': timedelta(hours=1)  # SLA: 1 hora máximo
    },
    # Callbacks de monitoreo
    on_success_callback=dag_success_callback,
    on_failure_callback=dag_failure_callback,
    sla_miss_callback=sla_miss_callback,
    tags=['monitoring', 'production', 'etl']
)

# Tareas del pipeline
extract_task = PythonOperator(
    task_id='extract',
    python_callable=extract_with_metrics,
    provide_context=True,
    dag=dag
)

transform_task = PythonOperator(
    task_id='transform',
    python_callable=transform_with_metrics,
    provide_context=True,
    dag=dag
)

load_task = PythonOperator(
    task_id='load',
    python_callable=load_with_metrics,
    provide_context=True,
    dag=dag
)

# Dependencias del pipeline
extract_task >> transform_task >> load_task
```

### Paso 1.2: Habilitar métricas en Airflow

Edita `airflow.cfg` y asegúrate de tener:

```ini
[metrics]
statsd_on = True
statsd_host = localhost
statsd_port = 8125
statsd_prefix = airflow

[logging]
# Habilitar logging estructurado
logging_level = INFO
fab_logging_level = WARN
log_format = [%%(asctime)s] {%%(filename)s:%%(lineno)d} %%(levelname)s - %%(message)s
colored_console_log = True
```

### Paso 1.3: Probar el DAG

```bash
# Validar sintaxis del DAG
python $AIRFLOW_HOME/dags/pipeline_monitoring_demo.py

# Listar DAGs y verificar que aparece
airflow dags list | grep pipeline_monitoring_demo

# Ejecutar prueba del DAG
airflow dags test pipeline_monitoring_demo 2024-01-01
```

### ✅ Verificación Paso 1
- [ ] El DAG aparece en la UI de Airflow
- [ ] Las métricas se están enviando a StatsD
- [ ] Los logs estructurados se están generando
- [ ] El DAG se ejecuta sin errores

---

## Parte 2: Configurar Dashboard en Grafana (45 minutos)

### Paso 2.1: Configurar Data Source

1. Accede a Grafana: `http://localhost:3000`
2. Login: admin/admin
3. Ve a Configuration > Data Sources
4. Add data source > Prometheus
5. URL: `http://localhost:9090`
6. Click "Save & Test"

### Paso 2.2: Crear Dashboard

Crea un nuevo archivo `grafana_dashboard.json`:

```json
{
  "dashboard": {
    "title": "Pipeline Health Dashboard",
    "tags": ["monitoring", "pipeline", "etl"],
    "timezone": "browser",
    "panels": [
      {
        "id": 1,
        "title": "DAG Success Rate (Last Hour)",
        "type": "stat",
        "gridPos": {"h": 8, "w": 6, "x": 0, "y": 0},
        "targets": [{
          "expr": "rate(airflow_pipeline_dag_success[1h]) / (rate(airflow_pipeline_dag_success[1h]) + rate(airflow_pipeline_dag_failure[1h])) * 100",
          "legendFormat": "Success Rate %",
          "refId": "A"
        }],
        "fieldConfig": {
          "defaults": {
            "unit": "percent",
            "thresholds": {
              "mode": "absolute",
              "steps": [
                {"value": 0, "color": "red"},
                {"value": 90, "color": "yellow"},
                {"value": 95, "color": "green"}
              ]
            }
          }
        }
      },
      {
        "id": 2,
        "title": "Average Extraction Time",
        "type": "graph",
        "gridPos": {"h": 8, "w": 9, "x": 6, "y": 0},
        "targets": [{
          "expr": "rate(airflow_pipeline_extract_duration_sum[5m]) / rate(airflow_pipeline_extract_duration_count[5m])",
          "legendFormat": "Extract Time (s)",
          "refId": "A"
        }],
        "yaxes": [
          {"format": "s", "label": "Time"},
          {"format": "short"}
        ]
      },
      {
        "id": 3,
        "title": "Data Quality Score",
        "type": "gauge",
        "gridPos": {"h": 8, "w": 9, "x": 15, "y": 0},
        "targets": [{
          "expr": "airflow_pipeline_transform_quality",
          "legendFormat": "Quality Score",
          "refId": "A"
        }],
        "fieldConfig": {
          "defaults": {
            "unit": "percentunit",
            "min": 0,
            "max": 1,
            "thresholds": {
              "mode": "absolute",
              "steps": [
                {"value": 0, "color": "red"},
                {"value": 0.8, "color": "yellow"},
                {"value": 0.9, "color": "green"}
              ]
            }
          }
        }
      },
      {
        "id": 4,
        "title": "Error Rate by Component",
        "type": "bargauge",
        "gridPos": {"h": 8, "w": 12, "x": 0, "y": 8},
        "targets": [
          {
            "expr": "rate(airflow_pipeline_extract_errors[1h])",
            "legendFormat": "Extract",
            "refId": "A"
          },
          {
            "expr": "rate(airflow_pipeline_transform_errors[1h])",
            "legendFormat": "Transform",
            "refId": "B"
          },
          {
            "expr": "rate(airflow_pipeline_load_errors[1h])",
            "legendFormat": "Load",
            "refId": "C"
          }
        ],
        "options": {
          "orientation": "horizontal",
          "displayMode": "gradient"
        }
      },
      {
        "id": 5,
        "title": "Records Processed Over Time",
        "type": "graph",
        "gridPos": {"h": 8, "w": 12, "x": 12, "y": 8},
        "targets": [{
          "expr": "airflow_pipeline_extract_records",
          "legendFormat": "Extracted",
          "refId": "A"
        }, {
          "expr": "airflow_pipeline_transform_output_records",
          "legendFormat": "Transformed",
          "refId": "B"
        }, {
          "expr": "airflow_pipeline_load_records_loaded",
          "legendFormat": "Loaded",
          "refId": "C"
        }]
      },
      {
        "id": 6,
        "title": "Load Throughput (Records/Second)",
        "type": "stat",
        "gridPos": {"h": 8, "w": 6, "x": 0, "y": 16},
        "targets": [{
          "expr": "airflow_pipeline_load_throughput",
          "legendFormat": "Throughput",
          "refId": "A"
        }],
        "fieldConfig": {
          "defaults": {
            "unit": "rps",
            "decimals": 2
          }
        }
      },
      {
        "id": 7,
        "title": "Pipeline Duration (Last 24h)",
        "type": "graph",
        "gridPos": {"h": 8, "w": 18, "x": 6, "y": 16},
        "targets": [{
          "expr": "rate(airflow_pipeline_dag_duration_sum[24h]) / rate(airflow_pipeline_dag_duration_count[24h])",
          "legendFormat": "Avg Duration (s)",
          "refId": "A"
        }],
        "alert": {
          "conditions": [{
            "evaluator": {
              "params": [7200],
              "type": "gt"
            },
            "operator": {"type": "and"},
            "query": {"params": ["A", "5m", "now"]},
            "reducer": {"type": "avg"},
            "type": "query"
          }],
          "name": "Pipeline Duration Too High"
        }
      }
    ],
    "refresh": "30s",
    "time": {"from": "now-6h", "to": "now"}
  }
}
```

### Paso 2.3: Importar Dashboard

**Opción A: Desde UI**
1. Dashboards > Import
2. Pega el JSON anterior
3. Click "Load" y luego "Import"

**Opción B: Desde API**
```bash
curl -X POST http://localhost:3000/api/dashboards/db \
  -H "Content-Type: application/json" \
  -d @grafana_dashboard.json \
  -u admin:admin
```

### ✅ Verificación Paso 2
- [ ] El dashboard se ve correctamente en Grafana
- [ ] Los paneles muestran datos (ejecuta el DAG varias veces)
- [ ] Las métricas se actualizan en tiempo real
- [ ] Los colores de threshold funcionan correctamente

---

## Parte 3: Configurar Alertas (30 minutos)

### Paso 3.1: Crear reglas de alerta

Crea `prometheus_rules.yml`:

```yaml
groups:
- name: pipeline_alerts
  interval: 30s
  rules:
  
  # Alerta de alta tasa de errores
  - alert: PipelineHighErrorRate
    expr: |
      rate(airflow_pipeline_dag_failure[5m]) / 
      (rate(airflow_pipeline_dag_success[5m]) + rate(airflow_pipeline_dag_failure[5m])) > 0.1
    for: 5m
    labels:
      severity: warning
      component: pipeline
      team: data-engineering
    annotations:
      summary: "High error rate in pipeline"
      description: "Pipeline {{ $labels.dag_id }} has error rate > 10% for 5 minutes (current: {{ $value | humanizePercentage }})"
      runbook_url: "https://wiki.company.com/runbooks/pipeline-errors"
  
  # Alerta crítica de tasa de errores muy alta
  - alert: PipelineCriticalErrorRate
    expr: |
      rate(airflow_pipeline_dag_failure[5m]) / 
      (rate(airflow_pipeline_dag_success[5m]) + rate(airflow_pipeline_dag_failure[5m])) > 0.5
    for: 2m
    labels:
      severity: critical
      component: pipeline
      team: data-engineering
    annotations:
      summary: "CRITICAL: Very high error rate in pipeline"
      description: "Pipeline {{ $labels.dag_id }} has error rate > 50% for 2 minutes (current: {{ $value | humanizePercentage }})"
  
  # Alerta de violación de SLA
  - alert: PipelineSLAViolation
    expr: increase(airflow_pipeline_sla_violations[1h]) > 0
    labels:
      severity: critical
      component: pipeline
      team: data-engineering
    annotations:
      summary: "SLA violation detected"
      description: "Pipeline {{ $labels.dag_id }} failed to meet SLA requirements in the last hour"
  
  # Alerta de frescura de datos
  - alert: PipelineDataFreshness
    expr: |
      (time() - airflow_pipeline_last_success_timestamp) / 3600 > 24
    for: 1h
    labels:
      severity: warning
      component: pipeline
      team: data-engineering
    annotations:
      summary: "Data freshness issue"
      description: "Pipeline data is more than 24 hours old ({{ $value | humanizeDuration }})"
  
  # Alerta de baja calidad de datos
  - alert: PipelineLowDataQuality
    expr: airflow_pipeline_transform_quality < 0.9
    for: 15m
    labels:
      severity: warning
      component: data-quality
      team: data-engineering
    annotations:
      summary: "Low data quality score"
      description: "Data quality score is {{ $value }} (threshold: 0.9)"
  
  # Alerta crítica de calidad de datos muy baja
  - alert: PipelineCriticalDataQuality
    expr: airflow_pipeline_transform_quality < 0.8
    for: 5m
    labels:
      severity: critical
      component: data-quality
      team: data-engineering
    annotations:
      summary: "CRITICAL: Very low data quality"
      description: "Data quality score is {{ $value }} (critical threshold: 0.8)"
  
  # Alerta de duración excesiva del pipeline
  - alert: PipelineSlowExecution
    expr: |
      rate(airflow_pipeline_dag_duration_sum[30m]) / 
      rate(airflow_pipeline_dag_duration_count[30m]) > 7200
    for: 15m
    labels:
      severity: warning
      component: performance
      team: data-engineering
    annotations:
      summary: "Pipeline execution is slow"
      description: "Pipeline taking more than 2 hours on average (current: {{ $value | humanizeDuration }})"
```

### Paso 3.2: Configurar Prometheus para usar las reglas

Edita `prometheus.yml`:

```yaml
global:
  scrape_interval: 15s
  evaluation_interval: 15s

# Cargar reglas de alertas
rule_files:
  - 'prometheus_rules.yml'

# Configuración de Alertmanager (opcional)
alerting:
  alertmanagers:
    - static_configs:
        - targets: ['localhost:9093']

scrape_configs:
  - job_name: 'airflow'
    static_configs:
      - targets: ['localhost:8125']
```

### Paso 3.3: Validar y recargar configuración

```bash
# Validar sintaxis
promtool check rules prometheus_rules.yml

# Recargar configuración de Prometheus
curl -X POST http://localhost:9090/-/reload

# Verificar que las reglas se cargaron
curl http://localhost:9090/api/v1/rules | jq
```

### Paso 3.4: Verificar alertas en Prometheus

1. Accede a `http://localhost:9090/alerts`
2. Verifica que todas las reglas aparecen
3. Ejecuta el DAG múltiples veces para generar datos
4. Observa si alguna alerta se activa

### ✅ Verificación Paso 3
- [ ] Las reglas de alerta se cargaron correctamente
- [ ] Las alertas aparecen en Prometheus UI
- [ ] Las alertas se disparan cuando se cumple la condición
- [ ] Los niveles de severidad son apropiados

---

## Parte 4: Análisis y Optimización (30 minutos)

### Paso 4.1: Ejecutar el pipeline varias veces

```bash
# Ejecutar 10 veces el DAG para generar datos
for i in {1..10}; do
  airflow dags trigger pipeline_monitoring_demo
  sleep 120  # Esperar 2 minutos entre ejecuciones
done
```

### Paso 4.2: Analizar métricas en Grafana

Responde las siguientes preguntas observando tu dashboard:

1. **¿Cuál es la tasa de éxito promedio del pipeline?**
   - Observa el panel "DAG Success Rate"

2. **¿Cuánto tiempo promedio toma cada etapa?**
   - Extracción: ______ segundos
   - Transformación: ______ segundos
   - Carga: ______ segundos

3. **¿Cuál es el throughput promedio en la carga?**
   - ______ registros por segundo

4. **¿Se activó alguna alerta?**
   - ¿Cuál? ______
   - ¿Fue apropiado el nivel de severidad? ______

### Paso 4.3: Queries útiles en Prometheus

Ejecuta estas queries en `http://localhost:9090`:

```promql
# Tasa de éxito en las últimas 24 horas
rate(airflow_pipeline_dag_success[24h])

# Duración promedio de extract en últimos 30 minutos
rate(airflow_pipeline_extract_duration_sum[30m]) / 
rate(airflow_pipeline_extract_duration_count[30m])

# Porcentaje de pérdida de datos en transform
(airflow_pipeline_extract_records - airflow_pipeline_transform_output_records) / 
airflow_pipeline_extract_records * 100

# Top 3 componentes con más errores
topk(3, rate(airflow_pipeline_extract_errors[1h]) or 
         rate(airflow_pipeline_transform_errors[1h]) or 
         rate(airflow_pipeline_load_errors[1h]))
```

---

## Preguntas de Reflexión

### 1. Métricas de Pipeline de Datos vs Aplicación Web

**Pregunta**: ¿Qué métricas son más importantes para monitorear en un pipeline de datos comparado con una aplicación web?

**Guía de respuesta**:

| Aspecto | Pipeline de Datos | Aplicación Web | Razón de la diferencia |
|---------|-------------------|----------------|------------------------|
| **Latencia** | Duración del batch completo (minutos/horas) | Tiempo de respuesta individual (ms) | Los pipelines procesan en lotes, las apps atienden requests individuales |
| **Throughput** | Registros/segundo o GB/hora | Requests/segundo | Diferentes unidades de trabajo |
| **Errores** | Tasa de fallo de ejecución completa | Rate de 4xx/5xx por request | Un error en pipeline puede afectar todo el batch |
| **Calidad** | Data quality score, % validación | Usualmente N/A o básica | La calidad de datos es crítica en pipelines |
| **Frescura** | Edad de los datos (horas/días) | Cache TTL (segundos/minutos) | Los datos en pipelines pueden tolerar más latencia |
| **Recursos** | Uso de memoria/CPU durante ejecución | Uso constante o bajo carga | Pipelines tienen picos, apps carga continua |

**Métricas únicas de pipelines de datos**:
- Data quality score
- Record count at each stage
- Data loss percentage
- Schema validation failures
- Freshness/staleness of data

### 2. Escalamiento de Alertas: Warning → Critical

**Pregunta**: ¿Cómo decidir cuándo escalar de warning a critical en las alertas?

**Framework de decisión**:

#### Criterios para definir severidad:

| Criterio | Warning | Critical |
|----------|---------|----------|
| **Impacto en negocio** | Puede esperar horas laborales | Requiere acción inmediata |
| **Urgencia** | Investigar en próximas horas | Despertar al on-call |
| **Alcance** | Afecta a un componente | Afecta al sistema completo |
| **Degradación** | Parcial, servicio funcional | Total, servicio caído |
| **SLA** | Cerca del límite | Violando SLA |

#### Ejemplos prácticos de nuestro ejercicio:

**1. Tasa de Errores**:
```
Warning:  >10% durante 5 minutos
Critical: >50% durante 2 minutos

Justificación:
- 10%: El sistema está funcionando pero degradado
- 50%: Más de la mitad de las ejecuciones fallan → problema crítico
```

**2. Calidad de Datos**:
```
Warning:  <0.9 durante 15 minutos
Critical: <0.8 durante 5 minutos

Justificación:
- 0.9: Los datos son usables pero con mayor verificación
- 0.8: Los datos no son confiables para decisiones de negocio
```

**3. Frescura de Datos**:
```
Warning:  >24 horas de antigüedad
Critical: >48 horas de antigüedad

Justificación:
- 24h: Reportes diarios pueden retrasarse un día
- 48h: Los stakeholders no tienen datos actuales para operar
```

**4. Duración del Pipeline**:
```
Warning:  >150% del promedio durante 15 minutos
Critical: >200% del promedio o violación de SLA

Justificación:
- 150%: Posible problema de performance, investigar
- 200%: Puede bloquear pipelines dependientes → intervención inmediata
```

#### Reglas generales:

1. **Warning**: El equipo debe ser notificado y revisar en horario laboral
2. **Critical**: Requiere intervención inmediata, puede despertar al on-call

3. **Factores a considerar**:
   - ¿Afecta a clientes/usuarios finales?
   - ¿Hay sistemas downstream dependiendo de estos datos?
   - ¿Se está violando un SLA contractual?
   - ¿Hay redundancia o fallback disponible?
   - ¿Qué tan rápido se degrada la situación?

---

## Desafíos Adicionales (Opcional)

### Desafío 1: Agregar nueva métrica
Agrega una métrica de "data skew" que mida la desviación estándar del tamaño de los registros procesados.

### Desafío 2: Configurar Alertmanager
Configura Alertmanager para enviar notificaciones a Slack o email cuando se disparen alertas críticas.

### Desafío 3: Dashboard de comparación
Crea un panel en Grafana que compare la performance del pipeline actual vs. la semana pasada.

### Desafío 4: Métricas por fuente de datos
Modifica el DAG para trackear métricas separadas por fuente de datos (ej: postgres, s3, api).

---

## Solución de Problemas Comunes

### Problema: Las métricas no aparecen en Prometheus

**Diagnóstico**:
```bash
# Verificar que StatsD está escuchando
netstat -an | grep 8125

# Ver logs de Airflow scheduler
tail -f $AIRFLOW_HOME/logs/scheduler/latest/*.log

# Verificar targets en Prometheus
curl http://localhost:9090/api/v1/targets
```

**Solución**:
- Verificar que `statsd_on = True` en airflow.cfg
- Reiniciar el scheduler de Airflow
- Verificar que Prometheus puede alcanzar StatsD

### Problema: El dashboard muestra "No data"

**Diagnóstico**:
```bash
# Verificar que hay datos en Prometheus
curl http://localhost:9090/api/v1/query?query=airflow_pipeline_dag_success

# Ejecutar el DAG manualmente
airflow dags trigger pipeline_monitoring_demo
```

**Solución**:
- Ejecutar el DAG al menos una vez para generar métricas
- Verificar que los nombres de las métricas coinciden exactamente
- Ajustar el rango de tiempo en Grafana

### Problema: Las alertas no se disparan

**Diagnóstico**:
```bash
# Verificar reglas cargadas
curl http://localhost:9090/api/v1/rules | jq '.data.groups[].rules[].name'

# Ver estado de alertas
curl http://localhost:9090/api/v1/alerts
```

**Solución**:
- Validar sintaxis: `promtool check rules prometheus_rules.yml`
- Verificar que la condición se cumple ejecutando la query manualmente
- Revisar el parámetro `for:` - quizás es muy largo

---

## Entregables

Al finalizar el ejercicio, deberías tener:

- [ ] DAG funcionando con métricas completas
- [ ] Dashboard de Grafana operativo
- [ ] Alertas configuradas en Prometheus
- [ ] Al menos 10 ejecuciones del DAG para datos históricos
- [ ] Respuestas a las preguntas de reflexión
- [ ] Screenshots del dashboard funcionando


---

## Siguiente Paso

Una vez completado este ejercicio, considera:
1. Implementar este patrón en tus pipelines de producción
2. Agregar más métricas de negocio específicas
3. Configurar retención de métricas de largo plazo
4. Implementar machine learning para anomaly detection en métricas


