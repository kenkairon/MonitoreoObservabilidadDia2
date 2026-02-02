# Monitoreo Completo de Pipeline de Datos

| Autor            | Fecha        | Día |
|------------------|--------------|----------|
| **Carlos Vásquez** |02 Febrero 2026 | 1|

## Descripción General

Este proyecto demuestra cómo implementar un sistema de monitoreo robusto para pipelines de datos usando Apache Airflow, Prometheus y Grafana. Incluye métricas detalladas, alertas configurables y dashboards interactivos para garantizar la observabilidad completa de tus flujos ETL.

## ¿Qué Aprenderás?

- Implementar métricas personalizadas en DAGs de Airflow
- Configurar dashboards de monitoreo en Grafana
- Establecer alertas inteligentes con Prometheus
- Diferenciar métricas críticas entre pipelines de datos y aplicaciones web
- Definir umbrales efectivos para escalamiento de alertas

## Características Principales

### 1. Métricas en el Pipeline
- **Métricas de volumen**: Registro de número de registros procesados en cada etapa
- **Métricas de tiempo**: Duración de cada fase del pipeline (extract, transform, load)
- **Métricas de calidad**: Scores de calidad de datos y porcentaje de pérdida
- **Métricas de throughput**: Registros procesados por segundo
- **Métricas de errores**: Contadores de fallos por componente

### 2. Sistema de Callbacks
- Callbacks de éxito del DAG
- Callbacks de fallo del DAG
- Callbacks de violación de SLA
- Logging estructurado para análisis posterior

### 3. Dashboard de Grafana
- Tasa de éxito del pipeline
- Tiempos promedio de procesamiento
- Tasas de error por componente
- Visualizaciones en tiempo real

### 4. Alertas Configurables
- Alerta de alta tasa de errores
- Alerta de violación de SLA
- Alerta de frescura de datos
- Niveles de severidad (warning/critical)

## Requisitos

### Software Necesario
- Apache Airflow 2.5+
- Python 3.8+
- Prometheus (para recolección de métricas)
- Grafana 9.0+ (para visualización)
- Docker y Docker Compose (opcional, para despliegue rápido)

### Bibliotecas Python
```bash
pip install apache-airflow==2.5.0
pip install apache-airflow-providers-postgres
pip install prometheus-client
```

## Instalación

### Opción 1: Instalación Local

1. **Clonar el repositorio**
```bash
git clone https://github.com/tu-usuario/pipeline-monitoring.git
cd pipeline-monitoring
```

2. **Crear entorno virtual**
```bash
python -m venv venv
source venv/bin/activate  # En Windows: venv\Scripts\activate
```

3. **Instalar dependencias**
```bash
pip install -r requirements.txt
```

4. **Configurar Airflow**
```bash
export AIRFLOW_HOME=~/airflow
airflow db init
airflow users create \
    --username admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com
```

5. **Habilitar métricas en Airflow**
Editar `airflow.cfg`:
```ini
[metrics]
statsd_on = True
statsd_host = localhost
statsd_port = 8125
statsd_prefix = airflow
```

### Opción 2: Usando Docker Compose

```bash
docker-compose up -d
```

Esto iniciará:
- Airflow (webserver, scheduler, worker)
- Prometheus
- Grafana
- PostgreSQL

## Configuración

### 1. Configurar Prometheus

Crear `prometheus.yml`:
```yaml
global:
  scrape_interval: 15s

scrape_configs:
  - job_name: 'airflow'
    static_configs:
      - targets: ['localhost:8125']
```

### 2. Configurar Grafana

1. Acceder a Grafana: `http://localhost:3000`
2. Login: admin/admin
3. Agregar data source de Prometheus
4. Importar el dashboard proporcionado

### 3. Desplegar el DAG

Copiar `pipeline_monitoring_demo.py` a la carpeta `dags/` de Airflow:
```bash
cp pipeline_monitoring_demo.py $AIRFLOW_HOME/dags/
```

## Uso

### Iniciar el Pipeline

1. **Desde la UI de Airflow**:
   - Acceder a `http://localhost:8080`
   - Activar el DAG `pipeline_monitoring_demo`
   - Hacer clic en "Trigger DAG"

2. **Desde la línea de comandos**:
```bash
airflow dags trigger pipeline_monitoring_demo
```

### Visualizar Métricas

1. **En Grafana**: `http://localhost:3000`
   - Dashboard: "Pipeline Health Dashboard"
   
2. **En Prometheus**: `http://localhost:9090`
   - Query ejemplos:
     ```promql
     rate(pipeline_dag_success[1h])
     pipeline_extract_duration
     pipeline_transform_quality
     ```

### Revisar Logs

```bash
# Ver logs del DAG
airflow tasks logs pipeline_monitoring_demo extract <execution_date>

# Ver logs estructurados
grep "Extract completed" $AIRFLOW_HOME/logs/dag_id=*/run_id=*/task_id=*/attempt=*.log
```

## Métricas Clave

### Métricas de Pipeline de Datos vs Aplicación Web

| Aspecto | Pipeline de Datos | Aplicación Web |
|---------|-------------------|----------------|
| **Latencia** | Duración total del batch (minutos/horas) | Tiempo de respuesta (ms) |
| **Throughput** | Registros procesados/segundo | Requests/segundo |
| **Calidad** | Data quality score, % pérdida | N/A o validación básica |
| **Frescura** | Edad de los datos (horas) | Caché hit rate |
| **SLA** | Tiempo de completitud del batch | P95/P99 latencia |
| **Errores** | Tasa de fallo de ejecución | 4xx/5xx errors |

### Umbrales Recomendados

#### Warning → Critical

| Métrica | Warning | Critical | Justificación |
|---------|---------|----------|---------------|
| Tasa de error | >5% | >10% | Degrada calidad pero no bloquea |
| Violación SLA | 1 en 24h | 3 en 24h | Impacto en dependencias |
| Frescura de datos | >24h | >48h | Afecta decisiones de negocio |
| Duración pipeline | >150% promedio | >200% promedio | Posible bloqueo o problema |
| Quality score | <0.9 | <0.8 | Datos poco confiables |

**Criterios de escalamiento:**
- **Warning**: El equipo debe investigar en horas laborales
- **Critical**: Requiere intervención inmediata, puede despertar al on-call

## Estructura del Proyecto

```
pipeline-monitoring/
├── dags/
│   └── pipeline_monitoring_demo.py    # DAG principal con métricas
├── dashboards/
│   └── grafana_pipeline_health.json   # Dashboard de Grafana
├── alerts/
│   └── prometheus_rules.yml           # Reglas de alertas
├── config/
│   ├── airflow.cfg                    # Configuración de Airflow
│   └── prometheus.yml                 # Configuración de Prometheus
├── docker-compose.yml                 # Stack completo
├── requirements.txt                   # Dependencias Python
└── README.md                          # Este archivo
```

## Ejercicio Práctico

Ver el archivo `EJERCICIO.md` para instrucciones detalladas del ejercicio hands-on.

## Mejores Prácticas

### 1. Naming de Métricas
```python
# ✅ Bueno: Jerárquico y descriptivo
Stats.gauge('pipeline.transform.quality_score', 0.98)

# ❌ Malo: Genérico
Stats.gauge('quality', 0.98)
```

### 2. Granularidad de Logs
```python
# ✅ Bueno: Logs estructurados
logger.info("Extract completed", extra={
    'records': 1000,
    'duration': 45.2,
    'source': 'postgres'
})

# ❌ Malo: String sin estructura
logger.info("Extracted some records")
```

### 3. Manejo de Errores
```python
# ✅ Bueno: Incrementar contador y re-lanzar
try:
    process_data()
except Exception as e:
    Stats.incr('pipeline.errors')
    logger.error(f"Processing failed: {e}")
    raise

# ❌ Malo: Silenciar errores
try:
    process_data()
except:
    pass
```

## Solución de Problemas

### Las métricas no aparecen en Prometheus

**Verificar**:
1. Airflow está enviando métricas a StatsD: `netstat -an | grep 8125`
2. Prometheus está scraping correctamente: verificar targets en `http://localhost:9090/targets`
3. Las métricas tienen el prefijo correcto

**Solución**:
```bash
# Reiniciar servicios
docker-compose restart prometheus
airflow scheduler restart
```

### Alertas no se disparan

**Verificar**:
1. Las reglas están cargadas: `http://localhost:9090/rules`
2. La query de la alerta retorna datos
3. El threshold es correcto

**Solución**:
```bash
# Validar configuración
promtool check rules alerts/prometheus_rules.yml

# Recargar configuración
curl -X POST http://localhost:9090/-/reload
```

### El DAG falla constantemente

**Verificar logs**:
```bash
# Ver logs detallados
airflow tasks test pipeline_monitoring_demo extract 2024-01-01

# Verificar recursos
docker stats  # Si usas Docker
```
## Evivencia

![test](evidencia.png)
