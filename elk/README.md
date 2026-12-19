# RH-BigData: ELK Stack Integration

## Overview

This directory contains the configuration for Elasticsearch, Logstash, and Kibana (ELK Stack) used to monitor and analyze ETL pipeline logs.

## Architecture

```
ETL Pipeline (Python scripts)
  ↓ generates
JSON Logs (logs/etl_*.json)
  ↓ ingested by
Logstash (elk/logstash/pipeline/etl-logs.conf)
  ↓ indexed in
Elasticsearch (http://localhost:9200)
  ↓ visualized in
Kibana Dashboards (http://localhost:5601)
```

## Quick Start

### 1. Start ELK Stack

```powershell
# Start all services
./elk/manage-elk.ps1 start

# Check status
./elk/manage-elk.ps1 status
```

### 2. Verify Integration

```powershell
# Generate test logs and verify ingestion
./elk/test-elk-integration.ps1 -GenerateTestLogs
```

### 3. Setup Kibana Dashboards

```powershell
# Create data view and display setup instructions
./elk/setup-kibana-dashboards.ps1
```

### 4. Access Services

- **Kibana**: http://localhost:5601
- **Elasticsearch**: http://localhost:9200
- **Logstash API**: http://localhost:9600

## Directory Structure

```
elk/
├── logstash/
│   ├── config/
│   │   └── logstash.yml          # Logstash configuration
│   └── pipeline/
│       └── etl-logs.conf         # Log ingestion pipeline
├── manage-elk.ps1                # ELK management script
├── setup-kibana-dashboards.ps1   # Dashboard setup
├── test-elk-integration.ps1      # Integration tests
└── README.md                     # This file
```

## Configuration Files

### docker-compose.elk.yml

Main Docker Compose configuration for the ELK stack:
- **Elasticsearch 8.11.0**: Document storage and search
- **Logstash 8.11.0**: Log ingestion and processing
- **Kibana 8.11.0**: Visualization and dashboards

### logstash/pipeline/etl-logs.conf

Logstash pipeline that:
- Reads JSON log files from `logs/etl_*.json`
- Parses and enriches log data
- Filters sensitive information (passwords, credentials)
- Indexes logs in Elasticsearch with daily indices

### logstash/config/logstash.yml

Basic Logstash configuration with auto-reload enabled.

## Management Commands

### Start/Stop

```powershell
# Start ELK stack
./elk/manage-elk.ps1 start

# Stop ELK stack
./elk/manage-elk.ps1 stop

# Restart ELK stack
./elk/manage-elk.ps1 restart
```

### Monitoring

```powershell
# Check service status
./elk/manage-elk.ps1 status

# View logs (follow mode)
./elk/manage-elk.ps1 logs
```

### Cleanup

```powershell
# Remove all ELK containers and volumes (WARNING: Deletes all data)
./elk/manage-elk.ps1 clean
```

## Elasticsearch Indices

Logs are stored in daily indices:
```
rh-bigdata-etl-2026.12.14
rh-bigdata-etl-2026.12.15
...
```

### Index Fields

| Field | Type | Description |
|-------|------|-------------|
| `@timestamp` | date | Log entry timestamp (ISO8601) |
| `execution_id` | keyword | Unique ETL execution ID |
| `component` | keyword | Script/component name |
| `log_level` | keyword | INFO, WARNING, ERROR |
| `message` | text | Log message |
| `stage` | keyword | ETL stage (extraction, cleaning, analytics, warehouse, orchestration) |
| `severity` | keyword | low, medium, high |
| `duration_seconds` | float | Stage duration (if available) |
| `records_processed` | integer | Records count (if available) |
| `status` | keyword | success, failed (if available) |

## Kibana Dashboards

### Dashboard 1: ETL Pipeline Monitoring

**Purpose**: Overall pipeline health and execution tracking

**Visualizations**:
- Total executions (Metric)
- Success rate (Gauge: success vs. failed)
- Executions over time (Line chart)
- Records processed by stage (Bar chart)
- Current pipeline status (Metric)

**KQL Queries**:
```
# All executions
execution_id:*

# Failed executions
log_level:ERROR AND stage:orchestration

# Last 24 hours
@timestamp >= now-24h
```

### Dashboard 2: PySpark Performance

**Purpose**: Analytics performance monitoring

**Visualizations**:
- Average stage duration (Metric)
- Stage duration heatmap (Heatmap: stage vs. time)
- Processing throughput (Line: records/second)
- Memory usage trends (if available)

**KQL Queries**:
```
# Analytics stage only
stage:analytics

# Duration analysis
duration_seconds:*
```

### Dashboard 3: Error Monitoring

**Purpose**: Error tracking and debugging

**Visualizations**:
- Total errors (Metric: count where log_level=ERROR)
- Errors by component (Pie chart)
- Error timeline (Area chart)
- Recent errors (Data table with message, component, timestamp)
- Error search (Discover)

**KQL Queries**:
```
# All errors
log_level:ERROR

# Errors by component
log_level:ERROR AND component:*

# Specific execution errors
execution_id:"etl_20261214_120000" AND log_level:ERROR
```

## Integration with ETL Pipeline

### Enabling JSON Logs

The ETL orchestrator automatically enables JSON logging:

```python
from automation.etl_logger import get_etl_logger, ETLLogger

# Enable JSON logs for ELK
logger = get_etl_logger('my_script', json_logs=True)

# Set execution ID
ETLLogger.set_execution_id('etl_20261214_120000')

# Log with structured data
logger.info("Processing started")
```

### Degraded Mode

If ELK is unavailable, the pipeline continues to work:
- Text logs are still written to `logs/etl_*.log`
- JSON logs are written but not ingested
- No pipeline failures due to ELK unavailability

## Troubleshooting

### Services not starting

```powershell
# Check Docker is running
docker info

# Check container logs
docker-compose -f docker-compose.elk.yml logs elasticsearch
docker-compose -f docker-compose.elk.yml logs logstash
docker-compose -f docker-compose.elk.yml logs kibana
```

### No logs in Elasticsearch

1. **Check JSON log files exist**:
   ```powershell
   Get-ChildItem logs/*.json
   ```

2. **Check Logstash is processing**:
   ```powershell
   docker-compose -f docker-compose.elk.yml logs logstash
   ```

3. **Verify Elasticsearch indices**:
   ```powershell
   Invoke-RestMethod http://localhost:9200/_cat/indices
   ```

4. **Generate test logs**:
   ```powershell
   ./elk/test-elk-integration.ps1 -GenerateTestLogs
   ```

### Kibana not loading

1. **Wait longer** - Kibana can take 1-2 minutes to start
2. **Check Elasticsearch connection**:
   ```powershell
   docker-compose -f docker-compose.elk.yml logs kibana | Select-String "Elasticsearch"
   ```

### Memory issues

If Docker runs out of memory:

1. **Increase Docker memory** in Docker Desktop settings (minimum 4GB recommended)
2. **Reduce ES memory** in `docker-compose.elk.yml`:
   ```yaml
   ES_JAVA_OPTS=-Xms256m -Xmx256m  # Reduce from 512m
   ```

## Security Notes

**Current Configuration**: Security disabled for local development

For production deployment:
1. Enable Elasticsearch security (`xpack.security.enabled=true`)
2. Configure authentication (users, passwords)
3. Enable HTTPS/TLS
4. Restrict network access
5. Use secrets management for credentials

## Maintenance

### Index Management

Elasticsearch indices grow over time. Consider:

1. **Index Lifecycle Management (ILM)**:
   - Automatically delete old indices (e.g., > 30 days)
   - Archive to cold storage

2. **Manual cleanup**:
   ```powershell
   # Delete old indices (PowerShell)
   $date = (Get-Date).AddDays(-30).ToString("yyyy.MM.dd")
   Invoke-RestMethod -Method DELETE "http://localhost:9200/rh-bigdata-etl-$date"
   ```

### Backup

```powershell
# Stop ELK
./elk/manage-elk.ps1 stop

# Backup Docker volumes
docker run --rm -v elasticsearch-data:/data -v ${PWD}/backup:/backup alpine tar czf /backup/elasticsearch-backup.tar.gz /data

# Restart ELK
./elk/manage-elk.ps1 start
```

## Performance Tips

1. **Logstash batch size**: Adjust in `etl-logs.conf` for high-volume logs
2. **Elasticsearch shards**: Daily indices automatically manage size
3. **Kibana queries**: Use index patterns with time ranges for faster searches
4. **Log retention**: Delete old indices to save disk space

## Support

For issues related to:
- **ELK configuration**: Check this README and scripts
- **ETL integration**: Check `automation/etl_logger.py`
- **Dashboard creation**: Check Kibana documentation

## Version Information

- **Elasticsearch**: 8.11.0
- **Logstash**: 8.11.0
- **Kibana**: 8.11.0
- **Docker Compose**: 3.8

All versions are compatible and tested together.
