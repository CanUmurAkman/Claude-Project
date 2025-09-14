# E-commerce Log Analysis Pipeline with Apache Airflow

A comprehensive data engineering project that demonstrates building intelligent log analysis systems using Apache Airflow. This project processes e-commerce application logs, extracts meaningful metrics, and provides automated alerting and reporting capabilities.

## 🎯 Project Overview

This project simulates a real-world scenario where an e-commerce platform generates multiple types of logs that need to be processed, analyzed, and monitored continuously. The pipeline automatically:

- **Parses** different log formats (access logs, error logs, performance metrics)
- **Analyzes** patterns and calculates business metrics
- **Detects** anomalies and threshold violations
- **Generates** alerts for critical issues
- **Creates** comprehensive daily reports

## 🏗 Architecture & Workflow

The pipeline follows a sophisticated multi-stage workflow:

```
┌─────────────┐    ┌─────────────────────────────────────┐
│   Setup     │    │           Parsing Phase             │
│ Directories │───▶│  ┌─────────┬─────────┬──────────┐   │
└─────────────┘    │  │ Access  │ Error   │Performance│   │
                   │  │  Logs   │  Logs   │   Logs    │   │
                   │  └─────────┴─────────┴──────────┘   │
                   └─────────────┬───────────────────────┘
                                 ▼
                   ┌─────────────────────────────────────┐
                   │          Analysis Phase             │
                   │  ┌─────────┬─────────┬──────────┐   │
                   │  │Traffic  │ Error   │Performance│   │
                   │  │Metrics  │Patterns │ Health    │   │
                   │  └─────────┴─────────┴──────────┘   │
                   └─────────────┬───────────────────────┘
                                 ▼
                   ┌─────────────────────────────────────┐
                   │        Decision Phase               │
                   │     ┌───────────────────┐           │
                   │     │Alert Evaluation   │           │
                   │     └─────────┬─────────┘           │
                   └───────────────┬─────────────────────┘
                                   ▼
         ┌─────────────────────────┴─────────────────────────┐
         ▼                                                   ▼
┌─────────────────┐                                ┌─────────────────┐
│  Send Alerts    │                                │ No Alerts       │
│                 │                                │ Needed          │
└─────────────────┘                                └─────────────────┘
         │                                                   │
         └─────────────────────┬─────────────────────────────┘
                               ▼
                   ┌─────────────────────────────────────┐
                   │        Reporting Phase              │
                   │     ┌───────────────────┐           │
                   │     │ Daily Report      │           │
                   │     │ Generation        │           │
                   │     └───────────────────┘           │
                   └─────────────────────────────────────┘
```

## 🛠 Technologies Used

### Core Technologies
- **Apache Airflow 2.8+** - Workflow orchestration and scheduling
- **Python 3.8+** - Primary programming language
- **Docker & Docker Compose** - Containerized environment
- **JSON** - Data serialization and storage
- **CSV** - Performance metrics format

### Python Libraries
- **Regular Expressions (re)** - Complex log parsing
- **datetime** - Timestamp processing and timezone handling
- **json** - Data structure serialization
- **csv** - Structured data parsing
- **pathlib** - File system operations
- **logging** - Comprehensive pipeline monitoring

### Airflow Components
- **PythonOperator** - Custom Python function execution
- **BranchPythonOperator** - Conditional workflow logic
- **DummyOperator** - Workflow placeholders
- **XCom** - Inter-task data communication
- **Task Dependencies** - Complex workflow orchestration

## 🎓 Key Learning Outcomes

This project demonstrates essential data engineering concepts:

### Airflow Mastery
- **DAG Design Patterns** - Building maintainable workflow structures
- **Task Dependencies** - Managing complex execution sequences
- **Parallel Processing** - Optimizing pipeline performance
- **Conditional Logic** - Implementing branching workflows
- **Error Handling** - Building resilient data pipelines
- **Monitoring & Logging** - Observability best practices

### Data Engineering Skills
- **Log Parsing Techniques** - Handling multiple data formats
- **Data Validation** - Ensuring data quality and consistency
- **Metrics Calculation** - Deriving business insights from raw data
- **Threshold-Based Alerting** - Proactive monitoring systems
- **Data Aggregation** - Statistical analysis and pattern detection

### Production-Ready Practices
- **Modular Design** - Separation of concerns and reusability
- **Configuration Management** - Externalized business logic
- **Progress Reporting** - Long-running task visibility
- **Graceful Degradation** - Handling partial failures
- **Documentation** - Self-documenting code practices

## 📁 Project Structure

```
airflow-log-analysis/
├── dags/
│   └── log_analysis_pipeline.py      # Main Airflow DAG
├── sample_data/
│   ├── scripts/
│   │   ├── generate_access_logs.py   # Web server log generator
│   │   ├── generate_error_logs.py    # Application error generator
│   │   └── generate_performance_logs.py # System metrics generator
│   ├── logs/                         # Generated sample logs
│   ├── processed/                    # Parsed and analyzed data
│   └── alerts/                       # Alert conditions and summaries
├── logs/                            # Airflow task logs
├── plugins/                         # Custom Airflow plugins
├── config/                          # Configuration files
└── docker-compose.yaml             # Airflow environment setup
```

## 🚀 Quick Start

### Prerequisites
- Docker and Docker Compose installed
- Python 3.8+ for log generation scripts
- 4GB+ RAM for Airflow environment

### Setup Instructions

1. **Clone and Setup Environment**
   ```bash
   git clone <repository-url>
   cd airflow-log-analysis
   mkdir -p dags logs plugins config sample_data/{scripts,logs,processed,alerts}
   ```

2. **Download Airflow Docker Configuration**
   ```bash
   curl -LfO 'https://airflow.apache.org/docs/apache-airflow/2.8.1/docker-compose.yaml'
   echo "AIRFLOW_UID=$(id -u)" > .env
   ```

3. **Initialize Airflow**
   ```bash
   docker-compose up airflow-init
   docker-compose up -d
   ```

4. **Generate Sample Data**
   ```bash
   cd sample_data/scripts
   python3 generate_access_logs.py
   python3 generate_error_logs.py
   python3 generate_performance_logs.py
   ```

5. **Deploy DAG**
   ```bash
   cp log_analysis_pipeline.py dags/
   ```

6. **Access Airflow UI**
   - Open http://localhost:8080
   - Login: airflow / airflow
   - Enable the `ecommerce_log_analysis` DAG
   - Trigger a manual run

## 📊 Sample Outputs

### Access Log Metrics
```json
{
  "total_requests": 12847,
  "unique_ips": 324,
  "error_rate_percent": 8.23,
  "top_urls": {
    "/": 1247,
    "/products": 987,
    "/search": 654
  },
  "suspicious_ips": [
    {"ip": "192.168.1.45", "request_count": 156}
  ]
}
```

### Error Analysis
```json
{
  "total_errors": 467,
  "severity_breakdown": {
    "CRITICAL": 23,
    "ERROR": 145,
    "WARN": 299
  },
  "component_errors": {
    "database": 89,
    "payment_processor": 67,
    "cache_layer": 45
  }
}
```

### Performance Insights
```json
{
  "component_health": {
    "web_server": {
      "cpu_usage_percent": {"average": 67.3, "maximum": 94.2},
      "memory_usage_percent": {"average": 54.1, "maximum": 87.8}
    }
  },
  "threshold_violations": [
    {
      "component": "database_server",
      "metric_type": "cpu_usage_percent",
      "violation_count": 12
    }
  ]
}
```

## 🔧 Configuration Options

### Business Thresholds
Adjust alerting sensitivity in `log_analysis_pipeline.py`:

```python
THRESHOLDS = {
    'error_rate_percent': 5.0,        # Alert above 5% error rate
    'critical_errors_count': 10,      # Alert after 10 critical errors
    'cpu_usage_percent': 85,          # Alert at 85% CPU usage
    'memory_usage_percent': 90,       # Alert at 90% memory usage
    'suspicious_ip_requests': 100     # Alert after 100 requests/IP
}
```

### Data Generation Parameters
Customize log patterns in the generator scripts:
- **Traffic Patterns** - Business hours, weekend multipliers
- **Error Frequencies** - Component failure rates
- **Performance Baselines** - System resource utilization

## 🎯 Real-World Applications

This project structure applies directly to:

### E-commerce Platforms
- **Transaction Monitoring** - Payment success rates, fraud detection
- **User Experience** - Page load times, conversion funnels
- **Infrastructure Health** - Resource utilization, scaling decisions

### Financial Services
- **Risk Management** - Transaction anomaly detection
- **Compliance Monitoring** - Regulatory requirement tracking
- **System Reliability** - Critical system availability monitoring

### Healthcare Systems
- **Patient Monitoring** - Vital sign trending and alerting
- **Resource Optimization** - Equipment utilization analysis
- **Compliance Tracking** - HIPAA audit trail processing

### Manufacturing Operations
- **Quality Control** - Defect rate monitoring and trending
- **Predictive Maintenance** - Equipment performance analysis
- **Supply Chain** - Logistics and inventory optimization

## 🔍 Advanced Features

### Conditional Workflow Logic
- **Dynamic Branching** - Workflow paths based on data conditions
- **Trigger Rules** - Complex task execution dependencies
- **State Management** - Handling partial pipeline failures

### Data Quality Assurance
- **Input Validation** - Malformed log entry handling
- **Missing Data Detection** - Graceful degradation strategies
- **Consistency Checks** - Cross-log correlation validation

### Monitoring & Observability
- **Progress Tracking** - Real-time pipeline status
- **Performance Metrics** - Task execution timing
- **Alert Escalation** - Severity-based notification routing

## 🤝 Contributing

This project serves as an educational foundation. Potential enhancements:

- **Database Integration** - PostgreSQL/MySQL for metric storage
- **Visualization Dashboards** - Grafana/Tableau integration
- **Real-time Processing** - Apache Kafka stream processing
- **Machine Learning** - Anomaly detection algorithms
- **Cloud Deployment** - AWS/GCP/Azure adaptation
- **API Integration** - External monitoring system connectivity

## 📚 Learning Resources

- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [Data Engineering Best Practices](https://docs.getdbt.com/guides/best-practices)
- [Log Processing Patterns](https://www.elastic.co/guide/en/beats/filebeat/current/filebeat-overview.html)
- [Monitoring System Design](https://sre.google/sre-book/monitoring-distributed-systems/)

## 📝 License

This project is open source and available under the MIT License.

---

**Built with ❤️ for Data Engineering Education**

*This project demonstrates production-ready data pipeline patterns using modern tools and best practices. Perfect for data engineers looking to master workflow orchestration and log analysis systems.*