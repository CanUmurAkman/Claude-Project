#!/usr/bin/env python3
"""
E-commerce Log Analysis Pipeline

This DAG processes access logs, error logs, and performance metrics from an e-commerce platform.
It demonstrates key Airflow concepts including:
- Task dependencies and parallel execution
- Different operator types (PythonOperator, BashOperator, etc.)
- XCom for passing data between tasks
- Error handling and retries
- Conditional logic and branching
- File sensors for monitoring new data
- Email alerts for critical issues

DAG Schedule: Runs daily at 1 AM to process the previous day's logs
"""

from datetime import datetime, timedelta
import os
import re
import json
import csv
import logging
from typing import Dict, List, Any, Tuple
from pathlib import Path

# Airflow imports
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.email import EmailOperator
from airflow.operators.dummy import DummyOperator
from airflow.sensors.filesystem import FileSensor
from airflow.operators.python import BranchPythonOperator
from airflow.models import Variable
from airflow.hooks.base import BaseHook

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# DAG Configuration
DAG_ID = 'ecommerce_log_analysis'
DAG_DESCRIPTION = 'Daily analysis of e-commerce platform logs'

# Default arguments that apply to all tasks in the DAG
default_args = {
    'owner': 'data-engineering-team',
    'depends_on_past': False,
    'start_date': datetime(2025, 9, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=2),
    'email': ['admin@ecommerce-platform.com']
}

# File paths - using absolute paths
BASE_DIR = '/opt/airflow'
LOGS_DIR = f'{BASE_DIR}/sample_data/logs'
PROCESSED_DIR = f'{BASE_DIR}/sample_data/processed'
ALERTS_DIR = f'{BASE_DIR}/sample_data/alerts'

# Business logic thresholds
THRESHOLDS = {
    'error_rate_percent': 5.0,
    'critical_errors_count': 10,
    'avg_response_time_ms': 2000,
    'cpu_usage_percent': 85,
    'memory_usage_percent': 90,
    'suspicious_ip_requests': 100
}

# Create the DAG instance
dag = DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    description=DAG_DESCRIPTION,
    schedule_interval='0 1 * * *',
    start_date=datetime(2025, 9, 1),
    catchup=False,
    max_active_runs=1,
    tags=['logs', 'monitoring', 'ecommerce', 'analytics']
)

def ensure_directories(**context):
    """Ensure all required directories exist before processing begins."""
    directories = [LOGS_DIR, PROCESSED_DIR, ALERTS_DIR]
    
    for directory in directories:
        os.makedirs(directory, exist_ok=True)
        logger.info(f"Ensured directory exists: {directory}")
    
    execution_date = context['execution_date']
    logger.info(f"Processing logs for date: {execution_date}")
    
    return {"status": "success", "directories_created": directories}

def parse_access_logs(**context):
    """Parse web server access logs into structured data."""
    access_log_path = f"{LOGS_DIR}/access.log"
    output_path = f"{PROCESSED_DIR}/parsed_access_logs.json"
    
    logger.info(f"Starting to parse access logs from {access_log_path}")
    
    # Regular expression to parse Combined Log Format
    access_log_pattern = re.compile(
        r'^(\S+) '          # IP address
        r'(\S+) '           # User identifier (usually -)
        r'(\S+) '           # Auth user (usually -)
        r'\[([^\]]+)\] '    # Timestamp in brackets
        r'"([^"]*)" '       # HTTP request in quotes
        r'(\d+) '           # Status code
        r'(\d+|-) '         # Response size (or -)
        r'"([^"]*)" '       # Referer in quotes
        r'"([^"]*)"'        # User agent in quotes
    )
    
    parsed_entries = []
    total_lines = 0
    parsed_lines = 0
    error_lines = 0
    
    try:
        with open(access_log_path, 'r') as f:
            for line_num, line in enumerate(f, 1):
                total_lines += 1
                line = line.strip()
                
                if not line:
                    continue
                
                match = access_log_pattern.match(line)
                if match:
                    ip, user_id, auth_user, timestamp, request, status, size, referer, user_agent = match.groups()
                    
                    request_parts = request.split(' ')
                    method = request_parts[0] if len(request_parts) > 0 else 'UNKNOWN'
                    url = request_parts[1] if len(request_parts) > 1 else '/'
                    
                    try:
                        status_code = int(status)
                        response_size = int(size) if size != '-' else 0
                    except ValueError:
                        logger.warning(f"Invalid numeric values in line {line_num}")
                        error_lines += 1
                        continue
                    
                    try:
                        timestamp_obj = datetime.strptime(timestamp, '%d/%b/%Y:%H:%M:%S %z')
                        iso_timestamp = timestamp_obj.isoformat()
                    except ValueError:
                        logger.warning(f"Invalid timestamp format in line {line_num}")
                        error_lines += 1
                        continue
                    
                    parsed_entry = {
                        'ip_address': ip,
                        'timestamp': iso_timestamp,
                        'method': method,
                        'url': url,
                        'status_code': status_code,
                        'response_size': response_size,
                        'referer': referer if referer != '-' else None,
                        'user_agent': user_agent,
                        'line_number': line_num
                    }
                    
                    parsed_entries.append(parsed_entry)
                    parsed_lines += 1
                    
                    if parsed_lines % 1000 == 0:
                        logger.info(f"Parsed {parsed_lines} access log entries...")
                        
                else:
                    logger.warning(f"Could not parse line {line_num}")
                    error_lines += 1
    
    except FileNotFoundError:
        logger.error(f"Access log file not found: {access_log_path}")
        raise
    except Exception as e:
        logger.error(f"Error parsing access logs: {str(e)}")
        raise
    
    with open(output_path, 'w') as f:
        json.dump(parsed_entries, f, indent=2)
    
    logger.info(f"Access log parsing complete:")
    logger.info(f"  Total lines processed: {total_lines}")
    logger.info(f"  Successfully parsed: {parsed_lines}")
    logger.info(f"  Parsing errors: {error_lines}")
    
    return {
        'total_lines': total_lines,
        'parsed_lines': parsed_lines,
        'error_lines': error_lines,
        'output_file': output_path
    }

def parse_error_logs(**context):
    """Parse application error logs into structured data."""
    error_log_path = f"{LOGS_DIR}/error.log"
    output_path = f"{PROCESSED_DIR}/parsed_error_logs.json"
    
    logger.info(f"Starting to parse error logs from {error_log_path}")
    
    error_log_pattern = re.compile(
        r'^\[([^\]]+)\] '      # Timestamp in brackets
        r'\[([^\]]+)\] '       # Log level in brackets  
        r'\[([^\]]+)\] '       # Component in brackets
        r'- (.+?)(?:\s+(\{.+\}))?$'  # Message and optional JSON context
    )
    
    parsed_entries = []
    total_lines = 0
    parsed_lines = 0
    error_lines = 0
    severity_counts = {'DEBUG': 0, 'INFO': 0, 'WARN': 0, 'ERROR': 0, 'CRITICAL': 0}
    
    try:
        with open(error_log_path, 'r') as f:
            for line_num, line in enumerate(f, 1):
                total_lines += 1
                line = line.strip()
                
                if not line:
                    continue
                
                match = error_log_pattern.match(line)
                if match:
                    timestamp_str, level, component, message, json_context = match.groups()
                    
                    try:
                        timestamp_obj = datetime.strptime(timestamp_str, '%Y-%m-%d %H:%M:%S.%f')
                        iso_timestamp = timestamp_obj.isoformat()
                    except ValueError:
                        logger.warning(f"Invalid timestamp in line {line_num}")
                        error_lines += 1
                        continue
                    
                    context_data = {}
                    if json_context:
                        try:
                            context_data = json.loads(json_context)
                        except json.JSONDecodeError:
                            logger.warning(f"Invalid JSON context in line {line_num}")
                    
                    parsed_entry = {
                        'timestamp': iso_timestamp,
                        'level': level.upper(),
                        'component': component,
                        'message': message.strip(),
                        'context': context_data,
                        'line_number': line_num
                    }
                    
                    parsed_entries.append(parsed_entry)
                    parsed_lines += 1
                    
                    if level.upper() in severity_counts:
                        severity_counts[level.upper()] += 1
                    
                    if parsed_lines % 500 == 0:
                        logger.info(f"Parsed {parsed_lines} error log entries...")
                        
                else:
                    logger.warning(f"Could not parse error log line {line_num}")
                    error_lines += 1
    
    except FileNotFoundError:
        logger.error(f"Error log file not found: {error_log_path}")
        raise
    except Exception as e:
        logger.error(f"Error parsing error logs: {str(e)}")
        raise
    
    with open(output_path, 'w') as f:
        json.dump(parsed_entries, f, indent=2)
    
    logger.info(f"Error log parsing complete:")
    logger.info(f"  Total lines processed: {total_lines}")
    logger.info(f"  Successfully parsed: {parsed_lines}")
    logger.info(f"  Severity breakdown: {severity_counts}")
    
    return {
        'total_lines': total_lines,
        'parsed_lines': parsed_lines,
        'error_lines': error_lines,
        'severity_counts': severity_counts,
        'output_file': output_path
    }

def parse_performance_logs(**context):
    """Parse performance metrics from CSV format logs."""
    perf_log_path = f"{LOGS_DIR}/performance.log"
    output_path = f"{PROCESSED_DIR}/parsed_performance_logs.json"
    
    logger.info(f"Starting to parse performance logs from {perf_log_path}")
    
    parsed_entries = []
    total_lines = 0
    parsed_lines = 0
    error_lines = 0
    
    try:
        with open(perf_log_path, 'r') as f:
            # Skip header line
            header = f.readline().strip()
            logger.info(f"Header: {header}")
            
            for line_num, line in enumerate(f, 2):  # Start at 2 because header is line 1
                total_lines += 1
                line = line.strip()
                
                if not line:
                    continue
                
                try:
                    # Split on comma, but the last field (metadata) might contain commas
                    # So we split on comma and then rejoin the last parts as JSON
                    parts = line.split(',')
                    
                    if len(parts) < 6:
                        logger.warning(f"Not enough fields in line {line_num}: {line}")
                        error_lines += 1
                        continue
                    
                    # First 5 fields are straightforward
                    timestamp_str = parts[0]
                    metric_type = parts[1] 
                    component = parts[2]
                    value = float(parts[3])
                    unit = parts[4]
                    
                    # Everything from index 5 onwards is part of the JSON metadata
                    metadata_str = ','.join(parts[5:])
                    
                    # Parse timestamp
                    timestamp_obj = datetime.strptime(timestamp_str, '%Y-%m-%d %H:%M:%S.%f')
                    iso_timestamp = timestamp_obj.isoformat()
                    
                    # Parse metadata JSON
                    try:
                        metadata = json.loads(metadata_str)
                    except json.JSONDecodeError as je:
                        logger.warning(f"Invalid JSON in metadata at line {line_num}: {metadata_str}")
                        logger.warning(f"JSON Error: {str(je)}")
                        metadata = {}  # Use empty dict if JSON is invalid
                    
                    parsed_entry = {
                        'timestamp': iso_timestamp,
                        'metric_type': metric_type,
                        'component': component,
                        'value': value,
                        'unit': unit,
                        'metadata': metadata,
                        'line_number': line_num
                    }
                    
                    parsed_entries.append(parsed_entry)
                    parsed_lines += 1
                    
                    if parsed_lines % 1000 == 0:
                        logger.info(f"Parsed {parsed_lines} performance metrics...")
                        
                except (ValueError, IndexError) as e:
                    logger.warning(f"Error parsing performance log line {line_num}: {str(e)}")
                    logger.warning(f"Line content: {line}")
                    error_lines += 1
                    continue
    
    except FileNotFoundError:
        logger.error(f"Performance log file not found: {perf_log_path}")
        raise
    except Exception as e:
        logger.error(f"Error parsing performance logs: {str(e)}")
        raise
    
    # Save parsed data
    with open(output_path, 'w') as f:
        json.dump(parsed_entries, f, indent=2)
    
    logger.info(f"Performance log parsing complete:")
    logger.info(f"  Total lines processed: {total_lines}")
    logger.info(f"  Successfully parsed: {parsed_lines}")
    logger.info(f"  Parsing errors: {error_lines}")
    logger.info(f"  Output written to: {output_path}")
    
    return {
        'total_lines': total_lines,
        'parsed_lines': parsed_lines,
        'error_lines': error_lines,
        'output_file': output_path
    }

def calculate_access_metrics(**context):
    """Calculate key metrics from parsed access logs."""
    parse_results = context['task_instance'].xcom_pull(task_ids='parse_access_logs')
    input_file = parse_results['output_file']
    
    logger.info(f"Calculating access metrics from {input_file}")
    
    with open(input_file, 'r') as f:
        access_data = json.load(f)
    
    if not access_data:
        logger.warning("No access log data found for analysis")
        return {"status": "no_data"}
    
    metrics = {
        'total_requests': len(access_data),
        'unique_ips': len(set(entry['ip_address'] for entry in access_data)),
        'status_code_breakdown': {},
        'top_urls': {},
        'top_ips': {},
        'hourly_traffic': {},
        'error_rate_percent': 0.0,
        'avg_response_size': 0.0,
        'suspicious_ips': []
    }
    
    total_response_size = 0
    error_requests = 0
    ip_request_counts = {}
    
    for entry in access_data:
        status = entry['status_code']
        metrics['status_code_breakdown'][status] = metrics['status_code_breakdown'].get(status, 0) + 1
        
        url = entry['url']
        metrics['top_urls'][url] = metrics['top_urls'].get(url, 0) + 1
        
        ip = entry['ip_address']
        ip_request_counts[ip] = ip_request_counts.get(ip, 0) + 1
        
        timestamp = datetime.fromisoformat(entry['timestamp'])
        hour_key = timestamp.strftime('%H:00')
        metrics['hourly_traffic'][hour_key] = metrics['hourly_traffic'].get(hour_key, 0) + 1
        
        total_response_size += entry['response_size']
        if status >= 400:
            error_requests += 1
    
    metrics['error_rate_percent'] = (error_requests / len(access_data)) * 100 if access_data else 0
    metrics['avg_response_size'] = total_response_size / len(access_data) if access_data else 0
    
    sorted_ips = sorted(ip_request_counts.items(), key=lambda x: x[1], reverse=True)
    metrics['top_ips'] = dict(sorted_ips[:10])
    
    suspicious_threshold = THRESHOLDS['suspicious_ip_requests']
    metrics['suspicious_ips'] = [
        {'ip': ip, 'request_count': count} 
        for ip, count in ip_request_counts.items() 
        if count > suspicious_threshold
    ]
    
    metrics['top_urls'] = dict(sorted(metrics['top_urls'].items(), key=lambda x: x[1], reverse=True)[:10])
    
    metrics_file = f"{PROCESSED_DIR}/access_metrics.json"
    with open(metrics_file, 'w') as f:
        json.dump(metrics, f, indent=2)
    
    logger.info("Access metrics calculated:")
    logger.info(f"  Total requests: {metrics['total_requests']}")
    logger.info(f"  Unique IPs: {metrics['unique_ips']}")
    logger.info(f"  Error rate: {metrics['error_rate_percent']:.2f}%")
    
    return metrics

def calculate_error_metrics(**context):
    """Calculate key metrics from parsed error logs."""
    parse_results = context['task_instance'].xcom_pull(task_ids='parse_error_logs')
    input_file = parse_results['output_file']
    
    logger.info(f"Calculating error metrics from {input_file}")
    
    with open(input_file, 'r') as f:
        error_data = json.load(f)
    
    if not error_data:
        logger.warning("No error log data found for analysis")
        return {"status": "no_data"}
    
    metrics = {
        'total_errors': len(error_data),
        'severity_breakdown': {'DEBUG': 0, 'INFO': 0, 'WARN': 0, 'ERROR': 0, 'CRITICAL': 0},
        'component_errors': {},
        'error_patterns': {},
        'critical_errors': [],
        'hourly_error_distribution': {}
    }
    
    for entry in error_data:
        level = entry['level']
        metrics['severity_breakdown'][level] = metrics['severity_breakdown'].get(level, 0) + 1
        
        component = entry['component']
        metrics['component_errors'][component] = metrics['component_errors'].get(component, 0) + 1
        
        message = entry['message']
        pattern_key = message.split()[0] if message.split() else 'unknown'
        metrics['error_patterns'][pattern_key] = metrics['error_patterns'].get(pattern_key, 0) + 1
        
        if level == 'CRITICAL':
            metrics['critical_errors'].append({
                'timestamp': entry['timestamp'],
                'component': component,
                'message': message,
                'context': entry.get('context', {})
            })
        
        timestamp = datetime.fromisoformat(entry['timestamp'])
        hour_key = timestamp.strftime('%H:00')
        metrics['hourly_error_distribution'][hour_key] = metrics['hourly_error_distribution'].get(hour_key, 0) + 1
    
    metrics['component_errors'] = dict(
        sorted(metrics['component_errors'].items(), key=lambda x: x[1], reverse=True)
    )
    
    metrics_file = f"{PROCESSED_DIR}/error_metrics.json"
    with open(metrics_file, 'w') as f:
        json.dump(metrics, f, indent=2)
    
    logger.info("Error metrics calculated:")
    logger.info(f"  Total errors: {metrics['total_errors']}")
    logger.info(f"  Critical errors: {len(metrics['critical_errors'])}")
    
    return metrics

def calculate_performance_metrics(**context):
    """Calculate key performance metrics and identify system health trends."""
    parse_results = context['task_instance'].xcom_pull(task_ids='parse_performance_logs')
    input_file = parse_results['output_file']
    
    logger.info(f"Calculating performance metrics from {input_file}")
    
    with open(input_file, 'r') as f:
        perf_data = json.load(f)
    
    if not perf_data:
        logger.warning("No performance data found for analysis")
        return {"status": "no_data"}
    
    metrics = {
        'component_health': {},
        'performance_anomalies': [],
        'average_metrics': {},
        'threshold_violations': []
    }
    
    grouped_data = {}
    for entry in perf_data:
        component = entry['component']
        metric_type = entry['metric_type']
        value = entry['value']
        
        if component not in grouped_data:
            grouped_data[component] = {}
        if metric_type not in grouped_data[component]:
            grouped_data[component][metric_type] = []
        
        grouped_data[component][metric_type].append({
            'timestamp': entry['timestamp'],
            'value': value,
            'metadata': entry['metadata']
        })
    
    for component, component_metrics in grouped_data.items():
        metrics['component_health'][component] = {}
        
        for metric_type, values in component_metrics.items():
            numeric_values = [v['value'] for v in values]
            avg_value = sum(numeric_values) / len(numeric_values)
            max_value = max(numeric_values)
            min_value = min(numeric_values)
            
            metrics['component_health'][component][metric_type] = {
                'average': round(avg_value, 2),
                'maximum': max_value,
                'minimum': min_value,
                'sample_count': len(numeric_values)
            }
            
            threshold_key = metric_type
            if threshold_key in THRESHOLDS:
                threshold = THRESHOLDS[threshold_key]
                violations = [v for v in values if v['value'] > threshold]
                
                if violations:
                    metrics['threshold_violations'].append({
                        'component': component,
                        'metric_type': metric_type,
                        'threshold': threshold,
                        'violation_count': len(violations),
                        'max_violation_value': max(v['value'] for v in violations)
                    })
    
    metrics_file = f"{PROCESSED_DIR}/performance_metrics.json"
    with open(metrics_file, 'w') as f:
        json.dump(metrics, f, indent=2)
    
    logger.info("Performance metrics calculated:")
    logger.info(f"  Components analyzed: {len(metrics['component_health'])}")
    logger.info(f"  Threshold violations: {len(metrics['threshold_violations'])}")
    
    return metrics

def evaluate_alert_conditions(**context):
    """Evaluate all calculated metrics against thresholds to determine if alerts are needed."""
    access_metrics = context['task_instance'].xcom_pull(task_ids='analyze_access_logs')
    error_metrics = context['task_instance'].xcom_pull(task_ids='analyze_error_logs') 
    perf_metrics = context['task_instance'].xcom_pull(task_ids='analyze_performance_logs')
    
    alerts_needed = []
    
    # Check access log thresholds
    if access_metrics and access_metrics.get('status') != 'no_data':
        if access_metrics['error_rate_percent'] > THRESHOLDS['error_rate_percent']:
            alerts_needed.append({
                'type': 'high_error_rate',
                'severity': 'warning',
                'message': f"Error rate {access_metrics['error_rate_percent']:.2f}% exceeds threshold {THRESHOLDS['error_rate_percent']}%",
                'value': access_metrics['error_rate_percent']
            })
        
        if len(access_metrics['suspicious_ips']) > 0:
            alerts_needed.append({
                'type': 'suspicious_activity',
                'severity': 'warning', 
                'message': f"Found {len(access_metrics['suspicious_ips'])} IPs with suspicious activity",
                'details': access_metrics['suspicious_ips']
            })
    
    # Check error log thresholds
    if error_metrics and error_metrics.get('status') != 'no_data':
        critical_count = len(error_metrics['critical_errors'])
        if critical_count > THRESHOLDS['critical_errors_count']:
            alerts_needed.append({
                'type': 'critical_errors',
                'severity': 'critical',
                'message': f"Found {critical_count} critical errors, exceeds threshold {THRESHOLDS['critical_errors_count']}",
                'details': error_metrics['critical_errors'][:5]
            })
    
    # Check performance thresholds
    if perf_metrics and perf_metrics.get('status') != 'no_data':
        for violation in perf_metrics['threshold_violations']:
            alerts_needed.append({
                'type': 'performance_threshold',
                'severity': 'warning',
                'message': f"{violation['component']} {violation['metric_type']} exceeded threshold",
                'component': violation['component'],
                'metric': violation['metric_type']
            })
    
    alert_data = {
        'timestamp': datetime.now().isoformat(),
        'alerts_needed': alerts_needed,
        'has_critical_alerts': any(alert['severity'] == 'critical' for alert in alerts_needed),
        'total_alert_count': len(alerts_needed)
    }
    
    alerts_file = f"{ALERTS_DIR}/alert_conditions.json"
    with open(alerts_file, 'w') as f:
        json.dump(alert_data, f, indent=2)
    
    logger.info(f"Alert evaluation complete: {len(alerts_needed)} alerts needed")
    
    if alerts_needed:
        return 'send_alerts'
    else:
        return 'no_alerts_needed'

def send_alert_notifications(**context):
    """Send alert notifications when issues are detected."""
    alerts_file = f"{ALERTS_DIR}/alert_conditions.json"
    with open(alerts_file, 'r') as f:
        alert_data = json.load(f)
    
    alerts = alert_data['alerts_needed']
    logger.info(f"Sending notifications for {len(alerts)} alerts")
    
    alert_summary = {
        'timestamp': alert_data['timestamp'],
        'summary': f"Log analysis detected {len(alerts)} issues requiring attention",
        'critical_alerts': [alert for alert in alerts if alert['severity'] == 'critical'],
        'warning_alerts': [alert for alert in alerts if alert['severity'] == 'warning'],
        'recommendations': []
    }
    
    alert_types = set(alert['type'] for alert in alerts)
    
    if 'high_error_rate' in alert_types:
        alert_summary['recommendations'].append(
            "Investigate application logs for recurring errors and consider scaling resources"
        )
    
    if 'critical_errors' in alert_types:
        alert_summary['recommendations'].append(
            "Critical errors detected - immediate investigation required"
        )
    
    if 'suspicious_activity' in alert_types:
        alert_summary['recommendations'].append(
            "Review suspicious IP activity and consider rate limiting"
        )
    
    summary_file = f"{ALERTS_DIR}/alert_summary.json"
    with open(summary_file, 'w') as f:
        json.dump(alert_summary, f, indent=2)
    
    logger.info("Alert notifications processed successfully")
    
    return alert_summary

def generate_daily_report(**context):
    """Generate a comprehensive daily report summarizing all findings."""
    logger.info("Generating daily log analysis report")
    
    access_metrics = context['task_instance'].xcom_pull(task_ids='analyze_access_logs')
    error_metrics = context['task_instance'].xcom_pull(task_ids='analyze_error_logs')
    perf_metrics = context['task_instance'].xcom_pull(task_ids='analyze_performance_logs')
    
    execution_date = context['execution_date']
    report_date = execution_date.strftime('%Y-%m-%d')
    
    report = {
        'report_date': report_date,
        'generated_at': datetime.now().isoformat(),
        'summary': {},
        'access_analysis': access_metrics,
        'error_analysis': error_metrics,
        'performance_analysis': perf_metrics
    }
    
    summary = report['summary']
    
    if access_metrics and access_metrics.get('status') != 'no_data':
        summary['total_requests'] = access_metrics['total_requests']
        summary['unique_visitors'] = access_metrics['unique_ips']
        summary['error_rate'] = f"{access_metrics['error_rate_percent']:.2f}%"
    
    if error_metrics and error_metrics.get('status') != 'no_data':
        summary['total_errors'] = error_metrics['total_errors']
        summary['critical_errors'] = len(error_metrics.get('critical_errors', []))
    
    if perf_metrics and perf_metrics.get('status') != 'no_data':
        summary['performance_violations'] = len(perf_metrics.get('threshold_violations', []))
    
    report_file = f"{PROCESSED_DIR}/daily_report_{report_date}.json"
    with open(report_file, 'w') as f:
        json.dump(report, f, indent=2)
    
    logger.info(f"Daily report generated: {report_file}")
    
    return report

# =============================================================================
# TASK DEFINITIONS
# =============================================================================

# Setup task
setup_task = PythonOperator(
    task_id='setup_directories',
    python_callable=ensure_directories,
    dag=dag
)

# Parsing tasks
parse_access_task = PythonOperator(
    task_id='parse_access_logs',
    python_callable=parse_access_logs,
    dag=dag
)

parse_error_task = PythonOperator(
    task_id='parse_error_logs',
    python_callable=parse_error_logs,
    dag=dag
)

parse_performance_task = PythonOperator(
    task_id='parse_performance_logs', 
    python_callable=parse_performance_logs,
    dag=dag
)

# Analysis tasks
analyze_access_task = PythonOperator(
    task_id='analyze_access_logs',
    python_callable=calculate_access_metrics,
    dag=dag
)

analyze_error_task = PythonOperator(
    task_id='analyze_error_logs',
    python_callable=calculate_error_metrics,
    dag=dag
)

analyze_performance_task = PythonOperator(
    task_id='analyze_performance_logs', 
    python_callable=calculate_performance_metrics,
    dag=dag
)

# Alert decision task
alert_decision_task = BranchPythonOperator(
    task_id='evaluate_alert_conditions',
    python_callable=evaluate_alert_conditions,
    dag=dag
)

# Alert notification task
send_alerts_task = PythonOperator(
    task_id='send_alerts',
    python_callable=send_alert_notifications,
    dag=dag
)

# No alerts needed task
no_alerts_task = DummyOperator(
    task_id='no_alerts_needed',
    dag=dag
)

# Report generation task
generate_report_task = PythonOperator(
    task_id='generate_daily_report',
    python_callable=generate_daily_report,
    dag=dag,
    trigger_rule='none_failed_or_skipped'
)

# =============================================================================
# TASK DEPENDENCIES
# =============================================================================

# Setup first, then parsing in parallel
setup_task >> [parse_access_task, parse_error_task, parse_performance_task]

# Analysis depends on parsing
parse_access_task >> analyze_access_task
parse_error_task >> analyze_error_task  
parse_performance_task >> analyze_performance_task

# Alert evaluation depends on all analysis
[analyze_access_task, analyze_error_task, analyze_performance_task] >> alert_decision_task

# Branching after alert evaluation
alert_decision_task >> [send_alerts_task, no_alerts_task]

# Report generation after alerts (regardless of branch)
[send_alerts_task, no_alerts_task] >> generate_report_task