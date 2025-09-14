#!/usr/bin/env python3
"""
E-commerce System Performance Log Generator

This script generates realistic system performance metrics that would be collected
from servers running an e-commerce platform. These logs capture resource utilization,
response times, and system health metrics that correlate with user activity and errors.

Performance log format: timestamp,metric_type,component,value,unit,metadata
"""

import random
import datetime
import json
import os
import math

class PerformanceLogGenerator:
    def __init__(self):
        # System components that generate performance metrics
        # Each component has baseline performance and different types of metrics
        self.components = {
            "web_server": {
                "metrics": {
                    "cpu_usage_percent": {"baseline": 25, "variance": 15, "max": 95, "unit": "%"},
                    "memory_usage_percent": {"baseline": 40, "variance": 20, "max": 90, "unit": "%"},
                    "request_response_time_ms": {"baseline": 150, "variance": 100, "max": 5000, "unit": "ms"},
                    "active_connections": {"baseline": 200, "variance": 150, "max": 1000, "unit": "count"},
                    "disk_io_ops_per_sec": {"baseline": 50, "variance": 30, "max": 500, "unit": "ops/sec"}
                }
            },
            "database_server": {
                "metrics": {
                    "cpu_usage_percent": {"baseline": 35, "variance": 25, "max": 95, "unit": "%"},
                    "memory_usage_percent": {"baseline": 60, "variance": 25, "max": 95, "unit": "%"},
                    "query_response_time_ms": {"baseline": 50, "variance": 200, "max": 10000, "unit": "ms"},
                    "active_connections": {"baseline": 50, "variance": 40, "max": 200, "unit": "count"},
                    "disk_usage_percent": {"baseline": 70, "variance": 10, "max": 95, "unit": "%"},
                    "queries_per_second": {"baseline": 100, "variance": 80, "max": 500, "unit": "qps"}
                }
            },
            "cache_server": {
                "metrics": {
                    "cpu_usage_percent": {"baseline": 15, "variance": 10, "max": 80, "unit": "%"},
                    "memory_usage_percent": {"baseline": 50, "variance": 30, "max": 90, "unit": "%"},
                    "hit_rate_percent": {"baseline": 85, "variance": 15, "max": 99, "unit": "%"},
                    "operations_per_second": {"baseline": 1000, "variance": 500, "max": 5000, "unit": "ops/sec"},
                    "network_throughput_mbps": {"baseline": 100, "variance": 75, "max": 1000, "unit": "mbps"}
                }
            },
            "load_balancer": {
                "metrics": {
                    "cpu_usage_percent": {"baseline": 10, "variance": 8, "max": 60, "unit": "%"},
                    "memory_usage_percent": {"baseline": 20, "variance": 15, "max": 70, "unit": "%"},
                    "requests_per_second": {"baseline": 500, "variance": 300, "max": 2000, "unit": "rps"},
                    "response_time_ms": {"baseline": 5, "variance": 10, "max": 100, "unit": "ms"},
                    "active_backend_servers": {"baseline": 4, "variance": 1, "max": 6, "unit": "count"}
                }
            },
            "application_server": {
                "metrics": {
                    "cpu_usage_percent": {"baseline": 45, "variance": 25, "max": 95, "unit": "%"},
                    "memory_usage_percent": {"baseline": 55, "variance": 25, "max": 90, "unit": "%"},
                    "thread_pool_usage_percent": {"baseline": 30, "variance": 40, "max": 95, "unit": "%"},
                    "garbage_collection_time_ms": {"baseline": 20, "variance": 80, "max": 1000, "unit": "ms"},
                    "heap_usage_percent": {"baseline": 45, "variance": 30, "max": 85, "unit": "%"}
                }
            }
        }
        
        # Time-based patterns that affect all performance metrics
        # These create realistic daily/weekly cycles in system performance
        self.time_patterns = {
            "business_hours": {
                "hours": range(9, 18),
                "load_multiplier": 1.5,
                "variance_multiplier": 1.3
            },
            "peak_evening": {
                "hours": range(18, 23),
                "load_multiplier": 2.0,
                "variance_multiplier": 1.8
            },
            "night_maintenance": {
                "hours": list(range(2, 6)),
                "load_multiplier": 0.3,
                "variance_multiplier": 0.5
            },
            "weekend": {
                "days": [5, 6],  # Saturday, Sunday
                "load_multiplier": 1.2,
                "variance_multiplier": 1.1
            }
        }
        
        # Special events that create performance anomalies
        # These help you practice detecting and responding to unusual patterns
        self.anomaly_types = {
            "traffic_spike": {
                "probability": 0.002,  # About twice per day
                "duration_minutes": (10, 60),
                "load_multiplier": (3.0, 8.0),
                "affected_components": ["web_server", "load_balancer", "database_server"]
            },
            "memory_leak": {
                "probability": 0.0005,  # About once per day
                "duration_minutes": (60, 300),
                "memory_growth_rate": 0.5,  # % per minute
                "affected_components": ["application_server", "web_server"]
            },
            "database_slowdown": {
                "probability": 0.001,  # About once per day
                "duration_minutes": (15, 120),
                "response_time_multiplier": (3.0, 10.0),
                "affected_components": ["database_server"]
            },
            "cache_invalidation": {
                "probability": 0.0008,  # About once per day
                "duration_minutes": (5, 30),
                "hit_rate_reduction": (20, 50),  # Percentage points
                "affected_components": ["cache_server"]
            }
        }
        
        # Maintain state for ongoing anomalies
        self.active_anomalies = {}
    
    def calculate_time_based_multiplier(self, timestamp: datetime.datetime) -> tuple:
        """
        Calculate load and variance multipliers based on time patterns.
        This creates realistic daily and weekly cycles in system performance.
        """
        hour = timestamp.hour
        day_of_week = timestamp.weekday()
        
        load_multiplier = 1.0
        variance_multiplier = 1.0
        
        # Apply hourly patterns
        for pattern_name, pattern in self.time_patterns.items():
            if pattern_name == "weekend":
                if day_of_week in pattern["days"]:
                    load_multiplier *= pattern["load_multiplier"]
                    variance_multiplier *= pattern["variance_multiplier"]
            else:
                if hour in pattern["hours"]:
                    load_multiplier *= pattern["load_multiplier"]
                    variance_multiplier *= pattern["variance_multiplier"]
        
        return load_multiplier, variance_multiplier
    
    def check_for_anomalies(self, timestamp: datetime.datetime):
        """
        Check if any new anomalies should start and manage existing ones.
        This creates realistic system problems that your Airflow pipeline can detect.
        """
        # Check for new anomalies
        for anomaly_type, config in self.anomaly_types.items():
            if random.random() < config["probability"]:
                # Start a new anomaly
                duration = random.randint(*config["duration_minutes"])
                end_time = timestamp + datetime.timedelta(minutes=duration)
                
                anomaly_data = {
                    "type": anomaly_type,
                    "start_time": timestamp,
                    "end_time": end_time,
                    "config": config.copy()
                }
                
                # Add type-specific parameters
                if anomaly_type == "traffic_spike":
                    anomaly_data["load_multiplier"] = random.uniform(*config["load_multiplier"])
                elif anomaly_type == "memory_leak":
                    anomaly_data["initial_memory"] = {}  # Will store baseline memory for each component
                elif anomaly_type == "database_slowdown":
                    anomaly_data["response_multiplier"] = random.uniform(*config["response_time_multiplier"])
                elif anomaly_type == "cache_invalidation":
                    anomaly_data["hit_rate_reduction"] = random.randint(*config["hit_rate_reduction"])
                
                # Generate unique ID for this anomaly
                anomaly_id = f"{anomaly_type}_{int(timestamp.timestamp())}"
                self.active_anomalies[anomaly_id] = anomaly_data
                
                print(f"Starting anomaly: {anomaly_type} at {timestamp} for {duration} minutes")
        
        # Clean up expired anomalies
        expired_anomalies = []
        for anomaly_id, anomaly_data in self.active_anomalies.items():
            if timestamp >= anomaly_data["end_time"]:
                expired_anomalies.append(anomaly_id)
                print(f"Ending anomaly: {anomaly_data['type']} at {timestamp}")
        
        for anomaly_id in expired_anomalies:
            del self.active_anomalies[anomaly_id]
    
    def apply_anomaly_effects(self, component: str, metric_name: str, 
                            base_value: float, timestamp: datetime.datetime) -> float:
        """
        Apply effects from active anomalies to the metric value.
        This simulates how real system problems affect performance metrics.
        """
        modified_value = base_value
        
        for anomaly_id, anomaly_data in self.active_anomalies.items():
            anomaly_type = anomaly_data["type"]
            config = anomaly_data["config"]
            
            # Only apply if this component is affected
            if component not in config.get("affected_components", []):
                continue
            
            if anomaly_type == "traffic_spike":
                # Increase load-related metrics
                if metric_name in ["cpu_usage_percent", "memory_usage_percent", "active_connections", 
                                 "requests_per_second", "queries_per_second"]:
                    modified_value *= anomaly_data["load_multiplier"]
                elif "response_time" in metric_name:
                    modified_value *= (anomaly_data["load_multiplier"] * 0.8)  # Response times increase with load
                    
            elif anomaly_type == "memory_leak":
                if "memory" in metric_name or "heap" in metric_name:
                    # Initialize baseline if not set
                    if component not in anomaly_data["initial_memory"]:
                        anomaly_data["initial_memory"][component] = modified_value
                    
                    # Calculate memory growth
                    minutes_elapsed = (timestamp - anomaly_data["start_time"]).total_seconds() / 60
                    growth_rate = config["memory_growth_rate"]
                    additional_memory = anomaly_data["initial_memory"][component] * growth_rate * minutes_elapsed / 100
                    modified_value = anomaly_data["initial_memory"][component] + additional_memory
                    
            elif anomaly_type == "database_slowdown":
                if component == "database_server" and "response_time" in metric_name:
                    modified_value *= anomaly_data["response_multiplier"]
                    
            elif anomaly_type == "cache_invalidation":
                if component == "cache_server" and "hit_rate" in metric_name:
                    modified_value -= anomaly_data["hit_rate_reduction"]
                    modified_value = max(5, modified_value)  # Don't go below 5% hit rate
        
        return modified_value
    
    def generate_metric_value(self, component: str, metric_name: str, metric_config: dict, 
                           timestamp: datetime.datetime, load_multiplier: float, 
                           variance_multiplier: float) -> float:
        """
        Generate a realistic metric value incorporating all factors:
        baseline, time patterns, anomalies, and natural variance.
        """
        baseline = metric_config["baseline"]
        variance = metric_config["variance"] * variance_multiplier
        max_value = metric_config["max"]
        
        # Apply time-based load patterns
        adjusted_baseline = baseline * load_multiplier
        
        # Add natural variance (using normal distribution for more realistic patterns)
        random_factor = random.normalvariate(0, variance / 3)  # 99.7% within variance range
        base_value = adjusted_baseline + random_factor
        
        # Apply anomaly effects
        final_value = self.apply_anomaly_effects(component, metric_name, base_value, timestamp)
        
        # Ensure value stays within realistic bounds
        if "usage_percent" in metric_name or "hit_rate" in metric_name:
            final_value = max(0, min(max_value, final_value))
        else:
            final_value = max(0, min(max_value, final_value))
        
        return round(final_value, 2)
    
    def format_timestamp(self, timestamp: datetime.datetime) -> str:
        """
        Format timestamp for performance logs (ISO format with milliseconds).
        """
        return timestamp.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    
    def generate_log_entry(self, timestamp: datetime.datetime) -> list:
        """
        Generate performance metrics for all components at a given timestamp.
        Returns a list of log entries (one per metric).
        """
        log_entries = []
        load_multiplier, variance_multiplier = self.calculate_time_based_multiplier(timestamp)
        formatted_time = self.format_timestamp(timestamp)
        
        # Check for anomalies at this timestamp
        self.check_for_anomalies(timestamp)
        
        for component, component_data in self.components.items():
            for metric_name, metric_config in component_data["metrics"].items():
                value = self.generate_metric_value(
                    component, metric_name, metric_config, timestamp, 
                    load_multiplier, variance_multiplier
                )
                
                # Create metadata for additional context
                metadata = {
                    "load_multiplier": round(load_multiplier, 2),
                    "active_anomalies": len(self.active_anomalies),
                    "hour": timestamp.hour
                }
                
                # Format: timestamp,metric_type,component,value,unit,metadata
                log_entry = f"{formatted_time},{metric_name},{component},{value},{metric_config['unit']},{json.dumps(metadata, separators=(',', ':'))}"
                log_entries.append(log_entry)
        
        return log_entries
    
    def generate_logs_for_time_period(self, start_time: datetime.datetime, 
                                    duration_hours: int, output_file: str, 
                                    collection_interval_minutes: int = 1):
        """
        Generate performance logs for a specified time period.
        Collection interval determines how often metrics are recorded.
        """
        print(f"Generating performance logs for {duration_hours} hours starting from {start_time}")
        print(f"Collection interval: {collection_interval_minutes} minutes")
        print(f"Output file: {output_file}")
        
        current_time = start_time
        end_time = start_time + datetime.timedelta(hours=duration_hours)
        
        with open(output_file, 'w') as f:
            # Write CSV header
            f.write("timestamp,metric_type,component,value,unit,metadata\n")
            
            while current_time < end_time:
                log_entries = self.generate_log_entry(current_time)
                
                for entry in log_entries:
                    f.write(entry + '\n')
                
                current_time += datetime.timedelta(minutes=collection_interval_minutes)
                
                # Progress indicator
                if current_time.minute % 30 == 0:
                    hours_completed = (current_time - start_time).total_seconds() / 3600
                    print(f"Progress: {hours_completed:.1f}/{duration_hours} hours completed")
                    if self.active_anomalies:
                        print(f"  Active anomalies: {list(self.active_anomalies.keys())}")
        
        print(f"Performance log generation complete! Check {output_file}")
        print(f"Total anomalies that occurred: {len([a for a in self.active_anomalies])}")

def main():
    """
    Generate sample performance logs for the e-commerce system.
    Creates realistic system metrics with time-based patterns and anomalies.
    """
    generator = PerformanceLogGenerator()
    
    # Ensure logs directory exists
    os.makedirs('../logs', exist_ok=True)
    
    # Generate performance logs for the same time period as other logs
    yesterday = datetime.datetime.now() - datetime.timedelta(days=1)
    yesterday = yesterday.replace(hour=0, minute=0, second=0, microsecond=0)
    
    generator.generate_logs_for_time_period(
        start_time=yesterday,
        duration_hours=24,
        output_file='../logs/performance.log',
        collection_interval_minutes=1  # Collect metrics every minute
    )
    
    print("\nPerformance log generation complete!")
    print("Generated files:")
    print("- ../logs/performance.log (24 hours of system metrics)")

if __name__ == "__main__":
    main()