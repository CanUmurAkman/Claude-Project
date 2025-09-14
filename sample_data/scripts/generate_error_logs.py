#!/usr/bin/env python3
"""
E-commerce Application Error Log Generator

This script generates realistic application error logs that complement the access logs.
Error logs capture internal application problems that may not be visible in access logs
but are crucial for maintaining system health and user experience.

Error log format: [timestamp] [level] [component] - message [optional context]
"""

import random
import datetime
from typing import List, Dict
import os
import json

class ErrorLogGenerator:
    def __init__(self):
        # Different error severity levels with realistic frequencies
        # CRITICAL and ERROR should be rare, INFO more common
        self.log_levels_with_weights = [
            ("INFO", 400),      # Informational messages - most common
            ("WARN", 200),      # Warnings - moderately common  
            ("ERROR", 100),     # Errors - less common but significant
            ("CRITICAL", 20),   # Critical errors - rare but very important
            ("DEBUG", 80)       # Debug messages - depends on configuration
        ]
        
        # Application components that generate errors in an e-commerce system
        # Each component has different types of typical problems
        self.components = {
            "database": {
                "weight": 100,
                "error_types": [
                    "Connection timeout to primary database",
                    "Query execution time exceeded 30 seconds",
                    "Deadlock detected in transaction",
                    "Connection pool exhausted",
                    "Database disk space critical",
                    "Backup operation failed",
                    "Index corruption detected on products table",
                    "Replication lag exceeds threshold"
                ]
            },
            "payment_processor": {
                "weight": 80,
                "error_types": [
                    "Payment gateway connection refused",
                    "Invalid credit card number provided",
                    "Payment declined by bank",
                    "Credit card expired",
                    "Insufficient funds for transaction", 
                    "Payment processor API rate limit exceeded",
                    "Fraud detection triggered for transaction",
                    "Currency conversion service unavailable"
                ]
            },
            "inventory_service": {
                "weight": 70,
                "error_types": [
                    "Product stock count negative",
                    "Inventory sync with warehouse failed",
                    "Reserved inventory expired",
                    "Product price lookup failed",
                    "Category hierarchy corrupted",
                    "Barcode scanner integration error",
                    "Supplier API unreachable",
                    "Stock reservation conflict detected"
                ]
            },
            "user_auth": {
                "weight": 60,
                "error_types": [
                    "Failed login attempt from suspicious IP",
                    "Password reset token expired",
                    "JWT token validation failed", 
                    "Session timeout exceeded",
                    "Account locked due to multiple failed attempts",
                    "OAuth provider returned invalid response",
                    "Two-factor authentication code invalid",
                    "User account not found in directory"
                ]
            },
            "search_engine": {
                "weight": 50,
                "error_types": [
                    "Elasticsearch cluster unreachable",
                    "Search index rebuild failed",
                    "Query parsing error in search terms",
                    "Search timeout exceeded for complex query",
                    "Product recommendation engine offline",
                    "Autocomplete service degraded",
                    "Search analytics data pipeline failed",
                    "Faceted search configuration invalid"
                ]
            },
            "email_service": {
                "weight": 40,
                "error_types": [
                    "Order confirmation email delivery failed",
                    "SMTP server connection refused",
                    "Email template rendering error",
                    "Mailing list service unavailable",
                    "Newsletter subscription validation failed",
                    "Email bounce rate threshold exceeded",
                    "Spam filter blocking legitimate emails",
                    "Email queue processing backlog critical"
                ]
            },
            "cache_layer": {
                "weight": 90,
                "error_types": [
                    "Redis connection lost",
                    "Cache miss rate exceeding 80%",
                    "Memory cache eviction rate high",
                    "Cache serialization error",
                    "Distributed cache sync failed",
                    "Cache warming process failed",
                    "Cache TTL configuration invalid",
                    "Cache cluster node failed healthcheck"
                ]
            }
        }
        
        # Error context that provides additional debugging information
        # This simulates the kind of contextual data that helps with troubleshooting
        self.context_generators = {
            "user_id": lambda: random.randint(1000, 99999),
            "session_id": lambda: f"sess_{random.randint(100000, 999999)}",
            "order_id": lambda: f"ORD-{random.randint(10000, 99999)}",
            "product_id": lambda: f"PROD-{random.randint(1000, 9999)}",
            "request_id": lambda: f"req-{random.randint(1000000, 9999999)}",
            "ip_address": lambda: f"{random.randint(1,255)}.{random.randint(1,255)}.{random.randint(1,255)}.{random.randint(1,255)}",
            "response_time_ms": lambda: random.randint(100, 30000),
            "error_code": lambda: random.choice(["E001", "E002", "E003", "DB_001", "PAY_002", "AUTH_001"])
        }
    
    def select_weighted_component(self) -> tuple:
        """
        Select a component to generate an error for, based on realistic frequency weights.
        Some components like databases and caches generate more errors than others.
        """
        components = list(self.components.keys())
        weights = [self.components[comp]["weight"] for comp in components]
        selected_component = random.choices(components, weights=weights)[0]
        
        return selected_component, self.components[selected_component]
    
    def generate_error_context(self, component: str, error_message: str) -> Dict:
        """
        Generate contextual information that would typically accompany error logs.
        This makes the logs more realistic and useful for debugging scenarios.
        """
        context = {}
        
        # Always include a request ID for tracing
        context["request_id"] = self.context_generators["request_id"]()
        
        # Add component-specific context
        if component in ["database", "cache_layer"]:
            context["response_time_ms"] = self.context_generators["response_time_ms"]()
            
        if component in ["payment_processor", "user_auth"]:
            context["user_id"] = self.context_generators["user_id"]()
            context["session_id"] = self.context_generators["session_id"]()
            
        if component == "inventory_service":
            context["product_id"] = self.context_generators["product_id"]()
            
        if "failed" in error_message.lower() or "error" in error_message.lower():
            context["error_code"] = self.context_generators["error_code"]()
        
        # Randomly add IP address for security-related errors
        if component == "user_auth" or "suspicious" in error_message:
            context["ip_address"] = self.context_generators["ip_address"]()
            
        return context
    
    def determine_log_level(self, component: str, error_message: str) -> str:
        """
        Intelligently determine appropriate log level based on error type and component.
        Not all messages should be random - some errors are inherently more severe.
        """
        # Critical errors that should always be CRITICAL level
        critical_keywords = ["disk space critical", "cluster unreachable", "corruption", "failed healthcheck"]
        if any(keyword in error_message.lower() for keyword in critical_keywords):
            return "CRITICAL"
            
        # Error-level issues
        error_keywords = ["failed", "refused", "timeout", "expired", "invalid", "not found"]
        if any(keyword in error_message.lower() for keyword in error_keywords):
            return random.choices(["ERROR", "WARN"], weights=[70, 30])[0]
        
        # Security-related events
        if component == "user_auth" or "suspicious" in error_message.lower():
            return random.choices(["WARN", "ERROR"], weights=[60, 40])[0]
            
        # Default to weighted random selection
        levels, weights = zip(*self.log_levels_with_weights)
        return random.choices(levels, weights=weights)[0]
    
    def format_timestamp(self, timestamp: datetime.datetime) -> str:
        """
        Format timestamp in a common application log format.
        Using ISO format with milliseconds for precision.
        """
        return timestamp.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]  # Trim to milliseconds
    
    def generate_log_entry(self, timestamp: datetime.datetime) -> str:
        """
        Generate a single error log entry with realistic format and content.
        Format: [timestamp] [level] [component] - message {context}
        """
        component, component_data = self.select_weighted_component()
        error_message = random.choice(component_data["error_types"])
        log_level = self.determine_log_level(component, error_message)
        context = self.generate_error_context(component, error_message)
        formatted_time = self.format_timestamp(timestamp)
        
        # Create the main log entry
        log_entry = f"[{formatted_time}] [{log_level}] [{component}] - {error_message}"
        
        # Add context information as JSON for structured logging
        if context:
            context_json = json.dumps(context, separators=(',', ':'))  # Compact JSON
            log_entry += f" {context_json}"
            
        return log_entry
    
    def simulate_error_frequency(self, timestamp: datetime.datetime) -> int:
        """
        Simulate realistic error frequency patterns.
        More errors during high traffic periods, fewer during maintenance windows.
        """
        hour = timestamp.hour
        day_of_week = timestamp.weekday()
        
        # Base error rate (errors per 10 minutes)
        base_errors = 3
        
        # Higher error rates during peak traffic (correlates with access log patterns)
        if 9 <= hour <= 17:  # Business hours
            base_errors = int(base_errors * 1.5)
        elif 18 <= hour <= 22:  # Evening peak
            base_errors = int(base_errors * 2.0)
        elif 2 <= hour <= 6:  # Low traffic, maintenance window
            base_errors = max(1, int(base_errors * 0.5))
            
        # Weekend patterns - different error characteristics
        if day_of_week in [5, 6]:  # Weekend
            base_errors = int(base_errors * 0.8)  # Slightly fewer errors on weekends
            
        return base_errors
    
    def generate_error_burst(self, timestamp: datetime.datetime, output_file):
        """
        Generate a burst of related errors to simulate cascading failures.
        This creates realistic scenarios where one problem triggers multiple errors.
        """
        print(f"Generating error burst at {timestamp}")
        
        # Select a component for the cascading failure
        failed_component = random.choice(["database", "payment_processor", "cache_layer"])
        burst_duration_minutes = random.randint(5, 20)
        errors_per_minute = random.randint(10, 30)
        
        with open(output_file, 'a') as f:  # Append mode
            for minute_offset in range(burst_duration_minutes):
                current_time = timestamp + datetime.timedelta(minutes=minute_offset)
                
                for _ in range(errors_per_minute):
                    # Add some randomness to exact timing
                    error_time = current_time + datetime.timedelta(seconds=random.randint(0, 59))
                    
                    # Force errors from the failing component
                    component_data = self.components[failed_component]
                    error_message = random.choice(component_data["error_types"])
                    
                    # These should be high-severity errors
                    log_level = random.choices(["ERROR", "CRITICAL"], weights=[70, 30])[0]
                    context = self.generate_error_context(failed_component, error_message)
                    formatted_time = self.format_timestamp(error_time)
                    
                    log_entry = f"[{formatted_time}] [{log_level}] [{failed_component}] - {error_message}"
                    if context:
                        context_json = json.dumps(context, separators=(',', ':'))
                        log_entry += f" {context_json}"
                    
                    f.write(log_entry + '\n')
    
    def generate_logs_for_time_period(self, start_time: datetime.datetime, 
                                    duration_hours: int, output_file: str):
        """
        Generate error logs for a specified time period with realistic patterns and bursts.
        """
        print(f"Generating error logs for {duration_hours} hours starting from {start_time}")
        print(f"Output file: {output_file}")
        
        current_time = start_time
        end_time = start_time + datetime.timedelta(hours=duration_hours)
        
        with open(output_file, 'w') as f:
            while current_time < end_time:
                # Normal error generation (every 10 minutes)
                if current_time.minute % 10 == 0:
                    errors_this_period = self.simulate_error_frequency(current_time)
                    
                    for _ in range(errors_this_period):
                        # Spread errors across the 10-minute window
                        random_offset = random.randint(0, 599)  # 10 minutes in seconds
                        error_time = current_time + datetime.timedelta(seconds=random_offset)
                        
                        log_entry = self.generate_log_entry(error_time)
                        f.write(log_entry + '\n')
                
                # Occasionally generate error bursts (simulating cascading failures)
                # About 2-3 times per day on average
                if random.random() < 0.001:  # Very low probability per minute
                    self.generate_error_burst(current_time, output_file)
                
                current_time += datetime.timedelta(minutes=1)
                
                # Progress indicator
                if current_time.minute % 60 == 0:
                    hours_completed = (current_time - start_time).total_seconds() / 3600
                    print(f"Progress: {hours_completed:.1f}/{duration_hours} hours completed")
        
        print(f"Error log generation complete! Check {output_file}")

def main():
    """
    Generate sample error logs for the e-commerce application.
    Creates both normal operational errors and some burst scenarios.
    """
    generator = ErrorLogGenerator()
    
    # Ensure logs directory exists
    os.makedirs('../logs', exist_ok=True)
    
    # Generate error logs for the same time period as access logs
    yesterday = datetime.datetime.now() - datetime.timedelta(days=1)
    yesterday = yesterday.replace(hour=0, minute=0, second=0, microsecond=0)
    
    generator.generate_logs_for_time_period(
        start_time=yesterday,
        duration_hours=24,
        output_file='../logs/error.log'
    )
    
    print("\nError log generation complete!")
    print("Generated files:")
    print("- ../logs/error.log (24 hours of application errors)")

if __name__ == "__main__":
    main()