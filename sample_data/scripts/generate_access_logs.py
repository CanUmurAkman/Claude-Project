#!/usr/bin/env python3
"""
E-commerce Access Log Generator

This script generates realistic web server access logs for an e-commerce platform.
It simulates customer browsing patterns, shopping behavior, and seasonal variations
to create logs that mirror real-world traffic patterns.

The generated logs follow the Combined Log Format, which includes:
IP address, timestamp, HTTP method, URL, status code, response size, referer, and user agent
"""

import random
import datetime
from typing import List, Tuple
import os

class EcommerceLogGenerator:
    def __init__(self):
        # Define realistic IP address ranges (simulating different geographic regions)
        # In reality, you'd see more diverse IPs, but this gives us controllable patterns
        self.ip_ranges = [
            "192.168.1",    # Simulating office/corporate users
            "10.0.0",       # Internal network users
            "172.16.0",     # VPN users
            "203.0.113",    # Public IP range 1 (documentation range, safe to use)
            "198.51.100"    # Public IP range 2 (documentation range, safe to use)
        ]
        
        # Common e-commerce URLs with realistic frequency weights
        # Higher weights mean more frequent access (simulating popular pages)
        self.urls_with_weights = [
            ("/", 100),                           # Homepage - most visited
            ("/products", 80),                    # Product listing - very popular
            ("/search", 60),                      # Search functionality - high traffic
            ("/product/laptop-dell-xps13", 40),   # Popular products
            ("/product/iphone-14-pro", 35),
            ("/product/nike-running-shoes", 30),
            ("/cart", 25),                        # Shopping cart - conversion funnel
            ("/checkout", 15),                    # Checkout process - lower volume
            ("/payment", 12),                     # Payment processing
            ("/order-confirmation", 10),          # Final step - lowest volume
            ("/api/products", 50),                # API calls for dynamic content
            ("/api/search", 30),
            ("/api/user/profile", 20),
            ("/static/css/style.css", 90),        # Static resources - frequent
            ("/static/js/app.js", 85),
            ("/static/images/logo.png", 70),
            ("/login", 40),                       # User authentication
            ("/register", 25),
            ("/account/orders", 15),              # Account management
            ("/help", 10),                        # Support pages - lower traffic
            ("/contact", 8)
        ]
        
        # HTTP status codes with realistic distribution
        # Most requests succeed (200), some not found (404), fewer server errors (500)
        self.status_codes_with_weights = [
            (200, 850),  # Success - most common
            (404, 80),   # Not found - common enough to be realistic
            (302, 30),   # Redirect - authentication, cart updates
            (500, 20),   # Server error - occasional problems
            (503, 10),   # Service unavailable - rare but important to detect
            (401, 5),    # Unauthorized - security events
            (429, 5)     # Rate limited - abuse detection scenarios
        ]
        
        # User agents representing different browsers and devices
        # This helps simulate diverse user base accessing the site
        self.user_agents = [
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120.0.0.0 Safari/537.36",
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/120.0.0.0 Safari/537.36",
            "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 Safari/604.1",
            "Mozilla/5.0 (Linux; Android 13; SM-G991B) AppleWebKit/537.36 Chrome/120.0.0.0 Mobile Safari/537.36",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:109.0) Gecko/20100101 Firefox/120.0",
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:109.0) Gecko/20100101 Firefox/120.0"
        ]
    
    def generate_ip_address(self) -> str:
        """
        Generate a realistic IP address from predefined ranges.
        This creates controlled diversity while maintaining some predictable patterns
        that make the logs useful for analysis practice.
        """
        base_range = random.choice(self.ip_ranges)
        last_octet = random.randint(1, 254)
        return f"{base_range}.{last_octet}"
    
    def generate_timestamp(self, base_time: datetime.datetime) -> str:
        """
        Generate timestamp in Combined Log Format.
        The format includes timezone information and follows the standard
        [day/month/year:hour:minute:second timezone] pattern.
        """
        return base_time.strftime("[%d/%b/%Y:%H:%M:%S +0000]")
    
    def select_weighted_item(self, items_with_weights: List[Tuple]) -> str:
        """
        Select an item from a list based on weights.
        This allows us to create realistic traffic patterns where some
        URLs or status codes are much more common than others.
        """
        items, weights = zip(*items_with_weights)
        return random.choices(items, weights=weights)[0]
    
    def generate_request_size(self, status_code: int, url: str) -> int:
        """
        Generate realistic response size based on the type of request and status.
        Different types of content have different typical sizes.
        """
        if status_code >= 400:
            return random.randint(200, 1000)  # Error pages are typically smaller
        
        if "/api/" in url:
            return random.randint(500, 5000)  # API responses vary widely
        elif url.endswith(('.css', '.js')):
            return random.randint(10000, 50000)  # Static files can be large
        elif url.endswith(('.png', '.jpg', '.gif')):
            return random.randint(5000, 100000)  # Images vary significantly
        elif url in ['/', '/products', '/search']:
            return random.randint(15000, 40000)  # HTML pages with content
        else:
            return random.randint(8000, 25000)  # Default HTML page size
    
    def simulate_traffic_patterns(self, base_time: datetime.datetime) -> int:
        """
        Adjust request frequency based on time of day and day of week.
        This creates realistic traffic patterns that mirror actual user behavior.
        Business hours see more activity, weekends have different patterns.
        """
        hour = base_time.hour
        day_of_week = base_time.weekday()  # 0 = Monday, 6 = Sunday
        
        # Base multiplier starts at 1.0
        multiplier = 1.0
        
        # Time of day patterns - people shop more during certain hours
        if 9 <= hour <= 17:  # Business hours
            multiplier *= 1.5
        elif 18 <= hour <= 22:  # Evening shopping
            multiplier *= 2.0
        elif 23 <= hour or hour <= 6:  # Late night/early morning
            multiplier *= 0.3
        
        # Weekend patterns - different shopping behavior
        if day_of_week in [5, 6]:  # Saturday and Sunday
            multiplier *= 1.3
        
        # Convert multiplier to actual request count for this time period
        base_requests_per_minute = 10
        return max(1, int(base_requests_per_minute * multiplier))
    
    def generate_log_entry(self, timestamp: datetime.datetime) -> str:
        """
        Generate a single log entry in Combined Log Format.
        This format is: IP - - [timestamp] "METHOD URL HTTP/1.1" status size "referer" "user-agent"
        """
        ip = self.generate_ip_address()
        formatted_time = self.generate_timestamp(timestamp)
        method = random.choices(['GET', 'POST', 'PUT', 'DELETE'], weights=[800, 150, 30, 20])[0]
        url = self.select_weighted_item(self.urls_with_weights)
        status = self.select_weighted_item(self.status_codes_with_weights)
        size = self.generate_request_size(status, url)
        user_agent = random.choice(self.user_agents)
        
        # Referer logic - some requests come from other pages on the site
        # This creates realistic browsing patterns
        if random.random() < 0.7:  # 70% of requests have a referer
            referer = f"https://ecommerce-site.com{random.choice([url for url, _ in self.urls_with_weights])}"
        else:
            referer = "-"  # Direct traffic or external referers
        
        # Format the complete log entry
        log_entry = f'{ip} - - {formatted_time} "{method} {url} HTTP/1.1" {status} {size} "{referer}" "{user_agent}"'
        return log_entry
    
    def generate_logs_for_time_period(self, start_time: datetime.datetime, 
                                    duration_hours: int, output_file: str):
        """
        Generate logs for a specified time period with realistic traffic patterns.
        This simulates continuous operation over hours or days.
        """
        print(f"Generating access logs for {duration_hours} hours starting from {start_time}")
        print(f"Output file: {output_file}")
        
        current_time = start_time
        end_time = start_time + datetime.timedelta(hours=duration_hours)
        
        with open(output_file, 'w') as f:
            while current_time < end_time:
                # Determine how many requests to generate for this minute
                requests_this_minute = self.simulate_traffic_patterns(current_time)
                
                for _ in range(requests_this_minute):
                    # Add some randomness to the exact timestamp within the minute
                    random_seconds = random.randint(0, 59)
                    request_time = current_time + datetime.timedelta(seconds=random_seconds)
                    
                    log_entry = self.generate_log_entry(request_time)
                    f.write(log_entry + '\n')
                
                # Move to the next minute
                current_time += datetime.timedelta(minutes=1)
                
                # Progress indicator for longer generations
                if current_time.minute % 30 == 0:
                    hours_completed = (current_time - start_time).total_seconds() / 3600
                    print(f"Progress: {hours_completed:.1f}/{duration_hours} hours completed")
        
        print(f"Log generation complete! Check {output_file}")

def main():
    """
    Main function that demonstrates how to use the log generator.
    This creates sample logs for different scenarios that you might encounter.
    """
    generator = EcommerceLogGenerator()
    
    # Create the logs directory if it doesn't exist
    os.makedirs('../logs', exist_ok=True)
    
    # Generate logs for yesterday (24 hours of data)
    yesterday = datetime.datetime.now() - datetime.timedelta(days=1)
    yesterday = yesterday.replace(hour=0, minute=0, second=0, microsecond=0)
    
    generator.generate_logs_for_time_period(
        start_time=yesterday,
        duration_hours=24,
        output_file='../logs/access.log'
    )
    
    # Generate logs with some problematic patterns for testing alerting
    print("\nGenerating special scenario logs for testing...")
    
    # Simulate a high-error period (useful for testing your alerting logic)
    problematic_time = datetime.datetime.now() - datetime.timedelta(hours=2)
    
    # Temporarily modify the status code weights to create more errors
    original_weights = generator.status_codes_with_weights
    generator.status_codes_with_weights = [
        (200, 600),  # Reduced success rate
        (404, 150),  # More 404s
        (500, 200),  # Many more server errors
        (503, 50),   # Service unavailable
        (401, 10),
        (429, 10)
    ]
    
    generator.generate_logs_for_time_period(
        start_time=problematic_time,
        duration_hours=1,
        output_file='../logs/high_error_period.log'
    )
    
    # Restore original weights
    generator.status_codes_with_weights = original_weights
    
    print("\nLog generation complete!")
    print("Generated files:")
    print("- ../logs/access.log (24 hours of normal traffic)")
    print("- ../logs/high_error_period.log (1 hour with high error rates)")

if __name__ == "__main__":
    main()