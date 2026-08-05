import pandas as pd
import numpy as np
import time
import json
import random
from datetime import datetime
from azure.eventhub import EventHubProducerClient, EventData

# ==========================================
# CONFIGURATION
# ==========================================
EVENTSTREAM_URL = "Endpoint=sb://..."

print("Loading baseline site data...")
try:
    df_sites = pd.read_csv('sites.csv')
except FileNotFoundError:
    print("Error: sites.csv not found. Please ensure it is in the same directory.")
    exit(1)

# Extract essential base stats to generate realistic streaming variations
sites = df_sites[['site_id', 'current_load_pct', 'backhaul_required_mbps']].to_dict('records')

print(f"Starting real-time telemetry stream for {len(sites)} sites...")
print(f"Target Endpoint: {EVENTSTREAM_URL.split(';')[0]}")
print("Press Ctrl+C to stop the stream.")
print("-" * 50)

try:
    # Initialize the Event Hub Client using the connection string
    producer = EventHubProducerClient.from_connection_string(conn_str=EVENTSTREAM_URL)
    
    with producer:
        while True:
            # Pick a random subset of 10 sites to send updates for in this batch
            batch_sites = random.sample(sites, 10)
            event_data_batch = producer.create_batch()
            
            for site in batch_sites:
                base_load = site['current_load_pct']
                base_backhaul = site['backhaul_required_mbps']
                
                # Normal variance: +/- 5%
                current_load = min(100.0, max(0.0, base_load + random.uniform(-5, 5)))
                
                # Artificial Spike Event: 5% chance a site suddenly spikes above 85% load
                if random.random() < 0.05:
                    current_load = random.uniform(82.0, 98.0)
                
                # Correlate backhaul usage to the new load percentage
                current_backhaul = round(base_backhaul * (current_load / base_load), 1) if base_load > 0 else base_backhaul
                
                payload = {
                    "site_id": site['site_id'],
                    "Timestamp": datetime.utcnow().isoformat() + "Z",
                    "current_load_pct": round(current_load, 1),
                    "backhaul_usage_mbps": current_backhaul,
                    "power_draw_kw": round(random.uniform(5.0, 25.0), 1)
                }
                
                # Add the payload to the batch
                event_data_batch.add(EventData(json.dumps(payload)))
                print(f"Queued Site {site['site_id']:>4} | Load: {current_load:>5.1f}%")
                
            # Send the batch of events to the event hub
            producer.send_batch(event_data_batch)
            print(">>> Batch successfully sent to Fabric Eventstream!")
            
            # Wait 3 seconds before next batch
            time.sleep(3)

except KeyboardInterrupt:
    print("\nTelemetry stream stopped by user.")
except Exception as e:
    print(f"\nFailed to connect or send data: {e}")
