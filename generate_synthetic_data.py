import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import random
import os

print("Loading Sri Lanka cell tower data (413.csv)...")
# Load data (the country-specific CSVs from OpenCelliD do not have headers)
col_names = ['radio', 'mcc', 'net', 'area', 'cell', 'unit', 'lon', 'lat', 'range', 'samples', 'changeable', 'created', 'updated', 'averageSignal']
df = pd.read_csv('413.csv/413.csv', names=col_names, 
                 usecols=['radio', 'mcc', 'net', 'area', 'cell', 'lon', 'lat'])

print("Sampling 500 sites from Sri Lanka data to keep file sizes manageable...")
# Take a sample of 500 sites to keep file sizes manageable for the trial
df = df.head(500).copy()
df['site_id'] = range(1, len(df) + 1)
df['site_type'] = np.random.choice(['rooftop', 'macro', 'small_cell'], size=len(df), p=[0.3, 0.6, 0.1])

print("Generating synthetic site attributes...")
# Generate synthetic attributes
df['current_load_pct'] = np.random.randint(40, 95, size=len(df))
df['spectrum_available'] = np.random.choice([True, False], size=len(df), p=[0.8, 0.2])
df['backhaul_capacity_mbps'] = np.random.choice([1000, 10000], size=len(df))
df['backhaul_required_mbps'] = df['backhaul_capacity_mbps'] * np.random.uniform(0.5, 1.1, size=len(df))
df['backhaul_spare_pct'] = ((df['backhaul_capacity_mbps'] - df['backhaul_required_mbps']) / df['backhaul_capacity_mbps'] * 100).round(1)

df['power_headroom_kw'] = np.random.randint(5, 50, size=len(df))
df['power_required_kw'] = np.random.randint(10, 40, size=len(df))
df['civil_works_required'] = np.where(df['site_type'] == 'rooftop', np.random.choice([True, False], size=len(df)), False)
df['floor_space_available'] = np.where(df['civil_works_required'], np.random.choice([True, False], size=len(df)), True)

df.to_csv('sites.csv', index=False)
print("Saved sites.csv")

print("Generating historical readings (180 days)...")
# 2. Historical Readings
readings = []
start_date = datetime.now() - timedelta(days=180)
for i in range(180):
    date = start_date + timedelta(days=i)
    # Generate daily variation
    for _, row in df.iterrows():
        load = min(100, max(0, row['current_load_pct'] + np.random.normal(0, 5)))
        readings.append({
            'site_id': row['site_id'],
            'date': date.strftime('%Y-%m-%d'),
            'load_pct': round(load, 1),
            'backhaul_usage_mbps': round(row['backhaul_required_mbps'] * (load/row['current_load_pct']), 1)
        })

pd.DataFrame(readings).to_csv('historical_readings.csv', index=False)
print("Saved historical_readings.csv")

print("Generating customer complaints...")
# 3. Complaints
complaints = []
categories = ["slow speed", "dropped connection", "no signal"]
for _, row in df.iterrows():
    # More complaints if load is high
    num_complaints = np.random.poisson(lam=(row['current_load_pct'] - 50) / 10) if row['current_load_pct'] > 50 else np.random.poisson(lam=1)
    num_complaints = max(0, num_complaints)
    for _ in range(int(num_complaints)):
        complaints.append({
            'complaint_id': f"CMP-{random.randint(10000, 99999)}",
            'site_id': row['site_id'],
            'timestamp': (datetime.now() - timedelta(days=random.randint(0, 30))).strftime('%Y-%m-%d %H:%M:%S'),
            'category': random.choice(categories),
            'sentiment': round(random.uniform(0.1, 0.4), 2) # Negative sentiment
        })
pd.DataFrame(complaints).to_csv('complaints.csv', index=False)
print("Saved complaints.csv")

print("Successfully generated all synthetic data! You can now proceed to Phase 1, Step 2.")
