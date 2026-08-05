# Step-by-Step Implementation Guide: Microsoft Fabric "CapacityGate" Project

This document provides a comprehensive, end-to-end implementation guide for the "CapacityGate" project. This architecture automates telecom site capacity upgrades via a configurable decision engine and correlates network load with customer complaints in real-time.

Every step includes detailed instructions, exact code snippets, and UI navigation paths required to build the full architecture.

---

## Fabric Items Naming Cheat Sheet

Here are all the items you will be creating in this project and their exact names for quick reference:

| Service / Item Type | Name to Use | Purpose |
| :--- | :--- | :--- |
| **Workspace** | `CapacityGate-Fabric` | The overarching container for your project. |
| **Lakehouse** | `lh_capacitygate` | Stores raw (Bronze) and cleaned (Silver) tables. |
| **Notebook (Spark)** | `nb_ingest_bronze_to_silver` | Converts raw Bronze CSVs into Silver Delta tables. |
| **User Data Function** | `udf_capacity_evaluation` | The centralized decision engine logic. |
| **Notebook (Spark)** | `nb_batch_evaluate` | Runs the UDF over historical site data in batches. |
| **Data Pipeline** | `pl_evaluate_capacity` | Orchestrates and schedules the batch evaluation. |
| **Eventstream** | `es_livesitetelemetry` | Streams live telemetry data into the Eventhouse. |
| **Eventhouse** | `eh_capacitygate` | Engine for ingesting real-time streaming data. |
| **KQL Database** | `kql_capacitygate` | Auto-created with Eventhouse. Contains `LiveSiteMetrics` table. |
| **Materialized View** | `SitesOverThreshold5min`| Filters the KQL database for active threshold breaches. |
| **Warehouse** | `wh_capacitygate_gold` | Stores the final, dbt-modeled (Gold) data for reporting. |
| **Semantic Model** | `Capacity_Semantic_Model` | The business logic layer containing your DAX measures. |
| **Power BI Report**| `CapacityGate Overview Dashboard` | The final visual dashboard correlating load to complaints. |
| **Real-Time Dashboard**| `CapacityGate Live Monitor` | Live tracking of threshold breaches and telemetry. |
| **Python Script** | `stream_telemetry.py` | Local script simulating live telemetry ingestion. |

---

## Phase 0: Workspace & Core Items Setup

Establish the foundation for the data architecture.

> **💡 Why did we do this?** 
> To enforce environment isolation. By creating a dedicated Workspace and provisioning specific items (Lakehouse, Eventhouse, Warehouse), we lay down the physical infrastructure required to support both batch and streaming workloads seamlessly within Fabric's unified SaaS ecosystem.

1. **Create a Workspace**:
   - Go to [app.fabric.microsoft.com](https://app.fabric.microsoft.com).
   - On the left-hand navigation bar, click on **Workspaces**, then click **+ New workspace**.
   - Name it `CapacityGate-Fabric` and click **Apply**.
   - *(Enterprise Note: In a large production environment, you would typically split this into two workspaces—one for Data Engineering (Bronze/Silver) and one for Analytics (Gold)—to enforce strict access controls. For this implementation project, using a single workspace is the correct approach to streamline development and avoid cross-workspace shortcut management).*

2. **Create a Lakehouse (Bronze/Silver Layers)**:
   - Switch the persona in the bottom-left corner to **Data Engineering**.
   - Click **Lakehouse**, name it `lh_capacitygate`, and click **Create**.

3. **Create an Eventhouse (Real-Time)**:
   - Switch the persona to **Real-Time Intelligence**.
   - Click **Eventhouse**, name it `eh_capacitygate`, and click **Create**. (This automatically creates `kql_capacitygate`).

4. **Create a Warehouse (Gold Layer)**:
   - Switch the persona to **Data Warehouse**.
   - Click **Warehouse**, name it `wh_capacitygate_gold`, and click **Create**.

---

## Phase 1: Data Generation & Ingestion (Bronze → Silver)

> **💡 Why did we do this?** 
> To implement the Medallion Architecture. The Bronze layer stores raw, immutable telemetry. Using PySpark to transform this into the Silver layer ensures data quality, enforces schema validation, and saves the data as optimized Delta Parquet tables, which are highly performant for downstream reads.

### Step 1: Generate Synthetic Data Locally
Since real operational data is confidential, use the provided local Python script to augment the base OpenCelliD data.

1. Ensure `pandas` and `numpy` are installed (`pip install pandas numpy`).
2. Run the `generate_synthetic_data.py` script. This script reads the Sri Lanka cell tower dataset (`413.csv`) and generates `sites.csv`, `historical_readings.csv`, and `complaints.csv`.

### Step 2: Upload Data to Lakehouse (Bronze Layer)
1. Open your `lh_capacitygate` Lakehouse.
2. In the **Explorer** panel on the left, click the **three dots (...)** next to **Files** -> **New Subfolder**. Name it `bronze`.
3. Click the **three dots (...)** next to your new `bronze` folder -> **Upload** -> **Upload files**. Select `sites.csv`, `historical_readings.csv`, and `complaints.csv` from your local machine to upload them.

### Step 3: Clean and Save as Delta Tables (Silver Layer)
1. Click **Open notebook** -> **New notebook** in the Lakehouse. Name the notebook `nb_ingest_bronze_to_silver` in the top left corner.
2. Execute the following PySpark code to convert the CSVs into Delta tables and create the `rules_config` table:

```python
# 1. Load and Save Sites Data
df_sites = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load("Files/bronze/sites.csv")
df_sites.write.format("delta").mode("overwrite").saveAsTable("silver_sites")

# 2. Load and Save Historical Readings
df_history = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load("Files/bronze/historical_readings.csv")
df_history.write.format("delta").mode("overwrite").saveAsTable("silver_historical_readings")

# 3. Load and Save Complaints
df_complaints = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load("Files/bronze/complaints.csv")
df_complaints.write.format("delta").mode("overwrite").saveAsTable("silver_complaints")

# 4. Create Rules Configuration Table
rules_data = [
    ("any", "rnp", "current_load_pct", ">=", "80"),
    ("any", "rnp", "spectrum_available", "==", "true"),
    ("any", "transmission", "backhaul_spare_pct", ">=", "10"),
    ("any", "power", "power_headroom_kw", ">=", "power_required_kw"),
    ("rooftop", "civil_works", "floor_space_available", "==", "true")
]
columns = ["site_type", "check_type", "field", "operator", "threshold"]
df_rules = spark.createDataFrame(rules_data, schema=columns)
df_rules.write.format("delta").mode("overwrite").saveAsTable("rules_config")
print("Silver tables and rules_config created successfully.")
```

---

## Phase 2: Build the Decision Engine (User Data Function)

The core logic of the project is a reusable decision engine that dictates whether a site is approved for an upgrade.

> **💡 Why did we do this?** 
> To centralize business logic. By hosting this complex physical constraint logic as a serverless Fabric User Data Function (UDF), we create a "single source of truth". This exact same logic can now be called autonomously by Data Activator in real-time, or natively imported by PySpark for massive batch jobs, completely eliminating duplicated code.

1. Navigate to your workspace and create a new **User Data Functions** item named `udf_capacity_evaluation`.
2. Implement the following Python logic for `evaluate_capacity_upgrade`:

```python
import fabric.functions as fn
import json

udf = fn.UserDataFunctions()

@udf.function()
def evaluate_capacity_upgrade(sitedata: dict) -> dict:
    """
    Evaluates site upgrade candidacy based on RNP, Transmission, Power, and Civil parameters.
    Expects sitedata dict containing load_pct, spectrum, bh_spare, pwr_head, pwr_req, site_type, civil, floor.
    """
    site_id = sitedata.get("site_id")
    reasons = []
    decision = "APPROVED"
    
    # RNP Check (Short-circuit failure)
    if sitedata.get("load_pct", 0) < 80:
        return {"site_id": site_id, "decision": "REJECTED", "reasons": ["Load below 80% threshold"]}
    if not sitedata.get("spectrum", True):
        return {"site_id": site_id, "decision": "REJECTED", "reasons": ["No spectrum available"]}
        
    # Transmission Check (Appends prerequisite)
    if sitedata.get("bh_spare", 0) < 10:
        reasons.append("Backhaul upgrade required")
        
    # Power Check
    if sitedata.get("pwr_head", 0) < sitedata.get("pwr_req", 0):
        decision = "NEEDS_REVIEW"
        reasons.append("Insufficient power headroom")
        
    # Civil Works Check (Conditional by site_type)
    if sitedata.get("site_type") == "rooftop" and sitedata.get("civil", False) and not sitedata.get("floor", True):
        decision = "NEEDS_REVIEW"
        reasons.append("Civil works needed but no floor space")
        
    return {"site_id": site_id, "decision": decision, "reasons": reasons}
```
3. **Test the Function**:
   - Because your function is now properly recognized, the native test session will become active!
   - In the top-right corner of the screen, click the **Develop** dropdown and select **Test**.
   - This opens a Test panel on the right side. Wait a moment for the "Test session inactive" status at the bottom to turn green/active.
   - Enter the following sample JSON directly into the **Enter value** box next to the `sitedata` parameter:
     ```json
     {
       "site_id": "TWR-101",
       "load_pct": 85,
       "spectrum": true,
       "bh_spare": 5,
       "pwr_head": 100,
       "pwr_req": 50,
       "site_type": "macro"
     }
     ```
   - Click the **Test** button. You should see it return a decision of `APPROVED` but with a reason `["Backhaul upgrade required"]` in the Output area.
4. Click the green **Publish** button in the top right to save and deploy your working function.

---

## Phase 3: Batch Evaluation Pipeline

> **💡 Why did we do this?** 
> To automate large-scale historical evaluations. While real-time streaming handles immediate crises, enterprise networks contain thousands of cell towers that need periodic overnight evaluation. A Data Factory Pipeline orchestrating a PySpark Notebook is the most cost-effective and scalable way to process these massive historical datasets.

1. **Create Batch Notebook**: Create a notebook named `nb_batch_evaluate`.
2. **Execute the Evaluation**: In PySpark, map your `silver_sites` data against your decision logic. Paste and run the following code to evaluate all sites and save the output to an `evaluated_decisions` Delta table in the Lakehouse:

```python
from pyspark.sql.functions import col, current_timestamp, lit, udf
from pyspark.sql.types import StringType
import json

# Define the identical decision logic as a native PySpark UDF for high-performance batch processing
def evaluate_site(site_id, load_pct, spectrum, bh_spare, pwr_head, pwr_req, site_type, civil, floor):
    reasons = []
    decision = "APPROVED"
    
    if load_pct < 80:
        return json.dumps({"decision": "REJECTED", "reasons": ["Load below 80% threshold"]})
    if not spectrum:
        return json.dumps({"decision": "REJECTED", "reasons": ["No spectrum available"]})
        
    if bh_spare < 10:
        reasons.append("Backhaul upgrade required")
        
    if pwr_head < pwr_req:
        decision = "NEEDS_REVIEW"
        reasons.append("Insufficient power headroom")
        
    if site_type == "rooftop" and civil and not floor:
        decision = "NEEDS_REVIEW"
        reasons.append("Civil works needed but no floor space")
        
    return json.dumps({"decision": decision, "reasons": reasons})

# Register PySpark UDF
spark_udf = udf(evaluate_site, StringType())

# Load sites data
df = spark.read.table("silver_sites")

# Apply logic across the DataFrame
df_evaluated = df.withColumn("evaluation_json", spark_udf(
    col("site_id"), col("current_load_pct"), col("spectrum_available"), 
    col("backhaul_spare_pct"), col("power_headroom_kw"), col("power_required_kw"),
    col("site_type"), col("civil_works_required"), col("floor_space_available")
))

# Extract the decision and reasons from the JSON string
from pyspark.sql.functions import get_json_object
df_final = df_evaluated.select(
    col("site_id"),
    get_json_object(col("evaluation_json"), "$.decision").alias("decision"),
    get_json_object(col("evaluation_json"), "$.reasons").alias("reasons"),
    current_timestamp().alias("decided_at"),
    lit("BATCH").alias("source")
)

# Save the final decisions to a Delta table
df_final.write.format("delta").mode("overwrite").saveAsTable("evaluated_decisions")
print("Batch evaluation complete! Saved to evaluated_decisions")
```
3. **Data Pipeline Orchestration**: 
   Now that your notebook works manually, you need to automate it using a Data Factory Pipeline so it evaluates historical site data on a nightly schedule.
   - Switch your persona (bottom-left corner) to **Data Factory**.
   - Click **Data pipeline** and name it `pl_evaluate_capacity`.
   - In the pipeline canvas, go to the **Activities** tab on the top ribbon and click **Notebook**.
   - Select the new Notebook activity block on your canvas. In the bottom properties pane, go to the **Settings** tab.
   - Under the **Notebook** dropdown, select your `nb_batch_evaluate` notebook.
   - To schedule it, click **Schedule** in the top ribbon (clock icon). Turn it on, set it to run **Daily** at a specific time (e.g., midnight), and click **Apply**.
   - Finally, click the **Save** icon in the top left, or click **Run** if you want to test the orchestration immediately!

---

## Phase 4: Real-Time Streaming & Data Activator

To mirror enterprise reality, live network load dictates immediate capacity evaluation. 

> **💡 Why did we do this?** 
> To achieve proactive network management. By streaming live data directly into a KQL Database and letting Data Activator watch it, we remove the "human in the loop" for identifying network stress. When a tower spikes, the system reacts instantaneously to run the pipeline and alert engineers without waiting for the overnight batch job. 

### Step 1: Create the Eventstream
1. Navigate to **Real-Time Intelligence**.
2. Click **Eventstream** and name it `es_livesitetelemetry`.
3. Click **New source** -> **Custom App** and name it `PythonSimulator`.
4. Copy the **Connection string (Event Hub compatible)** from the Keys tab.

### Step 2: Route to Eventhouse
1. Add a **New destination** -> **Eventhouse** in the Eventstream canvas.
2. Select your `eh_capacitygate` Eventhouse. Set the destination table to `LiveSiteMetrics`.

### Step 3: Run the Telemetry Simulator
1. Open the provided `stream_telemetry.py` file.
2. Replace `EVENTSTREAM_URL` with your connection string.
3. Run the script: `python stream_telemetry.py`. The script will stream natural load variance while occasionally injecting load spikes > 80% to breach thresholds.

### Step 4: KQL Materialized View & Data Activator
1. Open `kql_capacitygate` and create a materialized view to compute the 5-minute averages:
```kusto
.create materialized-view SitesAvgLoad5min on table LiveSiteMetrics
{
    LiveSiteMetrics
    | summarize avg_load=avg(todouble(current_load_pct)) by site_id=tostring(site_id), bin(todatetime(Timestamp), 5m)
}
```
2. **Configure Data Activator via Set Alert**:
   The easiest way to link Data Activator to a KQL table or view is directly from the query window!
   - In your `kql_capacitygate` database, open a **New KQL queryset**.
   - Type in and run this query so it only outputs the sites breaching the threshold:
     ```kusto
     SitesAvgLoad5min
     | where avg_load >= 80
     ```
   - In the top ribbon (or above the results grid), click the **Set alert** button. This opens the "Add alert" pane on the right side.
   - Configure the pane exactly like this:
     - **Run query every**: `5 minutes`
     - **Condition**: Leave it as `On each event`. (Because your KQL query already filters for `>= 80`, Data Activator will trigger for every breaching site it finds).
     - **Action**: Select the **Run a Fabric item** radio button. From the dropdowns, select your `pl_evaluate_capacity` pipeline. (Data Activator cannot invoke UDFs directly, so we trigger the pipeline to instantly re-evaluate the network state).
     - **Save location -> Item**: Click the dropdown, choose **Create a new item**, and name it `da_capacity_alerts`.
   - Click **Create**. Data Activator is now live in the background!

---

## Phase 5: Gold Modeling with Fabric Views (Cloud-Native)

> **💡 Why did we do this?** 
> To prepare data for optimal reporting. The Gold layer transforms highly normalized engineer-centric data into a clean, business-friendly Star Schema (Dimension and Fact tables). By materializing these as physical tables in the Warehouse, we guarantee lightning-fast analytical queries for Power BI.

While `dbt` is a great tool for strictly governed CI/CD, configuring local ODBC drivers and WSL network boundaries can sometimes cause connection timeouts like you experienced. To keep this project entirely cloud-native and frictionless, we will build our final Semantic Layer using native T-SQL Views directly inside the Fabric Warehouse UI.

### Step 1: Create the Semantic Tables
1. Navigate to your Gold Warehouse `wh_capacitygate_gold` in the Fabric portal.
2. Click **New SQL query** in the top ribbon.
3. Paste and execute the following T-SQL script. This instantly builds your Gold layer tables natively in the Warehouse by computing the data from your Silver Lakehouse. (Using physical Tables instead of virtual Views ensures your Power BI dashboard can use Fabric's blazing-fast **Direct Lake** mode!).

```sql
-- 1. Create the Site Dimension
CREATE TABLE dim_site AS
SELECT 
    site_id, lat, lon, current_load_pct, spectrum_available,
    backhaul_spare_pct, power_headroom_kw, power_required_kw,
    site_type, civil_works_required, floor_space_available
FROM lh_capacitygate.dbo.silver_sites;
GO

-- 2. Create the Capacity Decisions Fact
CREATE TABLE fact_capacity_decision AS
SELECT 
    site_id, decision, reasons, decided_at, source
FROM lh_capacitygate.dbo.evaluated_decisions;
GO

-- 3. Create the Complaints Fact
CREATE TABLE fact_complaints AS
SELECT 
    complaint_id, site_id, timestamp, category
FROM lh_capacitygate.dbo.silver_complaints;
GO
```

4. Once executed, look at your **Explorer** panel on the left. Expand the **Tables** folder to verify that `dim_site`, `fact_capacity_decision`, and `fact_complaints` have been successfully created!

*(Enterprise Note: While we opted for cloud-native T-SQL views here to avoid local WSL driver timeouts, dbt remains a viable option if your organization requires Git-integrated CI/CD deployments).*

---

## Phase 6: Semantic Model & Power BI Dashboard

> **💡 Why did we do this?** 
> To abstract complexity and maximize performance. The Semantic Model stores DAX calculations (like Approval Rates) so they don't have to be calculated locally in the dashboard. By using **Direct Lake** mode, Power BI reads directly from the underlying OneLake Parquet files, providing the performance of Import mode without ever actually copying the data or requiring scheduled refreshes!

### Step 1: Create a Direct Lake Semantic Model
1. Open `wh_capacitygate_gold` and click **New semantic model**.
2. Name it `Capacity_Semantic_Model`. Select your modeled tables (`fact_capacity_decision`, `fact_complaints`, `dim_site`). 
3. Ensure the model utilizes **Direct Lake** mode for optimal performance over large datasets.

### Step 2: Implement DAX Measures
Create the following essential measures for business context:

```dax
Total Sites Evaluated = COUNT(fact_capacity_decision[site_id])

Approval Rate % = 
DIVIDE(
    CALCULATE(COUNT(fact_capacity_decision[site_id]), fact_capacity_decision[decision] = "APPROVED"),
    [Total Sites Evaluated],
    0
)

Sites Needing Review = 
CALCULATE(COUNT(fact_capacity_decision[site_id]), fact_capacity_decision[decision] = "NEEDS_REVIEW")

Total Complaints = COUNT(fact_complaints[complaint_id])
```

### Step 3: Build the Power BI Report
Construct the report to explicitly correlate network capacity decisions with customer experience (complaints).

1. **Headline Scorecards (Cards)**: Add Card visuals for `Approval Rate %`, `Sites Needing Review`, and `Total Complaints`.
2. **Decisions by Site Type (Donut Chart)**:
   - Legend: `dim_site[site_type]`
   - Values: Count of `fact_capacity_decision[site_id]`
3. **Reputation Correlation (Scatter Plot)** *(Crucial Visual)*:
   - Values: `dim_site[site_id]`
   - X-Axis: `dim_site[current_load_pct]`
   - Y-Axis: `Total Complaints` (Measure)
   - Legend: `fact_capacity_decision[decision]`
   - This directly visualizes which under-capacity sites are driving the highest volume of customer complaints.
4. **Geographical Breach Map (Map Visual)**:
   - Latitude/Longitude: `dim_site[lat]` / `dim_site[lon]`
   - Bubble Size: `Total Complaints`
   - Legend: `fact_capacity_decision[decision]`

Save and publish the report as `CapacityGate Overview Dashboard`.

---

## Phase 7: Real-Time Dashboard (Optional but Recommended)

A native Real-Time Dashboard allows Network Ops to monitor live telemetry and active threshold breaches instantly.

> **💡 Why did we do this?** 
> To provide immediate operational visibility. While Power BI is perfect for historical and strategic reporting, KQL Dashboards are specifically designed for low-latency, high-refresh-rate streaming data. The OneLake shortcut seamlessly joins our live data with historical static data without duplicating it.

### Step 1: Create the Dashboard
1. Navigate to your **Real-Time Intelligence** persona.
2. Select your KQL Database `kql_capacitygate`.
3. Click on **New Real-Time Dashboard** in the top ribbon and name it `CapacityGate Live Monitor`.
4. Click **New Data Source**, select your `kql_capacitygate` database, and save it.

### Step 2: Create a OneLake Shortcut for Reference Data
To map live telemetry (which only has `site_id`) to actual map coordinates, we need to join it with our Silver table. Instead of copying data, we will use Fabric's OneLake shortcut feature:
1. Open your `kql_capacitygate` database.
2. In the top ribbon, click **Get Data** -> **OneLake**.
3. Select your `lh_capacitygate` Lakehouse.
4. Check the box next to the `silver_sites` table and click **Create shortcut**.

### Step 3: Add Tile 1 - Live Load Map
1. Go back to your `CapacityGate Live Monitor` Real-Time Dashboard.
2. Click **+ Add Tile**.
3. In the query window, enter the following KQL to get the latest load per site:
```kusto
LiveSiteMetrics
| extend Timestamp = todatetime(Timestamp), current_load_pct = todouble(current_load_pct)
| summarize arg_max(Timestamp, current_load_pct) by site_id = toint(site_id)
| join kind=inner (silver_sites) on site_id
| project site_id, lat, lon, current_load_pct
```
4. Under **Visual Formatting** on the right side, change the Visual type to **Map**.
5. Set Location to `lat` and `lon`, and Bubble size/color to `current_load_pct`. 
6. Name the tile "Live Network Load Map" and click **Apply changes**.

### Step 4: Add Tile 2 - Active Threshold Breaches Feed
1. Click **+ Add Tile** again.
2. Enter the following KQL to show sites currently over the 80% threshold:
```kusto
SitesAvgLoad5min
| where avg_load >= 80
| order by avg_load desc
| take 15
```
3. Change the Visual type to **Table**.
4. Name the tile "Sites Breaching Capacity Limits (Top 15)" and click **Apply changes**.

### Step 5: Add Tile 3 - Live Load Trend (Line Chart)
1. Click **+ Add Tile**.
2. Enter the following KQL to show average load across all sites over the last hour:
```kusto
LiveSiteMetrics
| extend Timestamp = todatetime(Timestamp), current_load_pct = todouble(current_load_pct)
| where Timestamp > ago(1h)
| summarize avg(current_load_pct) by bin(Timestamp, 1m)
| render timechart
```
3. Name the tile "Average Network Load (Last Hour)" and click **Apply changes**.

Save your dashboard. As your `stream_telemetry.py` script runs, you will see this dashboard update dynamically, visualizing load spikes the moment they occur.

---

## Phase 8: Enterprise Security - Dynamic Data Masking (DDM) (Optional)

> **💡 Why did we do this?** 
> To ensure enterprise compliance and data privacy. By enforcing masking natively at the Warehouse SQL engine layer, the security rules cascade everywhere automatically. Whether an analyst queries via SQL, Spark, or views the Power BI report, they will only see the masked data, preventing PII leaks while still allowing them to analyze regional trends.

While we used synthetic data for this project because real telecom telemetry is highly confidential, in a real-world enterprise scenario you would need to strictly protect the raw telemetry and customer data. You can implement **Dynamic Data Masking (DDM)** natively in the Fabric Warehouse to obfuscate sensitive data from analysts while still allowing them to aggregate and query it.

1. Navigate to your Gold Warehouse `wh_capacitygate_gold`.
2. Click on **New SQL query**.
3. Execute the following T-SQL to mask the customer complaint IDs (showing only the last 4 digits) and the exact GPS coordinates of the cell towers (so analysts can group by region, but cannot extract the exact rooftop location):

```sql
-- Mask Customer Complaint IDs (Show only last 4 characters)
ALTER TABLE fact_complaints
ALTER COLUMN complaint_id ADD MASKED WITH (FUNCTION = 'partial(0,"XXXX-XXXX-XXXX-",4)');

-- Mask exact coordinates of the cell sites (Return a default value for unauthorized users)
ALTER TABLE dim_site
ALTER COLUMN lat ADD MASKED WITH (FUNCTION = 'default()');

ALTER TABLE dim_site
ALTER COLUMN lon ADD MASKED WITH (FUNCTION = 'default()');
```

4. Now, any user granted `SELECT` access to the Warehouse (like a BI Developer) will see the masked values. Because you are the Workspace Admin, you will automatically bypass this mask and still see the raw data!

### Step 2: How to Demo the Masking
Because Microsoft Fabric's security model is entirely cloud-native and tightly integrated with Entra ID (Azure Active Directory), traditional legacy SQL Server commands like `CREATE USER` are intentionally blocked. Furthermore, because you are the **Workspace Admin**, you inherently bypass all data masks at the engine level and will always see the raw data.

To effectively demonstrate this in a live demo, you have two options:
1. **The Dual-Account Method (Recommended)**: If you have admin rights in your tenant, create a quick test user account in Entra ID (e.g., `analyst@yourtenant.onmicrosoft.com`). Share the `CapacityGate Overview Dashboard` report with that user (granting them only Read access). Open an Incognito browser window, log in as the test user, and view the report. The dashboard visuals will automatically display the masked `XXXX` strings and zeroed-out coordinates!
2. **The Explanation Method**: Simply show the audience the T-SQL script you ran. Explain that in Fabric, DDM is applied at the engine level. This means any colleague you add to this workspace with the standard **Viewer** role is instantly subjected to these masks—whether they try to access the data via a SQL query, a Spark Notebook, or a Power BI dashboard!
