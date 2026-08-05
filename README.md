# CapacityGate 📡
**An Enterprise 5G Network Decision Engine built on Microsoft Fabric**

[![Demo Video](https://img.shields.io/badge/Watch_the_Demo_Video-Click_Here-red?style=for-the-badge&logo=youtube)](#)
*(Note: Replace the `#` above with the actual link to your demo video!)*

## 📖 Overview
CapacityGate is an end-to-end data engineering and real-time analytics architecture designed to automate and optimize telecommunication site capacity upgrades. 

What started as a conceptual decision-logic problem has been transformed into a fully realized platform. Instead of relying on manual spreadsheet reviews or hardcoded scripts, CapacityGate evaluates live 5G network loads against strict physical site constraints (e.g., power headroom, spectrum availability, civil works requirements) using a centralized, cloud-native decision engine.

## 🏗️ Architecture & Fabric Workloads
This project leverages the complete Microsoft Fabric SaaS ecosystem, bridging the gap between massive historical batch processing and low-latency real-time streaming:

* **Medallion Architecture (OneLake)**: Built a Bronze ➡️ Silver ➡️ Gold pipeline. PySpark notebooks ingest raw telemetry and physical site constraints, transforming them into clean Delta tables.
* **Automated Decision Engine (Data Factory)**: At the core is a Python Fabric User Data Function (UDF). Data Pipelines orchestrate daily batch runs to autonomously determine whether congested cell towers can support hardware upgrades or require human review.
* **Real-Time Telemetry & Alerting (Real-Time Intelligence)**: Live site data flows through a Fabric Eventstream into a KQL Database (Eventhouse). Materialized views calculate rolling 5-minute averages. 
* **Autonomous Triggers (Data Activator)**: Data Activator watches the KQL stream directly. If a tower breaches 80% capacity, it instantly calls the UDF to re-evaluate the site in real-time and alerts Network Ops via Teams—no manual intervention required.
* **Semantic Modeling (Data Warehouse)**: The Gold layer is modeled as a proper Star Schema using native T-SQL physical tables. The downstream Power BI semantic model reads this in **Direct Lake** mode for lightning-fast performance without scheduled refreshes.
* **Enterprise Security (Dynamic Data Masking)**: Native DDM is applied at the Warehouse engine level. Customer PII and precise tower GPS coordinates are dynamically masked. Because it is enforced at the engine level, lower-privileged analysts querying via SQL, PySpark, or Power BI are automatically restricted.

## 🚀 How to Build This Project
Want to deploy CapacityGate in your own Microsoft Fabric tenant? I have documented the entire architecture from scratch. 

The guide includes all architectural explanations ("Why we did this"), PySpark scripts, KQL queries, DAX measures, and exact UI navigation steps.

👉 **[Click here to read the full Implementation Guide](capacitygate-step-by-step-guide.md)**

## 📂 Repository Contents
* `capacitygate-step-by-step-guide.md`: The complete, phase-by-phase implementation manual.
* `generate_synthetic_data.py`: Local Python script to augment base OpenCelliD data and generate the Bronze layer CSV files.
* `stream_telemetry.py`: Python simulator that pushes live, variance-injected telemetry directly to your Fabric Eventstream endpoint.
