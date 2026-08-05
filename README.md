<div align="center">
  
# 📡 CapacityGate
### *An Autonomous 5G Network Decision Engine built on Microsoft Fabric*

[![Microsoft Fabric](https://img.shields.io/badge/Microsoft_Fabric-0078D4?style=for-the-badge&logo=microsoft&logoColor=white)](#)
[![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)](#)
[![Power BI](https://img.shields.io/badge/Power_BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)](#)
[![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)](#)
[![SQL](https://img.shields.io/badge/T--SQL-CC292B?style=for-the-badge&logo=microsoftsqlserver&logoColor=white)](#)

<br>

[![Watch the Demo](https://img.shields.io/badge/▶_Watch_The_Video_Demo-FF0000?style=for-the-badge&logo=youtube)](https://www.linkedin.com/posts/thathsara-rajapaksha-834bb2257_microsoftfabric-dataengineering-pyspark-ugcPost-7490589614475276288-5IIG/?utm_source=share&utm_medium=member_desktop&rcm=ACoAAD9cASgBBNqtcTP6Y08zdngxLk9hIOVGYAM) 


</div>

---

## ⚡ The Vision

What if a telecommunications network could **evaluate its own health** and automatically decide when and where hardware upgrades are physically possible?

**CapacityGate** is a conceptual project transformed into a fully realized enterprise architecture. Instead of relying on manual spreadsheet reviews or isolated scripts, it evaluates live 5G network loads against strict physical constraints (power headroom, spectrum, civil works) using a centralized, cloud-native decision engine.

---

## 🧠 The Brain of the Operation

At the core of CapacityGate is a **Python User Data Function (UDF)**. This isn't just an isolated script—it is a callable, serverless rules engine hosted natively inside Microsoft Fabric. 

It serves two masters seamlessly:
1. **The Night Shift (Batch)**: A Data Pipeline orchestrating a massive PySpark job to evaluate millions of historical records across a Bronze ➡️ Silver ➡️ Gold Medallion Architecture.
2. **The First Responder (Real-Time)**: Data Activator watches live telemetry streaming through an Eventhouse and instantly triggers the exact same UDF the moment a cell tower spikes past 80% capacity.

---

## ⚙️ Decision Engine Logic (The Case Study)

The core business logic automated by this project stems from a real-world telecommunications engineering workflow. Before a cell tower is approved for a hardware capacity upgrade, it must pass a series of physical constraint checks. 

The centralized UDF programmatically evaluates the following rules:

1. **Radio Network Planning (RNP) Check**: Confirms the site's current traffic load is high enough to justify an investment (e.g., > 80% load) and that there is physical spectrum available. 
   - *Outcome*: If either of these fail, the upgrade is immediately **REJECTED**.
2. **Transmission Check**: Confirms the backhaul link (the connection from the tower back to the core network) has enough spare bandwidth to support the increased data flow. 
   - *Outcome*: A failure here doesn't stop the upgrade, but appends a **flagged prerequisite** (e.g., "Backhaul upgrade required") to the final approval.
3. **Power Check**: Confirms the site's power supply has enough headroom to support the new equipment.
   - *Outcome*: A failure here halts automated approval and flags the site as **NEEDS_REVIEW** for a human engineer.
4. **Civil Works Check**: Certain site types (like `rooftop` sites) require a check to ensure there is physical floor space available for new cabinets. 
   - *Outcome*: If floor space is missing, the site is flagged as **NEEDS_REVIEW**.

This logic is designed to be configurable. Thresholds (like the 80% load requirement) are designed to be adjusted without ever touching the underlying Python code, allowing the rules engine to scale seamlessly across different regions or telecom operators!

---

## 🏗️ Architecture Blueprint

```mermaid
graph TD
    %% Styling
    classDef bronze fill:#cd7f32,stroke:#333,stroke-width:2px,color:white;
    classDef silver fill:#c0c0c0,stroke:#333,stroke-width:2px,color:black;
    classDef gold fill:#ffd700,stroke:#333,stroke-width:2px,color:black;
    classDef engine fill:#0078D4,stroke:#333,stroke-width:2px,color:white;
    classDef realtime fill:#E25A1C,stroke:#333,stroke-width:2px,color:white;
    classDef report fill:#F2C811,stroke:#333,stroke-width:2px,color:black;

    subgraph "Data Engineering (Batch)"
        B[(Bronze CSVs)]:::bronze -->|PySpark| S[(Silver Delta)]:::silver
        S -->|Data Pipeline| UDF((Decision Engine UDF)):::engine
        UDF --> G[(Gold T-SQL Tables)]:::gold
    end

    subgraph "Real-Time Intelligence"
        T((Live Telemetry)) --> ES[Eventstream]:::realtime
        ES --> KQL[(Eventhouse / KQL)]:::realtime
        KQL -.->|Threshold > 80%| DA{Data Activator}:::realtime
        DA -->|Triggers Pipeline| UDF
    end

    G --> PBI[Power BI Direct Lake]:::report
    KQL --> RTD[Real-Time Dashboard]:::report
    
    %% Shortcuts
    S -.->|Zero-Copy Shortcut| KQL
```

---

## 🛡️ Enterprise-Grade Security
Real-world telecom data is highly confidential. CapacityGate implements **Dynamic Data Masking (DDM)** natively at the Warehouse engine level. 

Customer PII and precise tower GPS coordinates are dynamically obscured (`XXXX-XXXX`). Because it is enforced deep in the SQL engine, lower-privileged analysts querying via PySpark, SQL, or Power BI are automatically restricted—no complicated dashboard-level security required!

---

## 🛠️ Build It Yourself

Want to deploy CapacityGate in your own Microsoft Fabric tenant? I have thoroughly documented the entire architecture from scratch. 

The implementation guide includes all architectural explanations (*"Why we did this"*), PySpark scripts, KQL queries, DAX measures, and exact UI navigation steps.

👉 **[📖 Read the Full Step-by-Step Implementation Guide Here](capacitygate-step-by-step-guide.md)**

---

## 📂 Repository Contents

| File | Description |
| :--- | :--- |
| 📘 [`capacitygate-step-by-step-guide.md`](capacitygate-step-by-step-guide.md) | The complete, phase-by-phase implementation manual. |
| 🐍 `generate_synthetic_data.py` | Script to augment base OpenCelliD data and generate Bronze layer CSVs. |
| 📡 `stream_telemetry.py` | Simulator pushing live, variance-injected telemetry to your Eventstream. |

<br>

<div align="center">
  <i>Built with data engineering passion on Microsoft Fabric ☁️</i>
</div>
