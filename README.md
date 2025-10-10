# LDP SCD2 Historization Demo

## Overview

This demo showcases a complete historization process using Databricks Lakeflow Declarative Pipelines (LDP) with Slowly Changing Dimensions Type 2 (SCD2). The demo was created to demonstrate and troubleshoot SCD2 implementation patterns for Databricks support.

## Architecture & Data Flow

```mermaid
flowchart LR
    SAP[("SAP Source<br/>(CDC)")]
    Bronze[("Bronze Layer<br/>Raw Data")]
    Silver[("Silver Layer<br/>+ SCD2")]
    Gold[("Gold Layer<br/>Joined Data<br/>+ SCD2 History")]
    
    SAP -->|"Extract CDC Data"| Bronze
    Bronze -->|"Apply SCD2<br/>Transformations"| Silver
    Silver -->|"Join & Preserve<br/>Historical Records"| Gold
    
    classDef sourceStyle fill:#e1f5fe,stroke:#01579b,stroke-width:2px
    classDef bronzeStyle fill:#fff3e0,stroke:#e65100,stroke-width:2px
    classDef silverStyle fill:#f3e5f5,stroke:#4a148c,stroke-width:2px
    classDef goldStyle fill:#fff8e1,stroke:#ff6f00,stroke-width:2px
    
    class SAP sourceStyle
    class Bronze bronzeStyle
    class Silver silverStyle
    class Gold goldStyle
```

## Objective

Implement a complete medallion architecture pipeline that:
- Ingests SAP Change Data Capture (CDC) from source systems
- Loads raw data into the Bronze layer
- Applies SCD2 historization logic in the Silver layer
- Joins and maintains historical data integrity in the Gold layer

## Prerequisites

- **Databricks workspace** with Unity Catalog enabled
- **Catalog**: `demo` (must exist before deployment)
- **Databricks CLI** configured for asset bundle deployment
- **Appropriate permissions** for catalog and schema operations

## Quick Start Guide

### 1. Deploy the Asset Bundle
```bash
databricks bundle deploy
```

### 2. Workflow Execution Steps

Follow this sequence to properly test the SCD2 historization:

1. **DAY 1 Setup**: Run the first cell of `initial-setup` notebook
2. **Full Refresh Pipeline**: Execute the pipeline with full refresh
3. **Run Gold SCD2 Notebook**: Execute `gold-delta-with-scd2` notebook
4. **DAY 2 Setup**: Run the second cell of `initial-setup` notebook
5. **Incremental Pipeline Run**: Execute the pipeline again
6. **Run Gold SCD2 Notebook Again**: Execute `gold-delta-with-scd2` notebook
7. **Repeat**: Continue the pattern for additional days as needed

## Known Issues & Limitations

### Current Problems

1. **Gold-Delta-With-SCD2 Not Integrated**
   - The `gold-delta-with-scd2` notebook is not integrated into the LDP
   - Must be run separately as its own job
   - Requires manual orchestration outside the pipeline

2. **Pipeline Frequency Constraint**
   - The pipeline must run exactly **once per day** for Gold Delta with SCD2 to work properly
   - Multiple runs per day or skipped days will cause issues

3. **Execution Order Dependencies**
   - Strict execution order required: **Bronze → Silver → Gold**
   - Issues occur when:
     - A day is skipped
     - Data is delayed
     - A full refresh is needed
   - No built-in mechanism to handle out-of-order execution

## Project Goals

### Demo Objective

The `gold-delta-with-scd2` notebook demonstrates the desired end result: **an SCD2-enabled gold dimension table**.

**Desired Features:**
- SCD2 historization on gold dimension
- Surrogate key implementation (approach TBD for this demo)
- Same functionality as fact tables, or alternatively
- Consider "snapshots" as a viable alternative to SCD2

### Customer Requirements

**Business Context:**
- Dashboard uses gold dimension and fact tables
- **Time-travel capability** required
- Users must be able to view the exact state of reporting from any point in the past
  - Examples: 1 week ago, 1 year ago
- **Retention period**: 2 years minimum

**Use Case:**
Enable historical reporting that accurately reflects how the data and relationships appeared at any given point in time, supporting audit requirements and trend analysis