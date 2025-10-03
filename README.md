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

### 2. Initial Setup
- Navigate to `explorations/initial-setup` notebook
- Run the **first cell** to set up the environment

### 3. First Pipeline Execution
- Execute the pipeline once to establish initial data structures

### 4. Simulate Day 2
- Return to `explorations/initial-setup` notebook
- Run the **second cell** (Day 2) to Simulate a Scenario

### 5. Simulate Day 2
- Execute the pipeline again