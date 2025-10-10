# Databricks notebook source
# ============================================================================
# STEP 1: SETUP - Create initial data in BRONZE layer
# ============================================================================

from pyspark.sql import Row
from datetime import datetime

catalog_name = "demo"
schema_name = "dev_severin_lindenmann_ldp_scd2_demo"
catalog_schema = f"{catalog_name}.{schema_name}"

# Initial load - Day 1
customers = [
    Row(customer_id=1, name="Alice", load_date=datetime(2025, 9, 1)),
    Row(customer_id=2, name="Bob", load_date=datetime(2025, 9, 1)),
    Row(customer_id=3, name="Carol", load_date=datetime(2025, 9, 1))
]

addresses = [
    Row(customer_id=1, address="Main St 10, Zurich", load_date=datetime(2025, 9, 1)),
    Row(customer_id=2, address="Lake Rd 5, Geneva", load_date=datetime(2025, 9, 1)),
    Row(customer_id=3, address="Hill St 8, Basel", load_date=datetime(2025, 9, 1))
]

spark.createDataFrame(customers).write.format("delta").mode("overwrite").saveAsTable(f"{catalog_schema}.customers")
spark.createDataFrame(addresses).write.format("delta").mode("overwrite").saveAsTable(f"{catalog_schema}.addresses")

print("✓ Initial data created in BRONZE layer!")
spark.sql(f"SELECT * FROM {catalog_schema}.customers ORDER BY customer_id, load_date").show()
spark.sql(f"SELECT * FROM {catalog_schema}.addresses ORDER BY customer_id, load_date").show()

# COMMAND ----------

# Day 2: Alice changed name (only this record arrives)
spark.sql(f"""
    INSERT INTO {catalog_schema}.customers 
    VALUES (1, 'Alice Smith', timestamp'2025-09-05 10:00:00')
""")
print("✓ Day 2: Alice changed name")

# COMMAND ----------

# Day 3: Bob moved (only this record arrives)
spark.sql(f"""
    INSERT INTO {catalog_schema}.addresses 
    VALUES (2, 'Park Ave 20, Bern', timestamp'2025-09-06 14:30:00')
""")
print("✓ Day 3: Bob moved")

# COMMAND ----------

# Day 4: Carol changed both (both records arrive)
spark.sql(f"""
    INSERT INTO {catalog_schema}.customers 
    VALUES (3, 'Caroline', timestamp'2025-09-07 09:15:00')
""")
spark.sql(f"""
    INSERT INTO {catalog_schema}.addresses 
    VALUES (3, 'River Rd 15, Lucerne', timestamp'2025-09-07 09:15:00')
""")
print("✓ Day 4: Carol changed name and address")

print("\n✓ Delta loads completed! Pipeline will auto-process (if continuous) or trigger manually")

print("\n=== BRONZE.CUSTOMERS (all delta loads) ===")
spark.sql(f"SELECT * FROM {catalog_schema}.customers ORDER BY customer_id, load_date").show()

print("\n=== BRONZE.ADDRESSES (all delta loads) ===")
spark.sql(f"SELECT * FROM {catalog_schema}.addresses ORDER BY customer_id, load_date").show()


# COMMAND ----------

# REVIEW 

print("\n" + "="*60)
print("QUERYING RESULTS")
print("="*60)

# Current dimension (gold layer with SCD2)
print("\n=== GOLD: Current Customer Dimension (Latest) ===")
spark.sql(f"""
    SELECT customer_id, name, address
    FROM {catalog_schema}.gold_dim_customer
    WHERE __END_AT IS NULL
    ORDER BY customer_id
""").show(truncate=False)

# Gold layer - full history
print("\n=== GOLD: Customer Dimension History (SCD2) ===")
spark.sql(f"""
    SELECT 
        customer_id,
        name,
        address,
        __START_AT as valid_from,
        __END_AT as valid_to,
        CASE WHEN __END_AT IS NULL THEN 'CURRENT' ELSE 'HISTORICAL' END as status
    FROM {catalog_schema}.gold_dim_customer
    ORDER BY customer_id, __START_AT
""").show(truncate=False)

# Silver customers - full history
print("\n=== SILVER: Customers History ===")
spark.sql(f"""
    SELECT 
        customer_id,
        name,
        __START_AT as valid_from,
        __END_AT as valid_to,
        CASE WHEN __END_AT IS NULL THEN 'CURRENT' ELSE 'HISTORICAL' END as status
    FROM {catalog_schema}.silver_customers
    ORDER BY customer_id, __START_AT
""").show(truncate=False)

# Silver addresses - full history
print("\n=== SILVER: Addresses History ===")
spark.sql(f"""
    SELECT 
        customer_id,
        address,
        __START_AT as valid_from,
        __END_AT as valid_to,
        CASE WHEN __END_AT IS NULL THEN 'CURRENT' ELSE 'HISTORICAL' END as status
    FROM {catalog_schema}.silver_addresses
    ORDER BY customer_id, __START_AT
""").show(truncate=False)

# Alice's complete history
print("\n=== Alice's History (customer_id=1) ===")
print("Name changes:")
spark.sql(f"""
    SELECT name, __START_AT, __END_AT
    FROM {catalog_schema}.silver_customers
    WHERE customer_id = 1
    ORDER BY __START_AT
""").show(truncate=False)

# Version counts
print("\n=== Version Counts ===")
spark.sql(f"""
    SELECT 
        'Customers' as table_name,
        customer_id,
        COUNT(*) as versions
    FROM {catalog_schema}.silver_customers
    GROUP BY customer_id
    HAVING COUNT(*) > 1
    
    UNION ALL
    
    SELECT 
        'Addresses' as table_name,
        customer_id,
        COUNT(*) as versions
    FROM {catalog_schema}.silver_addresses
    GROUP BY customer_id
    HAVING COUNT(*) > 1
    
    ORDER BY table_name, customer_id
""").show()

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {catalog_schema}.customers")
spark.sql(f"DROP TABLE IF EXISTS {catalog_schema}.addresses")
