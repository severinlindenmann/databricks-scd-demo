import dlt
from pyspark.sql.functions import *

catalog_name = spark.conf.get("catalog_name")
schema_name = spark.conf.get("schema_name")

# ===== Read bronze data as streams =====

@dlt.table(name="bronze_customers_stream")
def bronze_customers_stream():
    return spark.readStream.table(f"{catalog_name}.{schema_name}.customers")

@dlt.table(name="bronze_addresses_stream")
def bronze_addresses_stream():
    return spark.readStream.table(f"{catalog_name}.{schema_name}.addresses")

# ===== SILVER: Apply SCD2 to each table separately =====

# Customers with SCD2
dlt.create_streaming_table(name="silver_customers")

dlt.apply_changes(
    target="silver_customers",
    source="bronze_customers_stream",
    keys=["customer_id"],
    sequence_by="load_date",
    stored_as_scd_type="2"
)

# Addresses with SCD2
dlt.create_streaming_table(name="silver_addresses")

dlt.apply_changes(
    target="silver_addresses",
    source="bronze_addresses_stream",
    keys=["customer_id"],
    sequence_by="load_date",
    stored_as_scd_type="2"
)

# ===== GOLD: Join silver tables and apply SCD2 =====

@dlt.table(name="gold_customer_joined")
def gold_customer_joined():
    # Read current records from silver (for joining)
    customers = (
        dlt.read("silver_customers")
        .filter(col("__END_AT").isNull())
        .select(
            "customer_id", 
            "name",
            col("__START_AT").alias("customer_start")
        )
    )
    
    addresses = (
        dlt.read("silver_addresses")
        .filter(col("__END_AT").isNull())
        .select(
            "customer_id", 
            "address",
            col("__START_AT").alias("address_start")
        )
    )
    
    # Join and use the latest timestamp for sequencing
    return (
        customers.join(addresses, "customer_id", "inner")
        .select(
            "customer_id",
            "name",
            "address",
            greatest(col("customer_start"), col("address_start")).alias("update_ts")
        )
    )

# Apply SCD2 to the joined gold table
dlt.create_streaming_table(name="gold_dim_customer")

dlt.apply_changes(
    target="gold_dim_customer",
    source="gold_customer_joined",
    keys=["customer_id"],
    sequence_by="update_ts",
    stored_as_scd_type="2"
)


