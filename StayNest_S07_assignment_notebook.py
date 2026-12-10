# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # StayNest - Session 7 Assignment (Delta Lake & Lakehouse)
# MAGIC Work through the 8 tasks in order. Read the Assignment Questions PDF for the full
# MAGIC detail and acceptance criteria. Fill each `# TODO` cell, run it, and keep the output
# MAGIC visible. Runs on Databricks Free Edition (serverless).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Section 0 - Setup (already done for you)
# MAGIC Upload `bookings.csv`, `hotels.csv`, `bookings_updates.csv` to a Volume, set `BASE`,
# MAGIC `CATALOG`, `SCHEMA`, and run this cell. Expect 12000 / 200 / 200.

# COMMAND ----------

BASE    = "/Volumes/workspace/default/staynestvolume2"
CATALOG = "workspace"
SCHEMA  = "default"
FQN = lambda name: f"{CATALOG}.{SCHEMA}.{name}"

read_csv = lambda name: (spark.read
    .option("header", True).option("inferSchema", True)
    .csv(f"{BASE}/{name}.csv"))

bookings_df = read_csv("bookings")
hotels_df   = read_csv("hotels")
updates_df  = read_csv("bookings_updates")

print(f"bookings: {bookings_df.count()}, hotels: {hotels_df.count()}, "
      f"updates: {updates_df.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 1 - Read the plan and force a broadcast join
# MAGIC Join bookings to hotels and call `.explain()` to see the plan. Then force a
# MAGIC broadcast join with `broadcast(hotels_df)` and `.explain()` again. In a comment,
# MAGIC say which join each plan used and why broadcast avoids a shuffle.
# MAGIC (Tip: hotels also has a `city` column, so `hotels_df.drop("city")` before joining.)

# COMMAND ----------

# TODO
hotels_clean_df=hotels_df.drop("city")
bookings_df1=bookings_df.join(hotels_df,on="hotel_id",how="inner")
bookings_df1.explain()

# COMMAND ----------

auto = bookings_df.join(hotels_clean_df, on="hotel_id")
auto.explain()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 2 - Create a Delta table, then read its history
# MAGIC Write `bookings_df` as a managed Delta table with `saveAsTable`. Then create some
# MAGIC history: run an `UPDATE` (set pending to completed) and a `DELETE` (remove
# MAGIC cancelled). Show `DESCRIBE HISTORY` and point out the versioned commits.

# COMMAND ----------

# TODO
# ═══ Write ════════════════════════════════════════════════════
(bookings_df.write.mode("overwrite")
            .format("delta")
            .saveAsTable(FQN("staynest_bookings")))


# COMMAND ----------

spark.sql(f"""update {FQN('staynest_bookings') }
              set status='completed' 
              where status='pending'""")
spark.sql(f"""delete from {FQN('staynest_bookings')}
              where status='cancelled'""")

# COMMAND ----------

history_df=spark.sql(f"""describe history {FQN('staynest_bookings')}""")
display(history_df)

# COMMAND ----------

(history_df.select( "version",
    "timestamp",
    "operation"
).show(truncate=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 3 - Time travel and RESTORE
# MAGIC Read the table as it was at **version 0** (before your UPDATE and DELETE) and show
# MAGIC its count. Then `RESTORE` the table to version 0 and confirm the count is back.
# MAGIC Show that RESTORE appears as a new commit in the history.

# COMMAND ----------

# TODO
version0_df=spark.read.format("delta").option("versionAsOf",0).table(FQN('staynest_bookings'))
print("version0 count:",version0_df.count())

# COMMAND ----------

spark.sql(f"""restore table {FQN('staynest_bookings')} to version as of 0""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 4 - OPTIMIZE and ZORDER
# MAGIC Run `OPTIMIZE` on your Delta table to compact files. Then run
# MAGIC `OPTIMIZE ... ZORDER BY (city)`. In a comment, say what OPTIMIZE does and why
# MAGIC `city` is a good ZORDER column but `status` would not be.

# COMMAND ----------

# TODO
result=spark.sql(f"""OPTIMIZE {FQN('staynest_bookings')}""")
result.show(truncate=False)

# COMMAND ----------

result=spark.sql(f"""optimize {FQN('staynest_bookings')}
             zorder by (city)""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 5 - Bronze: land the raw data
# MAGIC Write the raw bookings to a `bronze_bookings` Delta table, keeping every row and
# MAGIC adding an `ingested_at` timestamp column.

# COMMAND ----------

# TODO
from pyspark.sql.functions import current_timestamp
# ── Ingest raw CSV → Bronze Delta with metadata ──
bronze_bookings=(spark.read.csv(f"{BASE}/bookings.csv",
                                header=True, inferSchema=True)
    .withColumn("_ingested_at", current_timestamp())
)
bronze_bookings.write.mode("overwrite").format("delta").saveAsTable(FQN('bronze_bookings'))
print(f"✅ Bronze table created: {FQN('bronze_bookings')}")
spark.table(FQN("bronze_bookings")).show(3, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 6 - Silver: clean and conform
# MAGIC Build `silver_bookings` from bronze: keep only completed bookings and join the
# MAGIC hotel dimension to add `category`, `star_rating`, and the hotel name. Drop the
# MAGIC duplicate `city` from the hotel side so the join has a single `city`.

# COMMAND ----------


from pyspark.sql.functions import col

# Step 1: Read Bronze table
bronze_bookings = spark.table(FQN("bronze_bookings"))

# Step 2: Clean hotel dimension
hotels_clean_df = hotels_df.drop("city")

# Step 3: Filter completed bookings and join hotel details
silver_bookings = (
    bronze_bookings
    .filter(col("status") == "completed")
    .join(hotels_clean_df, on="hotel_id", how="inner")
    .select(
        "booking_id",
        "customer_id",
        "hotel_id",
        "booking_date",
        "city",
        "nights",
        "amount",
        "status",
        "hotel_name",
        "category",
        "star_rating"
    )
)

# Step 4: Save Silver Delta table
(silver_bookings.write
    .mode("overwrite")
    .format("delta")
    .saveAsTable(FQN("silver_bookings"))
)

# Step 5: Compare row counts
print(f"Bronze: {bronze_bookings.count():,} rows")
print(f"Silver: {silver_bookings.count():,} rows")

display(silver_bookings)

                  

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 7 - Gold: business-ready aggregate
# MAGIC From silver, build a `gold_city_revenue` Delta table: bookings and total revenue
# MAGIC per city, ordered by revenue.

# COMMAND ----------

# TODO
from pyspark.sql.functions import col

# Step 1: Read Silver table
silver_bookings_df = spark.table(FQN("silver_bookings"))

# Step 2: Group by city and calculate metrics
gold_city_revenue_df=spark.sql(f"""SELECT city, COUNT(booking_id) as total_booking, SUM(amount) as total_revenue FROM {FQN('silver_bookings')} GROUP BY city ORDER BY total_revenue DESC""")

# Step 3: Save as Gold Delta table
(gold_city_revenue_df.write
                     .mode("overwrite")
                     .format("delta")
                     .saveAsTable(FQN("gold_city_revenue")))
# Step 4: Display gold table
display(gold_city_revenue_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 8 - Incremental load with MERGE
# MAGIC You have today's batch in `updates_df` (150 changed bookings + 50 new ones).
# MAGIC `MERGE` it into your Delta table: update matched booking_ids, insert new ones, in
# MAGIC one command. Report the row count before and after (it should grow by the 50 new).

# COMMAND ----------

BASE = "/Volumes/workspace/default/staynestvolume2"

read_csv = lambda name: (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(f"{BASE}/{name}.csv")
)

# COMMAND ----------



#TODO
from delta.tables import DeltaTable

# Step 1: Read today's incremental batch
update_df = read_csv("bookings_updates")

# Step 2: Target Delta table
target_table = FQN("staynest_bookings")

# Step 3: Count before MERGE
before_count = spark.table(target_table).count()

# Step 4: Create temporary view
update_df.createOrReplaceTempView("updates_batch")

# Step 5: Merge incremental data
spark.sql(f"""
    MERGE INTO {target_table} AS t
    USING updates_batch AS s
    ON t.booking_id = s.booking_id

    WHEN MATCHED THEN
        UPDATE SET *

    WHEN NOT MATCHED THEN
        INSERT *
""")

# Step 6: Count after MERGE
after_count = spark.table(target_table).count()

# Step 7: Display results
print(f"Before MERGE: {before_count:,}")
print(f"After MERGE : {after_count:,}")
print(f"New records : {after_count - before_count:,}")
