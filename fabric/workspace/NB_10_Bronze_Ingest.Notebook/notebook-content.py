# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "00000000-0000-0000-0000-000000000000",
# META       "default_lakehouse_name": "APS_DXA",
# META       "default_lakehouse_workspace_id": "11111111-1111-1111-1111-111111111111"
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

landing_root = "Files/landing"      # <landing_root>/<source>/<table>/ (parquet|delta|csv)
landing_format = "parquet"
lookup_folder = "Files/lookups"     # GA4_Event_Steps.csv / GA4_Event_Results.csv
copy_from_schema = True             # fall back to an existing <source>.<table> (shortcut / mirrored)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SOURCES = [   # (source system / Incorta schema, table)
    ('apsplananalytics', 'EventParameters'),
    ('apsplananalytics', 'Events'),
    ('apsplananalytics', 'Sessions'),
    ('arieldb', 'BuybackContracts'),
    ('arieldb', 'Employers'),
    ('arieldb', 'Employments'),
    ('arieldb', 'EnrolmentsInError'),
    ('arieldb', 'Memberships'),
    ('arieldb', 'PensionAllowances'),
    ('arieldb', 'vw_ServiceTransactions'),
    ('consolidated', 'Members'),
    ('enrichment', 'MV_Postal_Zip_Code'),
    ('enrichment', 'Stats_Canada_Age_Groups'),
    ('enrichment', 'Stats_Canada_Gen_Labels'),
    ('enrichment', 'WorkForce_Age_Group'),
    ('simplified', 'ContactInfo'),
]
LOOKUPS = {'GA4_Event_Steps.csv': 'bronze.ga4_event_steps', 'GA4_Event_Results.csv': 'bronze.ga4_event_results'}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import uuid
from pyspark.sql import functions as F

batch_id = str(uuid.uuid4())
spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")

def read_landing(src, tbl):
    """1) landed files  Files/landing/<src>/<tbl>  2) optional copy of an existing <src>.<tbl> table/shortcut."""
    path = f"{landing_root}/{src}/{tbl}"
    if notebookutils.fs.exists(path):
        rdr = spark.read.format(landing_format)
        if landing_format == "csv":
            rdr = rdr.option("header", True)
        return rdr.load(path), path
    if copy_from_schema and spark.catalog.tableExists(f"{src}.{tbl}"):
        return spark.table(f"{src}.{tbl}"), f"{src}.{tbl}"
    return None, None

def to_bronze(src, tbl, target, read=None):
    df, origin = (read or read_landing)(src, tbl)
    if df is None:
        if spark.catalog.tableExists(target):
            print(f"[skip] {target}: no new landing data, keeping existing table")
            return
        raise FileNotFoundError(f"No data for {target}: expected {landing_root}/{src}/{tbl} (or table {src}.{tbl})")
    (df.withColumn("_ingest_ts", F.current_timestamp())
       .withColumn("_batch_id", F.lit(batch_id))
       .withColumn("_source", F.lit(origin))
       .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target))
    print(f"[ok] {target}: {spark.table(target).count()} rows  <- {origin}")

# upstream Incorta tables read by the transformers (raw, unmodified columns)
for src, tbl in SOURCES:
    to_bronze(src, tbl, f"bronze.{src}_{tbl.lower()}")

# GA4 lookup CSVs that Incorta read from LocalFiles (kept as raw strings in bronze)
for csv_name, target in LOOKUPS.items():
    def read_csv(_s, _t, csv_name=csv_name):
        p = f"{lookup_folder}/{csv_name}"
        return (spark.read.option("header", True).csv(p), p) if notebookutils.fs.exists(p) else (None, None)
    to_bronze(None, None, target, read=read_csv)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
