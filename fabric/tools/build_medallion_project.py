"""Generate the medallion (bronze / silver / gold) Fabric project from the Incorta XML export.

Run from anywhere:  python fabric/tools/build_medallion_project.py
Re-runnable: overwrites everything under fabric/workspace.

Lakehouse APS_DXA (schema-enabled)
  bronze : raw copies of the upstream Incorta source tables (+ audit columns) and the two GA4 CSV lookups
  silver : the 6 Incorta SQL transformers (342_loader.xml) + typed lookups, incremental where Incorta was
  gold   : the business views of schema APS_Digital_Experience_Analytics (341_schema.xml), formulas translated
"""
import json
import re
import shutil
import uuid
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "fabric" / "workspace"
LH_NAME = "APS_DXA"
LH_PLACEHOLDER = "00000000-0000-0000-0000-000000000000"   # replaced by parameter.yml at deploy
WS_PLACEHOLDER = "11111111-1111-1111-1111-111111111111"

# Incorta upstream schema -> bronze table prefix
SOURCE_SCHEMAS = {
    "APSPlanAnalytics_Schema": "apsplananalytics",
    "ArielDB_Schema": "arieldb",
    "Consolidated_Schema": "consolidated",
    "Simplified_Schema": "simplified",
    "Enrichment_Schema": "enrichment",
}
# Incorta schema holding the transformed tables -> silver
SILVER_SCHEMAS = ["z_Digital_Experience_Analytics_Schema", "Digital_Experience_Analytics_Schema"]
LOOKUP_TABLES = {"YPP_Event_Steps": "ga4_event_steps", "YPP_Event_Results": "ga4_event_results"}

SPARK_TYPES = {"string": "STRING", "long": "BIGINT", "integer": "INT", "double": "DOUBLE",
               "date": "DATE", "timestamp": "TIMESTAMP"}


def to_fabric_sql(sql: str) -> str:
    """Rewrite Incorta schema.table references to bronze.* (sources) / silver.* (transformed tables)."""
    sql = sql.replace("\r\n", "\n")

    def sub(m):
        schema, tbl = m.group(1), m.group(2)
        if schema in SOURCE_SCHEMAS:
            return f"bronze.{SOURCE_SCHEMAS[schema]}_{tbl.lower()}"
        if schema in SILVER_SCHEMAS:
            return f"silver.{tbl.lower()}"
        return m.group(0)

    return re.sub(r"(?<![\w.])((?:z_)?[A-Za-z]+(?:_[A-Za-z]+)*_Schema)\.(\w+)", sub, sql)


def nb_platform(name):
    return json.dumps({
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
        "metadata": {"type": "Notebook", "displayName": name},
        "config": {"version": "2.0", "logicalId": str(uuid.uuid5(uuid.NAMESPACE_DNS, name))},
    }, indent=2)


def write_notebook(name, cells, params_cell=None):
    """cells: list of python source strings."""
    header = f'''# Fabric notebook source

# METADATA ********************

# META {{
# META   "kernel_info": {{
# META     "name": "synapse_pyspark"
# META   }},
# META   "dependencies": {{
# META     "lakehouse": {{
# META       "default_lakehouse": "{LH_PLACEHOLDER}",
# META       "default_lakehouse_name": "{LH_NAME}",
# META       "default_lakehouse_workspace_id": "{WS_PLACEHOLDER}"
# META     }}
# META   }}
# META }}
'''
    meta = '''
# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
'''
    parts = [header]
    if params_cell:
        parts.append("\n# PARAMETERS CELL ********************\n\n" + params_cell.strip() + "\n" + meta)
    for c in cells:
        parts.append("\n# CELL ********************\n\n" + c.strip() + "\n" + meta)
    d = OUT / f"{name}.Notebook"
    d.mkdir(parents=True, exist_ok=True)
    (d / "notebook-content.py").write_text("".join(parts), encoding="utf-8")
    (d / ".platform").write_text(nb_platform(name), encoding="utf-8")


def py_triple(s: str) -> str:
    return 'r"""' + s.strip("\n") + '\n"""'


def comment(s):
    return (s or "").replace("'", "''")


# ------------------------------------------------------------------ silver loaders
LOADER = '''
def _run(sql):
    return spark.sql(sql)

wm = None
if not full_refresh and spark.catalog.tableExists(TARGET):
    wm = _run(f"SELECT MAX({WM_COL}) FROM {TARGET}").first()[0]

if INCR_SQL is None or wm is None:
    print(f"[{TARGET}] FULL load")
    (_run(FULL_SQL).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(TARGET))
else:
    lit = "'" + str(wm) + "'"
    print(f"[{TARGET}] INCREMENTAL load, watermark {WM_COL} {'>=' if RELOAD_FROM_WM else '>'} {lit}")
    if RELOAD_FROM_WM:
        # date-grain watermark: re-load the boundary day so the load is idempotent
        _run(f"DELETE FROM {TARGET} WHERE {WM_COL} >= {lit}")
    _run(INCR_SQL.replace("__WM__", lit)).write.mode("append").saveAsTable(TARGET)

print(f"[{TARGET}] rows:", spark.table(TARGET).count())
'''

PARAMS = "full_refresh = False   # True = rebuild the table from scratch"


def build_loader(nb_name, table, wm_col, reload_from_wm, full_sql, incr_sql, incorta_table):
    setup = f'''
# Silver: Incorta transformer Digital_Experience_Analytics_Schema.{incorta_table} (Spark SQL, same logic;
# source tables now read from bronze.*, other transformed tables from silver.*)
TARGET = "silver.{table}"
WM_COL = "{wm_col}"
RELOAD_FROM_WM = {reload_from_wm}
spark.sql("CREATE SCHEMA IF NOT EXISTS silver")

FULL_SQL = {py_triple(full_sql)}

INCR_SQL = {py_triple(incr_sql) if incr_sql else "None"}
'''
    write_notebook(nb_name, [setup, LOADER], PARAMS)


def schema_columns(root, table_name):
    t = next(t for t in root.iter("table") if t.get("name") == table_name)
    return [(c.get("name"), c.get("type"), c.get("label")) for c in t.iter("column")]


def ddl(full_name, cols):
    body = ",\n".join(
        f"    {n} {SPARK_TYPES[t]}" + (f" COMMENT '{comment(l)}'" if l and l != n else "") for n, t, l in cols)
    return f"CREATE TABLE IF NOT EXISTS {full_name} (\n{body}\n) USING DELTA"


# ------------------------------------------------------------------ gold business views
def business_views():
    schema = ET.parse(ROOT / "schemas" / "341_schema.xml").getroot()
    out = []
    for bv in schema.iter("businessView"):
        name = bv.get("name")
        cols, ddl_cols = [], []
        for c in bv.iter("column"):
            nm = c.get("name")
            expr = translate_formula(name, nm, c.get("formula")) if c.get("formula") else c.get("source").split(".")[-1]
            cols.append(f"    {expr} AS {nm}")
            ddl_cols.append((nm, c.get("type"), c.get("label")))
        out.append((name, "SELECT\n" + ",\n".join(cols) + f"\nFROM silver.{name.lower()}", ddl_cols))
    return out
def translate_formula(view, col, f):
    """Hand-verified translations of the 7 Incorta formula columns (Incorta substring/find are 0-based)."""
    if view == "Member_Details" and col == "CurrentPlanStatus":
        return "coalesce(CurrentPlanStatus, 'Not Logged In')"
    if view == "Sessions" and col == "LandingPageName":
        pairs = re.findall(r"contains\(\s*[\w.]+,\s*'([^']*)'\s*\),\s*'([^']*)'", f)
        lines = [f"      WHEN instr(LandingPage, '{k}') > 0 THEN '{v}'" for k, v in pairs]
        lines.append("      WHEN substring(LandingPage, 1, 5) = '/page' THEN substring(LandingPage, 7)  -- Incorta substring(x,6) is 0-based")
        return "CASE\n" + "\n".join(lines) + "\n      ELSE LandingPage\n    END"
    if view == "Website_Events":
        return {
            "PageLocation": "coalesce(PageLocation, concat(HostName, ' ', PagePath))",
            # Incorta find()/substring are 0-based; chars before ' -' = instr-1. Not-found -> validate vs Incorta.
            "PageName": "substring(PageTitle, 1, instr(PageTitle, ' -') - 1)",
            "SearchTerm": "CASE WHEN lower(CustomParameterValue) LIKE '%tax slips%' THEN 'tax slip' ELSE lower(CustomParameterValue) END",
            "FileName": ("CASE WHEN startswith(LinkUrl, 'https:') THEN regexp_extract(LinkUrl, '[^/]*$', 0)\n"
                         "      WHEN endswith(LinkUrl, '/false') THEN substring_index(LinkUrl, '/', 1)\n"
                         "      ELSE LinkUrl END"),
            "VideoName": ("CASE WHEN regexp_extract(LinkUrl, '[^/]*$', 0) LIKE '%404738528%' THEN 'Myth Busters: Neighbours'\n"
                          "      WHEN regexp_extract(LinkUrl, '[^/]*$', 0) LIKE '%735858703%' THEN 'LAPP 60th Anniversary Video'\n"
                          "      WHEN regexp_extract(LinkUrl, '[^/]*$', 0) LIKE '%775858675%' THEN 'LAPP ER Hub Overview'\n"
                          "      WHEN regexp_extract(LinkUrl, '[^/]*$', 0) LIKE '%335464699%' THEN 'Your LAPP Pension: A Piece of the Puzzle'\n"
                          "      WHEN regexp_extract(LinkUrl, '[^/]*$', 0) LIKE '%499713081%' THEN 'Myth Busters: Water Cooler Talk'\n"
                          "      ELSE 'Other' END"),
        }[col]
    raise ValueError(f"no translation for {view}.{col}")




# ------------------------------------------------------------------ setup / bronze / lookups / gold / orchestrator
BRONZE_CELL = '''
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
'''


def main():
    if OUT.exists():
        shutil.rmtree(OUT)
    OUT.mkdir(parents=True)

    # ---- Lakehouse (schema enabled)
    lh = OUT / f"{LH_NAME}.Lakehouse"
    lh.mkdir()
    (lh / ".platform").write_text(json.dumps({
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
        "metadata": {"type": "Lakehouse", "displayName": LH_NAME,
                     "description": "APS Digital Experience Analytics - medallion (bronze/silver/gold), migrated from Incorta"},
        "config": {"version": "2.0", "logicalId": str(uuid.uuid5(uuid.NAMESPACE_DNS, LH_NAME))},
    }, indent=2), encoding="utf-8")
    (lh / "lakehouse.metadata.json").write_text(json.dumps({"defaultSchema": "dbo"}, indent=2), encoding="utf-8")

    loader = ET.parse(ROOT / "schemas" / "342_loader.xml").getroot()
    tr = {t.get("table").split(".")[-1]: t for t in loader.iter("transformer")}
    dxa = ET.parse(ROOT / "schemas" / "342_schema.xml").getroot()

    def full(n): return to_fabric_sql(tr[n].findtext("script"))
    def incr(n): return to_fabric_sql(tr[n].findtext("incrementalScript"))
    def wm_sql(s, reload_from_wm):
        return re.sub(r">\s*\?", ">= __WM__" if reload_from_wm else "> __WM__", s)

    # ---- bronze source list, discovered from the transformer SQL (no hard-coding)
    refs = set()
    for t in tr.values():
        for s in (t.findtext("script"), t.findtext("incrementalScript")):
            for sch, tbl in re.findall(r"(?<![\w.])([A-Za-z]+_Schema)\.(\w+)", s or ""):
                if sch in SOURCE_SCHEMAS:
                    refs.add((SOURCE_SCHEMAS[sch], tbl))
    sources = sorted(refs, key=lambda x: (x[0], x[1].lower()))
    lookups = {"GA4_Event_Steps.csv": "bronze.ga4_event_steps", "GA4_Event_Results.csv": "bronze.ga4_event_results"}

    # ---- NB_01 setup: schemas + tables from Incorta metadata
    stmts = ["CREATE SCHEMA IF NOT EXISTS bronze", "CREATE SCHEMA IF NOT EXISTS silver", "CREATE SCHEMA IF NOT EXISTS gold"]
    for tbl_name, bronze_name in (("YPP_Event_Steps", "ga4_event_steps"), ("YPP_Event_Results", "ga4_event_results")):
        cols = [(n, "string", None) for n, _, _ in schema_columns(dxa, tbl_name)]
        stmts.append(ddl(f"bronze.{bronze_name}", cols))
    silver_tables = ["Current_Member_Details", "All_Events", "Sessions", "Member_Details", "YPP_Events",
                     "Website_Events", "YPP_Event_Steps", "YPP_Event_Results"]
    for n in silver_tables:
        stmts.append(ddl(f"silver.{n.lower()}", schema_columns(dxa, n)))
    bvs = business_views()
    for name, _sql, cols in bvs:
        stmts.append(ddl(f"gold.{name.lower()}", cols))
    setup_cell = "STATEMENTS = [\n" + "".join(f"    {py_triple(s)},\n" for s in stmts) + \
        "]\n\nfor s in STATEMENTS:\n    print(s.splitlines()[0])\n    spark.sql(s)\n"
    write_notebook("NB_01_Create_Medallion_Tables", [
        "# Creates the bronze / silver / gold schemas and the Delta tables declared in the Incorta metadata\n"
        "# (342_schema.xml -> silver + bronze lookups, 341_schema.xml -> gold). Bronze source tables are created by\n"
        "# NB_10 because Incorta does not carry their column lists. Safe to re-run (IF NOT EXISTS).",
        setup_cell])

    # ---- NB_10 bronze
    src_cell = ("SOURCES = [   # (source system / Incorta schema, table)\n" +
                "".join(f"    ({s!r}, {t!r}),\n" for s, t in sources) + "]\n"
                f"LOOKUPS = {lookups!r}\n")
    write_notebook("NB_10_Bronze_Ingest", [src_cell, BRONZE_CELL],
                   'landing_root = "Files/landing"      # <landing_root>/<source>/<table>/ (parquet|delta|csv)\n'
                   'landing_format = "parquet"\n'
                   'lookup_folder = "Files/lookups"     # GA4_Event_Steps.csv / GA4_Event_Results.csv\n'
                   'copy_from_schema = True             # fall back to an existing <source>.<table> (shortcut / mirrored)')

    # ---- NB_20 silver lookups (typed)
    write_notebook("NB_20_Silver_Lookups", ['''
spark.sql("CREATE SCHEMA IF NOT EXISTS silver")
from pyspark.sql import functions as F

steps = (spark.table("bronze.ga4_event_steps")
         .select(F.trim("Event_Name").alias("Event_Name"), F.trim("Wizard").alias("Wizard"),
                 F.trim("Step_Name").alias("Step_Name"),
                 F.col("Step_Order").cast("int").alias("Step_Order"),
                 F.col("Total_Steps").cast("int").alias("Total_Steps")).dropDuplicates())
steps.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver.ypp_event_steps")

results = (spark.table("bronze.ga4_event_results")
           .select(F.trim("Event_Name").alias("Event_Name"), F.trim("Step_Result_Code").alias("Step_Result_Code"),
                   F.trim("Step_Result_Description").alias("Step_Result_Description")).dropDuplicates())
results.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver.ypp_event_results")
print(spark.table("silver.ypp_event_steps").count(), spark.table("silver.ypp_event_results").count())
'''])

    # ---- NB_21..26 silver transformers
    build_loader("NB_21_Silver_Current_Member_Details", "current_member_details", "Identifier", False,
                 full("Current_Member_Details"), None, "Current_Member_Details")
    build_loader("NB_22_Silver_All_Events", "all_events", "Modified", False,
                 full("All_Events"), wm_sql(incr("All_Events"), False), "All_Events")
    build_loader("NB_23_Silver_Sessions", "sessions", "StartDate", True,
                 full("Sessions"), wm_sql(incr("Sessions"), True), "Sessions")
    # Member_Details: Incorta full script is "WHERE 1=0" (history lives in a z_ copy). In Fabric the Delta table
    # itself is the history; first run backfills using the incremental logic without the date filter.
    md_incr = wm_sql(incr("Member_Details"), True)
    md_full = re.sub(r"\n\s*WHERE\s+IPC\.CreatedOnDate\s*>=\s*__WM__\s*$", "", md_incr.strip())
    build_loader("NB_24_Silver_Member_Details", "member_details", "CreatedOnDate", True, md_full, md_incr, "Member_Details")
    build_loader("NB_25_Silver_YPP_Events", "ypp_events", "Created", False,
                 full("YPP_Events"), wm_sql(incr("YPP_Events"), False), "YPP_Events")
    build_loader("NB_26_Silver_Website_Events", "website_events", "Created", False,
                 full("Website_Events"), wm_sql(incr("Website_Events"), False), "Website_Events")

    # ---- NB_30 gold
    body = 'spark.sql("CREATE SCHEMA IF NOT EXISTS gold")\n\nVIEWS = {\n'
    for name, sql, _ in bvs:
        body += f"    {name!r}: {py_triple(sql)},\n"
    body += ("}\n\nfor n, select_sql in VIEWS.items():\n    t = 'gold.' + n.lower()\n    print('building', t)\n"
             "    spark.sql(f'CREATE OR REPLACE TABLE {t} USING DELTA AS ' + select_sql)\n"
             "    print(t, spark.table(t).count(), 'rows')\n")
    write_notebook("NB_30_Gold_Business_Views", [
        "# Gold: business views of Incorta schema APS_Digital_Experience_Analytics (341_schema.xml), materialised as\n"
        "# Delta tables so the SQL endpoint / Direct Lake can read them. Formula columns translated to Spark SQL.", body])

    # ---- orchestrator
    write_notebook("NB_00_Orchestrate", ['''
RUN = [
    ("NB_01_Create_Medallion_Tables", {}),
    ("NB_10_Bronze_Ingest",           {"landing_root": landing_root, "landing_format": landing_format,
                                       "lookup_folder": lookup_folder}),
    ("NB_20_Silver_Lookups",          {}),
    ("NB_21_Silver_Current_Member_Details", {"full_refresh": full_refresh}),
    ("NB_22_Silver_All_Events",       {"full_refresh": full_refresh}),
    ("NB_23_Silver_Sessions",         {"full_refresh": full_refresh}),
    ("NB_24_Silver_Member_Details",   {"full_refresh": full_refresh}),   # needs Current_Member_Details
    ("NB_25_Silver_YPP_Events",       {"full_refresh": full_refresh}),   # needs All_Events + lookups
    ("NB_26_Silver_Website_Events",   {"full_refresh": full_refresh}),   # needs All_Events
    ("NB_30_Gold_Business_Views",     {}),
]
for nb, args in RUN:
    print("running", nb)
    notebookutils.notebook.run(nb, 3600, args)
print("medallion refresh done")
'''], 'full_refresh = False   # True = rebuild all silver tables\n'
        'landing_root = "Files/landing"\nlanding_format = "parquet"\nlookup_folder = "Files/lookups"')

    print("sources:", sources)
    print("generated:", sorted(p.name for p in OUT.iterdir()))


if __name__ == "__main__":
    main()
