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

full_refresh = False   # True = rebuild all silver tables
landing_root = "Files/landing"
landing_format = "parquet"
lookup_folder = "Files/lookups"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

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

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
