# Incorta → Microsoft Fabric migration (APS Digital Experience Analytics) — medallion

Generated from the Incorta XML export by `tools/build_medallion_project.py` (re-runnable, overwrites `workspace/`).

## Architecture — Lakehouse `APS_DXA` (schema-enabled)

| Layer | Schema | Contents | Built by |
|---|---|---|---|
| Bronze | `bronze` | Raw copies of the 16 upstream Incorta source tables (`<system>_<table>`, e.g. `bronze.apsplananalytics_events`) + audit cols `_ingest_ts, _batch_id, _source`; raw GA4 lookup CSVs `bronze.ga4_event_steps / ga4_event_results` | `NB_10_Bronze_Ingest` |
| Silver | `silver` | The 6 Incorta SQL transformers (`342_loader.xml`): `current_member_details, all_events, sessions, member_details, ypp_events, website_events` + typed lookups `ypp_event_steps, ypp_event_results` | `NB_20` … `NB_26` |
| Gold | `gold` | The 5 business views of `APS_Digital_Experience_Analytics` (`341_schema.xml`): `member_details, sessions, ypp_events, website_events, all_events`, with the formula columns translated | `NB_30_Gold_Business_Views` |

`NB_01_Create_Medallion_Tables` creates the schemas and the Delta tables declared in the Incorta metadata (column names/types/labels from `342_schema.xml` and `341_schema.xml`); bronze source tables are created on first ingest because Incorta does not record their columns. `NB_00_Orchestrate` runs everything in dependency order (`Current_Member_Details → Member_Details`, `All_Events → YPP_Events / Website_Events`).

Incremental logic: `All_Events`, `YPP_Events`, `Website_Events` append rows newer than `MAX(Modified/Created)`; `Sessions`, `Member_Details` reload from the max date (boundary day deleted and reloaded). `full_refresh=True` rebuilds silver.

## Deploy from VS Code

Extensions already installed here: **Fabric Data Engineering** (`SynapseVSCode.synapse`) and **Microsoft Fabric** (`fabric.vscode-fabric`).

```powershell
cd fabric
python -m venv .venv ; .\.venv\Scripts\Activate.ps1      # already created
pip install -r requirements.txt                          # already done
az login                                                 # or pass --browser-login
python deploy.py --workspace-id <your-workspace-GUID>
```

`deploy.py` uses `fabric-cicd` to publish the Lakehouse and notebooks and `workspace/parameter.yml` to bind each notebook to the new Lakehouse. Get the GUID from the workspace URL (`app.fabric.microsoft.com/groups/<GUID>/...`).
The workspace needs a Fabric capacity (F-SKU / trial).

In VS Code you can then open the workspace from the **Microsoft Fabric** sidebar, edit notebooks locally and run them against Fabric via the Synapse extension's kernel.

## Before the first run (things only you can supply)

1. **Source data.** Land the upstream tables as parquet/delta/csv under `Files/landing/<system>/<table>/` (e.g. `Files/landing/arieldb/Memberships/`), or expose them as `<system>.<table>` tables/shortcuts (NB_10 copies them into bronze). Needed:
   - `apsplananalytics.events`, `.eventparameters`, `.sessions` (the GA4-derived data)
   - `arieldb.*` (Memberships, PensionAllowances, Employments, Employers, EnrolmentsInError, BuybackContracts, vw_ServiceTransactions), `consolidated.members`, `simplified.contactinfo`, `enrichment.*` (MV_Postal_Zip_Code, Stats_Canada_Age_Groups, Stats_Canada_Gen_Labels, WorkForce_Age_Group)
   - Column names are assumed unchanged from Incorta; adjust if your landing tables differ.
2. **CSV lookups** `GA4_Event_Steps.csv`, `GA4_Event_Results.csv` are not in the export. Upload them to `Files/lookups/`.
3. Run `NB_00_Orchestrate` (`full_refresh=True` the first time).

## Not migrated automatically (manual work)

- **Row-level security.** Incorta table filters use `$user` + `$ivar_{MEPP,LAPP,PSPP,SFPP,APS}GroupUsernames`. Re-create as RLS roles in the Power BI semantic model (MEPP/LAPP/PSPP/SFPP see only their plan; APS group sees all), backed by Entra groups.
- **Dashboard** `dashboards/2392_dashboard.xml` ("Digital Experience Analytics": Session Statistics, Top Page Views, Top Page Activities; 18 insights). Rebuild as a Power BI report on a Direct Lake semantic model over `gold.*`. Joins to model (all on MemberIdentifier + PensionPlan + date = `Member_Details.CreatedOnDate`): Website_Events, Sessions, All_Events, YPP_Events → Member_Details; YPP_Events → YPP_Event_Steps on (EventName, StepName).
- **Dashboard-only measures/formatting** are not translated.
- Notebooks `schemas/342_notebook/{TEST,Refactor}` are Incorta scratch notebooks (draft Sessions / Member_Details SQL) — superseded by the generated ones.

## Behaviour changes / things to validate

- Incorta formulas were translated to Spark SQL (`NB_30`). Incorta `substring`/`find` are 0-based; Spark's are 1-based — translated by hand for `LandingPageName` and `PageName`. **Check `PageName` where the title has no ` -`** (Incorta not-found behaviour vs Spark returns empty string) and compare row counts / sample values against Incorta.
- `Sessions` and `Member_Details` watermarks are dates, so the boundary day is deleted and reloaded (idempotent). `All_Events` uses `Modified > watermark` and appends, same as Incorta (modified rows can appear twice — add a MERGE on `EventIdentifier, EventParameter` if that matters).
- `Member_Details` is a history table (current attributes stamped per member/plan/day). Incorta kept it in a `z_` copy with a `WHERE 1=0` full load; in Fabric the Delta table itself is the history and the first run backfills from all events/sessions.
- Business views are materialised as tables (Spark views are invisible to the SQL analytics endpoint / Direct Lake). Re-run `NB_30` after each load (the orchestrator does).
- Nothing has been executed against a Fabric workspace yet — SQL was ported, not run.
