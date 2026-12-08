"""Create a sample semantic model + Power BI report in a Fabric workspace folder.

Usage:
    pip install requests azure-identity
    python create_sample_model_and_report.py --workspace APSC --folder APSC
    python create_sample_model_and_report.py --dry-run      # build payloads only, no network

Signs in interactively (browser) as you; needs write access to the workspace.
Data is synthetic (no real member data).
"""
import argparse, base64, json, random, sys, time, uuid
from datetime import date, timedelta

API = "https://api.fabric.microsoft.com/v1"
T = "\t"


def b64(s):
    return base64.b64encode(s.encode("utf-8")).decode("ascii")


def part(path, text):
    return {"path": path, "payload": b64(text), "payloadType": "InlineBase64"}


def sample_data():
    random.seed(7)
    plans = ["Basic", "Standard", "Premium"]
    members = [[f"M{i:04d}", random.choice(plans), random.randint(25, 70)] for i in range(1, 61)]
    channels = ["Web", "Mobile", "Call Centre"]
    events = ["Login", "View Statement", "Update Details", "Download Form"]
    start = date(2026, 1, 1)
    acts = [[f"A{i:05d}", random.choice(members)[0], random.choice(channels),
             random.choice(events), (start + timedelta(days=random.randint(0, 300))).isoformat()]
            for i in range(1, 401)]
    return members, acts


def table_tmdl(name, cols, rows, measures=""):
    """cols: list of (name, tmdl dataType, M type)."""
    blob = b64(json.dumps(rows))
    names = ", ".join(f'"{c[0]}"' for c in cols)
    types = ", ".join(f'{{"{c[0]}", {c[2]}}}' for c in cols)
    out = [f"table {name}", ""]
    for cname, dtype, _ in cols:
        out += [f"{T}column {cname}", f"{T*2}dataType: {dtype}",
                f"{T*2}sourceColumn: {cname}", f"{T*2}summarizeBy: none", ""]
    out += [measures] if measures else []
    out += [f"{T}partition {name} = m", f"{T*2}mode: import", f"{T*2}source =",
            f"{T*3}let",
            f'{T*4}Rows = Json.Document(Binary.Decompress(Binary.FromText("{blob}", BinaryEncoding.Base64), Compression.None)),',
            f"{T*4}T = Table.FromRows(Rows, {{{names}}}),",
            f"{T*4}Typed = Table.TransformColumnTypes(T, {{{types}}})",
            f"{T*3}in", f"{T*4}Typed", ""]
    return "\n".join(out)


def model_definition():
    members, acts = sample_data()
    mem = table_tmdl(
        "Member", [("MemberId", "string", "type text"), ("PensionPlan", "string", "type text"),
                   ("Age", "int64", "Int64.Type")], members,
        f"{T}measure 'Member Count' = COUNTROWS(Member)\n{T*2}formatString: 0\n")
    act = table_tmdl(
        "Activity", [("ActivityId", "string", "type text"), ("MemberId", "string", "type text"),
                     ("Channel", "string", "type text"), ("EventType", "string", "type text"),
                     ("EventDate", "dateTime", "type date")], acts,
        f"{T}measure 'Activity Count' = COUNTROWS(Activity)\n{T*2}formatString: 0\n")
    return [
        part("definition.pbism", json.dumps({"version": "4.0", "settings": {}})),
        part("definition/database.tmdl", "database\n\tcompatibilityLevel: 1604\n"),
        part("definition/model.tmdl",
             "model Model\n\tculture: en-US\n\tdefaultPowerBIDataSourceVersion: powerBI_V3\n\n"
             "ref table Member\nref table Activity\n"),
        part("definition/relationships.tmdl",
             "relationship activity_to_member\n\tfromColumn: Activity.MemberId\n\ttoColumn: Member.MemberId\n"),
        part("definition/tables/Member.tmdl", mem),
        part("definition/tables/Activity.tmdl", act),
    ]


def _field(kind, entity, prop):
    return {"field": {kind: {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}},
            "queryRef": f"{entity}.{prop}"}


def report_definition(model_id):
    base = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition"
    page = "page1"
    pbir = {"version": "4.0", "datasetReference": {"byConnection": {
        "connectionString": None, "pbiServiceModelId": None,
        "pbiModelVirtualServerName": "sobe_wowvirtualserver", "pbiModelDatabaseName": model_id,
        "name": "EntityDataSource", "connectionType": "pbiServiceXmlaStyleLive"}}}

    def visual(name, x, y, w, h, vtype, state):
        return part(f"definition/pages/{page}/visuals/{name}/visual.json", json.dumps({
            "$schema": f"{base}/visualContainer/2.0.0/schema.json", "name": name,
            "position": {"x": x, "y": y, "width": w, "height": h, "z": 0},
            "visual": {"visualType": vtype, "query": {"queryState": state}}}))

    return [
        part("definition.pbir", json.dumps(pbir)),
        part("definition/version.json", json.dumps(
            {"$schema": f"{base}/versionMetadata/1.0.0/schema.json", "version": "2.0.0"})),
        part("definition/report.json", json.dumps(
            {"$schema": f"{base}/report/2.0.0/schema.json",
             "themeCollection": {"baseTheme": {"name": "CY24SU06", "reportVersionAtImport": "5.55",
                                               "type": "SharedResources"}}})),
        part("definition/pages/pages.json", json.dumps(
            {"$schema": f"{base}/pagesMetadata/1.0.0/schema.json", "pageOrder": [page], "activePageName": page})),
        part(f"definition/pages/{page}/page.json", json.dumps(
            {"$schema": f"{base}/page/2.0.0/schema.json", "name": page,
             "displayName": "Overview", "displayOption": "FitToPage", "height": 720, "width": 1280})),
        visual("v_members", 40, 40, 300, 120, "card",
               {"Values": {"projections": [_field("Measure", "Member", "Member Count")]}}),
        visual("v_channel", 380, 40, 860, 640, "barChart",
               {"Category": {"projections": [_field("Column", "Activity", "Channel")]},
                "Y": {"projections": [_field("Measure", "Activity", "Activity Count")]}}),
    ]


# ---- Fabric REST helpers -------------------------------------------------
def call(method, url, token, **kw):
    import requests
    r = requests.request(method, url, headers={"Authorization": f"Bearer {token}"}, timeout=120, **kw)
    if r.status_code == 202:  # long-running operation
        loc = r.headers["Location"]
        while True:
            time.sleep(int(r.headers.get("Retry-After", 3)))
            r = requests.get(loc, headers={"Authorization": f"Bearer {token}"}, timeout=120)
            if r.json().get("status") in ("Succeeded", "Failed"):
                break
        if r.json().get("status") == "Failed":
            sys.exit(f"Operation failed: {r.text}")
        r = requests.get(loc + "/result", headers={"Authorization": f"Bearer {token}"}, timeout=120)
    if not r.ok:
        sys.exit(f"{method} {url} -> {r.status_code}: {r.text}")
    return r.json() if r.text else {}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--workspace", default="APSC")
    ap.add_argument("--folder", default="APSC")
    ap.add_argument("--model-name", default="APSC_Sample_Model")
    ap.add_argument("--report-name", default="APSC_Sample_Report")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()

    if a.dry_run:
        m, r = model_definition(), report_definition(str(uuid.uuid4()))
        print(f"OK: model parts={len(m)}, report parts={len(r)}")
        for p in m[4:]:
            print("---", p["path"]); print(base64.b64decode(p["payload"]).decode()[:600])
        return

    from azure.identity import InteractiveBrowserCredential
    token = InteractiveBrowserCredential().get_token("https://api.fabric.microsoft.com/.default").token

    ws = [w for w in call("GET", f"{API}/workspaces", token)["value"] if w["displayName"].lower() == a.workspace.lower()]
    if not ws:
        sys.exit(f"Workspace '{a.workspace}' not found / no access")
    wid = ws[0]["id"]

    folders = call("GET", f"{API}/workspaces/{wid}/folders", token).get("value", [])
    fid = next((f["id"] for f in folders if f["displayName"].lower() == a.folder.lower()), None)
    if not fid:
        fid = call("POST", f"{API}/workspaces/{wid}/folders", token, json={"displayName": a.folder})["id"]
    print(f"Workspace {wid}, folder {fid}")

    model = call("POST", f"{API}/workspaces/{wid}/semanticModels", token, json={
        "displayName": a.model_name, "folderId": fid,
        "definition": {"parts": model_definition()}})
    mid = model["id"]
    print(f"Semantic model created: {mid}")

    rep = call("POST", f"{API}/workspaces/{wid}/reports", token, json={
        "displayName": a.report_name, "folderId": fid,
        "definition": {"parts": report_definition(mid)}})
    print(f"Report created: {rep['id']}")
    print(f"Open: https://app.powerbi.com/groups/{wid}/reports/{rep['id']}")


if __name__ == "__main__":
    main()
