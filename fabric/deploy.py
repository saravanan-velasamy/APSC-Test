"""Deploy the Lakehouse + Notebooks in fabric/workspace to a Fabric workspace.

Usage (from the fabric folder, venv active):
    az login
    python deploy.py --workspace-id <GUID> [--env DEV]
"""
import argparse
from pathlib import Path

from azure.identity import AzureCliCredential, InteractiveBrowserCredential
from fabric_cicd import FabricWorkspace, publish_all_items, change_log_level

ap = argparse.ArgumentParser()
ap.add_argument("--workspace-id", required=True)
ap.add_argument("--env", default="DEV")
ap.add_argument("--browser-login", action="store_true", help="use interactive browser instead of `az login`")
ap.add_argument("--debug", action="store_true")
a = ap.parse_args()

if a.debug:
    change_log_level("DEBUG")

cred = InteractiveBrowserCredential() if a.browser_login else AzureCliCredential()
ws = FabricWorkspace(
    workspace_id=a.workspace_id,
    environment=a.env,
    repository_directory=str(Path(__file__).parent / "workspace"),
    item_type_in_scope=["Lakehouse", "Notebook"],
    token_credential=cred,
)
publish_all_items(ws)
print("Deployed. Land source data (see README), then run NB_00_Orchestrate.")
