"""End‑to‑end demo: serve Dagster with password‑protected login.

Run this file directly:

    python dagster_integration_demo.py

Then open http://127.0.0.1:3000 in your browser.
You'll be redirected to the login page.

Default credentials: admin / admin
"""

import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import uvicorn
from dagster import DagsterInstance
from dagster._core.remote_origin import InProcessCodeLocationOrigin
from dagster._core.types.loadable_target_origin import LoadableTargetOrigin
from dagster._core.workspace.context import WorkspaceProcessContext
from dagster._core.workspace.load_target import InProcessWorkspaceLoadTarget

from dagster_roster.auth import add_user
from dagster_roster.integration import create_roster_app, ensure_admin_user

# ------------------------------------------------------------------
# 1. Set DAGSTER_HOME to a temp directory
# ------------------------------------------------------------------
_dagster_home = os.environ.get("DAGSTER_HOME") or os.path.join(
    tempfile.gettempdir(), "dagster-roster-demo"
)
os.environ.setdefault("DAGSTER_HOME", _dagster_home)
os.makedirs(_dagster_home, exist_ok=True)

# ------------------------------------------------------------------
# 2. Seed the in‑memory user store
# ------------------------------------------------------------------
ensure_admin_user("admin", password="admin")
add_user("alice", "super-secret", is_admin=False)
add_user("bob", "hunter2", is_admin=True)

# ------------------------------------------------------------------
# 3. Create an in‑process Dagster workspace from a Python file
# ------------------------------------------------------------------
demo_file = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "demo_assets.py")
)
instance = DagsterInstance.get()
loadable_target = LoadableTargetOrigin(
    executable_path=sys.executable,
    python_file=demo_file,
    attribute=None,
    working_directory=None,
)

workspace_process_context = WorkspaceProcessContext(
    instance=instance,
    workspace_load_target=InProcessWorkspaceLoadTarget(
        InProcessCodeLocationOrigin(loadable_target),
    ),
)

# ------------------------------------------------------------------
# 4. Build the authenticated Starlette app
# ------------------------------------------------------------------
app = create_roster_app(workspace_process_context)

# ------------------------------------------------------------------
# 5. Serve
# ------------------------------------------------------------------
if __name__ == "__main__":
    print("  Dagster Roster Auth Demo")
    print("  =======================")
    print(f"  Open  http://127.0.0.1:3000")
    print(f"  Users: admin/admin, alice/super-secret, bob/hunter2")
    print()
    uvicorn.run(app, host="127.0.0.1", port=3000, log_level="info")
