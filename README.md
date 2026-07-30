# Dagster Roster

Session-based authentication, user management, and a Google-style account-switcher UI for **Dagster OSS**.

## Features

- **Login page** with floating-label inputs and shake-on-error UX.
- **Session auth** via `starlette.SessionMiddleware` — blocks anonymous access.
- **Sidebar injection** — Users, Roles, Audit Log nav items + avatar with popup menu (User settings, Sign out).
- **Collapsed sidebar support** — icons stay centred when the sidebar narrows.
- **GraphQL API** — user CRUD queries/mutations via `graphene`.
- **In-memory user store** — easy to swap for a database.
- **Demo credentials**: `admin`/`admin` (admin), `alice`/`super-secret`, `bob`/`hunter2`.

## Quick Start

```bash
git clone https://github.com/your-org/dagster-roster.git
cd dagster-roster
python -m venv .venv
. .venv/Scripts/activate
pip install -e .
python dagster_integration_demo.py
```

Open http://localhost:3333 — you'll be redirected to the login page.

## Usage

### Embed in your Dagster app

```python
from dagster_roster.integration import create_roster_app

# Pass your Dagster WorkspaceProcessContext
app = create_roster_app(workspace_process_context)
```

`create_roster_app` returns a Starlette `Router` with:
- `/login`, `/logout` routes
- Session middleware
- Custom GraphQL schema with user mutations/queries
- Injected sidebar UI (Users, Roles, Audit Log, avatar)

### Standalone demo

```bash
python dagster_integration_demo.py
```

## Modules

| Module | Exports | Purpose |
|--------|---------|---------|
| `dagster_roster.integration` | `create_roster_app`, `RosterDagsterWebserver` | Server integration, routes, sidebar injection, login/logout UI |
| `dagster_roster.graphql` | `build_roster_schema` | GraphQL schema (list/add/delete/promote users) |
| `dagster_roster.auth` | `add_user`, `authenticate_user`, `hash_password`, `verify_password` | Auth primitives + in-memory store |
| `dagster_roster.admin` | `list_users`, `delete_user`, `promote_to_admin` | Admin helpers |
| `dagster_roster.models` | `User` | User dataclass |

## Testing

```bash
pytest tests/
```