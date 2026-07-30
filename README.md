# Dagster Roster Private Library

## Overview

`dagster-roster` adds a lightweight authentication and admin UI layer to **Dagster OSS**.  It provides:
- Simple user model (`User`) with optional admin flag.
- In‑memory user store (easy to swap for a database).
- Password hashing utilities.
- Admin helpers to list, delete, and promote users.

> **Note:** This is a **private** package intended for internal deployments.  Publish it to your internal PyPI or include it as a git submodule.

## Installation

```bash
# Example: install from a private index
pip install dagster-roster==0.1.0 \
    --extra-index-url https://pypi.mycompany.com/simple
```

If you prefer a local install during development:

```bash
git clone https://github.com/your-org/dagster-roster.git
cd dagster-roster
python -m venv .venv
. .venv/Scripts/activate   # on Windows
pip install -e .
```

## Quick Start

```python
from dagster_roster.auth import add_user, authenticate_user
from dagster_roster.admin import list_users, promote_to_admin

# Create users (in‑memory store)
alice = add_user("alice", "super-secret", is_admin=False)
bob   = add_user("bob",   "hunter2",    is_admin=True)

# Authenticate
user = authenticate_user("alice", "super-secret")
print(f"Authenticated: {user.username}" if user else "Failed")

# Admin utilities
print("All users:", list_users())
promote_to_admin(alice.id)
print("After promotion:", list_users())
```

## API Reference

| Module | Exported symbols | Description |
|--------|------------------|-------------|
| `dagster_roster.models` | `User` | Dataclass representing a user. |
| `dagster_roster.auth` | `add_user`, `authenticate_user`, `hash_password`, `verify_password` | Core authentication helpers and the in‑memory store (`_user_store`). |
| `dagster_roster.admin` | `list_users`, `delete_user`, `promote_to_admin` | Admin‑level operations on the user store. |

### Version

```python
import dagster_roster
print(dagster_roster.__version__)  # => "0.1.0"
```

## Development & Testing

```bash
# Run the test suite (requires pytest)
pytest $(git rev-parse --show-toplevel)/tests
```

The test suite covers:
- User creation & password hashing.
- Authentication success/failure.
- Admin utilities (list, delete, promote).

## Contributing

1. Fork the repository.
2. Create a feature branch.
3. Run the tests locally.
4. Open a Pull Request.

## License

MIT – see `LICENSE` for details.

---

*Built with ❤️ by the Dagster community.*