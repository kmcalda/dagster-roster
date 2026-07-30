__version__ = "0.1.0"

from dagster_roster.auth import add_user, authenticate_user, hash_password, verify_password
from dagster_roster.admin import list_users, delete_user, promote_to_admin
from dagster_roster.models import User

from dagster_roster.graphql import build_roster_schema

try:
    from dagster_roster.integration import (  # noqa: F401
        RosterDagsterWebserver,
        create_roster_app,
        ensure_admin_user,
    )
except ImportError:
    pass

__all__ = [
    "add_user",
    "authenticate_user",
    "hash_password",
    "verify_password",
    "list_users",
    "delete_user",
    "promote_to_admin",
    "User",
    "build_roster_schema",
]
