# Admin utilities for Dagster private library

from .auth import _user_store
from .models import User

def list_users():
    """Return a list of all user dicts (excluding passwords)."""
    return [
        {
            "id": user.id,
            "username": user.username,
            "is_admin": user.is_admin,
        }
        for user in _user_store.values()
    ]

def delete_user(user_id: int) -> bool:
    """Remove a user by ID. Returns True if deleted, False if not found."""
    return _user_store.pop(user_id, None) is not None

def promote_to_admin(user_id: int) -> bool:
    """Set a user as admin. Returns True on success, False if user not found."""
    user = _user_store.get(user_id)
    if user:
        user.is_admin = True
        return True
    return False
