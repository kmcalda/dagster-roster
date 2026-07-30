import hashlib
from typing import Dict, Optional

from .models import User

# Simple in-memory user store (id -> User)
_user_store: Dict[int, User] = {}
_next_id = 1

def _generate_id() -> int:
    global _next_id
    uid = _next_id
    _next_id += 1
    return uid

def hash_password(password: str) -> str:
    """Return a SHA256 hash of the password.

    In a real library you would use a stronger KDF (e.g., bcrypt, argon2).
    """
    return hashlib.sha256(password.encode('utf-8')).hexdigest()

def verify_password(password: str, hashed: str) -> bool:
    """Check if the given password matches the stored hash."""
    return hash_password(password) == hashed

def add_user(username: str, password: str, is_admin: bool = False) -> User:
    """Create a new user and store it in the in‑memory registry.

    Returns the created :class:`User` instance.
    """
    global _user_store
    uid = _generate_id()
    user = User(
        id=uid,
        username=username,
        hashed_password=hash_password(password),
        is_admin=is_admin,
    )
    _user_store[uid] = user
    return user

def get_user_by_username(username: str) -> Optional[User]:
    """Retrieve a user by their username, or ``None`` if not found."""
    for user in _user_store.values():
        if user.username == username:
            return user
    return None

def authenticate_user(username: str, password: str) -> Optional[User]:
    """Validate credentials and return the :class:`User` if successful.

    Returns ``None`` on failure.
    """
    user = get_user_by_username(username)
    if user and verify_password(password, user.hashed_password):
        return user
    return None
