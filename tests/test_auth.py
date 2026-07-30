import sys, os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from dagster_roster.auth import add_user, authenticate_user, hash_password, verify_password, _user_store
from dagster_roster.models import User

def test_add_and_authenticate_user():
    _user_store.clear()
    user = add_user('alice', 'secret123')
    assert isinstance(user, User)
    assert user.username == 'alice'
    assert user.hashed_password != 'secret123'
    auth_user = authenticate_user('alice', 'secret123')
    assert auth_user is not None
    assert auth_user.id == user.id
    assert authenticate_user('alice', 'wrong') is None

def test_password_hashing_and_verification():
    pwd = 'my_password'
    hashed = hash_password(pwd)
    assert isinstance(hashed, str)
    assert verify_password(pwd, hashed)
    assert not verify_password('other', hashed)
