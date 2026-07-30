"""Tests for the roster GraphQL schema (user management queries & mutations)."""

import os
import sys

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from unittest.mock import MagicMock

import pytest
from graphene import Schema

import dagster_roster.auth as roster_auth
from dagster_roster.auth import _user_store, add_user
from dagster_roster.graphql import build_roster_schema


def _reset_store():
    _user_store.clear()
    roster_auth._next_id = 1


@pytest.fixture(autouse=True)
def clear_store():
    _reset_store()
    add_user("admin", "adminpass", is_admin=True)
    add_user("alice", "secret", is_admin=False)
    yield
    _user_store.clear()


def _schema() -> Schema:
    return build_roster_schema()


def _mock_context(auth_data: dict | None):
    """Create a mock graphene info context with session data."""
    mock_source = MagicMock()
    if auth_data is not None:
        mock_source.session = auth_data
    else:
        mock_source.session = {}
    mock_context = MagicMock()
    mock_context.source = mock_source
    return mock_context


def _execute(query: str, auth: dict | None = None, variables: dict | None = None):
    schema = _schema()
    context = _mock_context(auth)
    return schema.execute(
        query,
        context_value=context,
        variable_values=variables,
    )


class TestRosterCurrentUser:
    def test_authenticated_user(self):
        q = "{ rosterCurrentUser { id username isAdmin isAuthenticated } }"
        result = _execute(q, auth={"user_id": 2, "is_admin": False, "username": "alice"})
        assert result.errors is None
        data = result.data["rosterCurrentUser"]
        assert data["id"] == 2
        assert data["username"] == "alice"
        assert data["isAdmin"] is False
        assert data["isAuthenticated"] is True

    def test_unauthenticated_user(self):
        q = "{ rosterCurrentUser { id username isAdmin isAuthenticated } }"
        result = _execute(q, auth=None)
        assert result.errors is None
        data = result.data["rosterCurrentUser"]
        assert data["id"] == -1
        assert data["username"] == ""
        assert data["isAdmin"] is False
        assert data["isAuthenticated"] is False


class TestRosterUsers:
    def test_admin_can_list_users(self):
        q = "{ rosterUsers { id username isAdmin } }"
        result = _execute(q, auth={"user_id": 1, "is_admin": True, "username": "admin"})
        assert result.errors is None
        users = result.data["rosterUsers"]
        assert len(users) == 2

    def test_non_admin_gets_empty_list(self):
        q = "{ rosterUsers { id username isAdmin } }"
        result = _execute(q, auth={"user_id": 2, "is_admin": False, "username": "alice"})
        assert result.errors is None
        assert result.data["rosterUsers"] == []

    def test_unauthenticated_gets_empty_list(self):
        q = "{ rosterUsers { id username isAdmin } }"
        result = _execute(q, auth=None)
        assert result.errors is None
        assert result.data["rosterUsers"] == []


class TestRosterCreateUser:
    def test_admin_can_create_user(self):
        q = """
        mutation($u: String!, $p: String!, $a: Boolean) {
            rosterCreateUser(username: $u, password: $p, isAdmin: $a) {
                ... on GrapheneRosterUser { id username isAdmin }
                ... on GrapheneRosterLoginRequiredError { message }
                ... on GrapheneRosterAdminRequiredError { message }
            }
        }
        """
        result = _execute(
            q,
            auth={"user_id": 1, "is_admin": True, "username": "admin"},
            variables={"u": "bob", "p": "pass", "a": True},
        )
        assert result.errors is None
        data = result.data["rosterCreateUser"]
        assert data["username"] == "bob"
        assert data["isAdmin"] is True

    def test_non_admin_cannot_create_user(self):
        q = """
        mutation($u: String!, $p: String!) {
            rosterCreateUser(username: $u, password: $p) {
                ... on GrapheneRosterUser { id username isAdmin }
                ... on GrapheneRosterLoginRequiredError { message }
                ... on GrapheneRosterAdminRequiredError { message }
            }
        }
        """
        result = _execute(
            q,
            auth={"user_id": 2, "is_admin": False, "username": "alice"},
            variables={"u": "bob", "p": "pass"},
        )
        assert result.errors is None
        assert "Admin privileges required" in result.data["rosterCreateUser"]["message"]

    def test_unauthenticated_cannot_create_user(self):
        q = """
        mutation($u: String!, $p: String!) {
            rosterCreateUser(username: $u, password: $p) {
                ... on GrapheneRosterLoginRequiredError { message }
                ... on GrapheneRosterAdminRequiredError { message }
            }
        }
        """
        result = _execute(
            q,
            auth=None,
            variables={"u": "bob", "p": "pass"},
        )
        assert result.errors is None
        assert "Authentication required" in result.data["rosterCreateUser"]["message"]


class TestRosterDeleteUser:
    def test_admin_can_delete_user(self):
        q = """
        mutation($id: Int!) {
            rosterDeleteUser(userId: $id) {
                ... on GrapheneRosterDeleteSuccess { message userId }
                ... on GrapheneRosterUserNotFoundError { message }
                ... on GrapheneRosterAdminRequiredError { message }
                ... on GrapheneRosterLoginRequiredError { message }
            }
        }
        """
        result = _execute(
            q,
            auth={"user_id": 1, "is_admin": True, "username": "admin"},
            variables={"id": 2},
        )
        assert result.errors is None
        data = result.data["rosterDeleteUser"]
        assert data["userId"] == 2
        assert len(_user_store) == 1  # admin left

    def test_admin_delete_nonexistent_user(self):
        q = """
        mutation($id: Int!) {
            rosterDeleteUser(userId: $id) {
                ... on GrapheneRosterDeleteSuccess { message }
                ... on GrapheneRosterUserNotFoundError { message }
            }
        }
        """
        result = _execute(
            q,
            auth={"user_id": 1, "is_admin": True, "username": "admin"},
            variables={"id": 999},
        )
        assert result.errors is None
        assert "not found" in result.data["rosterDeleteUser"]["message"]


class TestRosterPromoteDemote:
    def test_promote_to_admin(self):
        q = """
        mutation($id: Int!) {
            rosterPromoteToAdmin(userId: $id) {
                ... on GrapheneRosterUser { id username isAdmin }
                ... on GrapheneRosterUserNotFoundError { message }
            }
        }
        """
        result = _execute(
            q,
            auth={"user_id": 1, "is_admin": True, "username": "admin"},
            variables={"id": 2},
        )
        assert result.errors is None
        assert result.data["rosterPromoteToAdmin"]["isAdmin"] is True

    def test_demote_from_admin(self):
        q = """
        mutation($id: Int!) {
            rosterDemoteFromAdmin(userId: $id) {
                ... on GrapheneRosterUser { id username isAdmin }
                ... on GrapheneRosterUserNotFoundError { message }
            }
        }
        """
        result = _execute(
            q,
            auth={"user_id": 1, "is_admin": True, "username": "admin"},
            variables={"id": 1},
        )
        assert result.errors is None
        assert result.data["rosterDemoteFromAdmin"]["isAdmin"] is False


class TestRosterChangePassword:
    def test_user_can_change_own_password(self):
        q = """
        mutation($id: Int!, $pw: String!) {
            rosterChangePassword(userId: $id, newPassword: $pw) {
                ... on GrapheneRosterUser { id username }
                ... on GrapheneRosterLoginRequiredError { message }
                ... on GrapheneRosterAdminRequiredError { message }
            }
        }
        """
        result = _execute(
            q,
            auth={"user_id": 2, "is_admin": False, "username": "alice"},
            variables={"id": 2, "pw": "newpass"},
        )
        assert result.errors is None
        assert result.data["rosterChangePassword"]["id"] == 2

    def test_user_cannot_change_others_password(self):
        q = """
        mutation($id: Int!, $pw: String!) {
            rosterChangePassword(userId: $id, newPassword: $pw) {
                ... on GrapheneRosterUser { id username }
                ... on GrapheneRosterAdminRequiredError { message }
                ... on GrapheneRosterLoginRequiredError { message }
            }
        }
        """
        result = _execute(
            q,
            auth={"user_id": 2, "is_admin": False, "username": "alice"},
            variables={"id": 1, "pw": "newpass"},
        )
        assert result.errors is None
        assert "Admin privileges required" in result.data["rosterChangePassword"]["message"]

    def test_admin_can_change_any_password(self):
        q = """
        mutation($id: Int!, $pw: String!) {
            rosterChangePassword(userId: $id, newPassword: $pw) {
                ... on GrapheneRosterUser { id username }
                ... on GrapheneRosterLoginRequiredError { message }
                ... on GrapheneRosterAdminRequiredError { message }
            }
        }
        """
        result = _execute(
            q,
            auth={"user_id": 1, "is_admin": True, "username": "admin"},
            variables={"id": 2, "pw": "newpass"},
        )
        assert result.errors is None
        assert result.data["rosterChangePassword"]["id"] == 2
