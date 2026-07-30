"""Custom GraphQL types, mutations, and queries for user management.

These types are designed to be injected into Dagster's schema by
overriding ``build_graphql_schema()`` on ``RosterDagsterWebserver``.
"""

import graphene

from dagster_roster.admin import delete_user as roster_delete_user
from dagster_roster.admin import list_users as roster_list_users
from dagster_roster.admin import promote_to_admin as roster_promote_to_admin
from dagster_roster.auth import _user_store, add_user, get_user_by_username
from dagster_roster.models import User

# ------------------------------------------------------------------
# Helper
# ------------------------------------------------------------------

def _require_auth(graphene_info) -> dict | None:
    """Check authentication and return (request, session) or an error dict."""
    request = getattr(graphene_info.context, "source", None)
    if request is None:
        return None
    session = getattr(request, "session", {})
    if "user_id" not in session:
        return None
    return {"user_id": session["user_id"], "is_admin": session.get("is_admin", False)}


def _require_admin(graphene_info):
    auth = _require_auth(graphene_info)
    if auth is None:
        return None
    if not auth["is_admin"]:
        return None
    return auth


def _user_to_dict(user: User) -> dict:
    return {"id": user.id, "username": user.username, "is_admin": user.is_admin}


def _find_user(user_id: int) -> User | None:
    return _user_store.get(user_id)


# ------------------------------------------------------------------
# Output types
# ------------------------------------------------------------------

class GrapheneRosterUser(graphene.ObjectType):
    id = graphene.NonNull(graphene.Int)
    username = graphene.NonNull(graphene.String)
    is_admin = graphene.NonNull(graphene.Boolean)


class GrapheneRosterCurrentUser(graphene.ObjectType):
    id = graphene.NonNull(graphene.Int)
    username = graphene.NonNull(graphene.String)
    is_admin = graphene.NonNull(graphene.Boolean)
    is_authenticated = graphene.NonNull(graphene.Boolean)


class GrapheneRosterUserNotFoundError(graphene.ObjectType):
    message = graphene.NonNull(graphene.String)
    user_id = graphene.NonNull(graphene.Int)


class GrapheneRosterLoginRequiredError(graphene.ObjectType):
    message = graphene.NonNull(graphene.String)


class GrapheneRosterAdminRequiredError(graphene.ObjectType):
    message = graphene.NonNull(graphene.String)


class GrapheneRosterDeleteSuccess(graphene.ObjectType):
    message = graphene.NonNull(graphene.String)
    user_id = graphene.NonNull(graphene.Int)


# ------------------------------------------------------------------
# Union results
# ------------------------------------------------------------------

class GrapheneRosterUserResult(graphene.Union):
    class Meta:
        types = (
            GrapheneRosterUser,
            GrapheneRosterUserNotFoundError,
            GrapheneRosterLoginRequiredError,
            GrapheneRosterAdminRequiredError,
        )


class GrapheneRosterDeleteUserResult(graphene.Union):
    class Meta:
        types = (
            GrapheneRosterDeleteSuccess,
            GrapheneRosterUserNotFoundError,
            GrapheneRosterLoginRequiredError,
            GrapheneRosterAdminRequiredError,
        )


class GrapheneRosterUsersResult(graphene.Union):
    class Meta:
        types = (
            graphene.List(graphene.NonNull(GrapheneRosterUser)),
            GrapheneRosterLoginRequiredError,
            GrapheneRosterAdminRequiredError,
        )


# ------------------------------------------------------------------
# Mutations
# ------------------------------------------------------------------

class GrapheneRosterCreateUserMutation(graphene.Mutation):
    Output = graphene.NonNull(GrapheneRosterUserResult)

    class Arguments:
        username = graphene.NonNull(graphene.String)
        password = graphene.NonNull(graphene.String)
        is_admin = graphene.Boolean(default_value=False)

    class Meta:
        name = "RosterCreateUser"

    def mutate(self, graphene_info, username, password, is_admin=False):
        auth = _require_admin(graphene_info)
        if auth is None:
            if _require_auth(graphene_info) is None:
                return GrapheneRosterLoginRequiredError(
                    message="Authentication required"
                )
            return GrapheneRosterAdminRequiredError(
                message="Admin privileges required"
            )

        if get_user_by_username(username) is not None:
            return GrapheneRosterUserNotFoundError(
                message=f"User '{username}' already exists",
                user_id=-1,
            )

        user = add_user(username, password, is_admin=is_admin)
        return GrapheneRosterUser(**_user_to_dict(user))


class GrapheneRosterDeleteUserMutation(graphene.Mutation):
    Output = graphene.NonNull(GrapheneRosterDeleteUserResult)

    class Arguments:
        user_id = graphene.NonNull(graphene.Int)

    class Meta:
        name = "RosterDeleteUser"

    def mutate(self, graphene_info, user_id):
        auth = _require_admin(graphene_info)
        if auth is None:
            if _require_auth(graphene_info) is None:
                return GrapheneRosterLoginRequiredError(
                    message="Authentication required"
                )
            return GrapheneRosterAdminRequiredError(
                message="Admin privileges required"
            )

        deleted = roster_delete_user(user_id)
        if not deleted:
            return GrapheneRosterUserNotFoundError(
                message=f"User with id {user_id} not found",
                user_id=user_id,
            )
        return GrapheneRosterDeleteSuccess(
            message=f"User {user_id} deleted",
            user_id=user_id,
        )


class GrapheneRosterPromoteToAdminMutation(graphene.Mutation):
    Output = graphene.NonNull(GrapheneRosterUserResult)

    class Arguments:
        user_id = graphene.NonNull(graphene.Int)

    class Meta:
        name = "RosterPromoteToAdmin"

    def mutate(self, graphene_info, user_id):
        auth = _require_admin(graphene_info)
        if auth is None:
            if _require_auth(graphene_info) is None:
                return GrapheneRosterLoginRequiredError(
                    message="Authentication required"
                )
            return GrapheneRosterAdminRequiredError(
                message="Admin privileges required"
            )

        success = roster_promote_to_admin(user_id)
        if not success:
            return GrapheneRosterUserNotFoundError(
                message=f"User with id {user_id} not found",
                user_id=user_id,
            )
        user = _find_user(user_id)
        return GrapheneRosterUser(**_user_to_dict(user))


class GrapheneRosterDemoteFromAdminMutation(graphene.Mutation):
    Output = graphene.NonNull(GrapheneRosterUserResult)

    class Arguments:
        user_id = graphene.NonNull(graphene.Int)

    class Meta:
        name = "RosterDemoteFromAdmin"

    def mutate(self, graphene_info, user_id):
        auth = _require_admin(graphene_info)
        if auth is None:
            if _require_auth(graphene_info) is None:
                return GrapheneRosterLoginRequiredError(
                    message="Authentication required"
                )
            return GrapheneRosterAdminRequiredError(
                message="Admin privileges required"
            )

        user = _find_user(user_id)
        if user is None:
            return GrapheneRosterUserNotFoundError(
                message=f"User with id {user_id} not found",
                user_id=user_id,
            )
        user.is_admin = False
        return GrapheneRosterUser(**_user_to_dict(user))


class GrapheneRosterChangePasswordMutation(graphene.Mutation):
    Output = graphene.NonNull(GrapheneRosterUserResult)

    class Arguments:
        user_id = graphene.NonNull(graphene.Int)
        new_password = graphene.NonNull(graphene.String)

    class Meta:
        name = "RosterChangePassword"

    def mutate(self, graphene_info, user_id, new_password):
        auth = _require_auth(graphene_info)
        if auth is None:
            return GrapheneRosterLoginRequiredError(
                message="Authentication required"
            )

        # Users can change their own password; admins can change anyone's
        if auth["user_id"] != user_id and not auth["is_admin"]:
            return GrapheneRosterAdminRequiredError(
                message="Admin privileges required to change another user's password"
            )

        user = _find_user(user_id)
        if user is None:
            return GrapheneRosterUserNotFoundError(
                message=f"User with id {user_id} not found",
                user_id=user_id,
            )

        from dagster_roster.auth import hash_password
        user.hashed_password = hash_password(new_password)
        return GrapheneRosterUser(**_user_to_dict(user))


# ------------------------------------------------------------------
# Queries
# ------------------------------------------------------------------

class GrapheneRosterUsersQuery(graphene.ObjectType):
    roster_users = graphene.List(
        graphene.NonNull(GrapheneRosterUser),
    )
    roster_current_user = graphene.NonNull(GrapheneRosterCurrentUser)

    class Meta:
        name = "RosterQuery"

    def resolve_roster_users(self, graphene_info):
        auth = _require_admin(graphene_info)
        if auth is None:
            return []
        return [GrapheneRosterUser(**_user_to_dict(u)) for u in _user_store.values()]

    def resolve_roster_current_user(self, graphene_info):
        auth = _require_auth(graphene_info)
        if auth is None:
            return GrapheneRosterCurrentUser(
                id=-1, username="", is_admin=False, is_authenticated=False
            )
        user = _find_user(auth["user_id"])
        if user is None:
            return GrapheneRosterCurrentUser(
                id=-1, username="", is_admin=False, is_authenticated=False
            )
        return GrapheneRosterCurrentUser(
            id=user.id,
            username=user.username,
            is_admin=user.is_admin,
            is_authenticated=True,
        )


# ------------------------------------------------------------------
# Extended root types & schema builder
# ------------------------------------------------------------------

def build_roster_schema():
    """Build a Graphene schema that extends Dagster's standard schema with
    roster user‑management fields.

    Replaces ``dagster_graphql.schema.create_schema``.
    """
    import graphene
    from dagster_graphql.schema import types as dagster_types
    from dagster_graphql.schema.roots.mutation import GrapheneMutation
    from dagster_graphql.schema.roots.query import GrapheneQuery
    from dagster_graphql.schema.roots.subscription import GrapheneSubscription

    class RosterExtendedMutation(GrapheneMutation):
        roster_create_user = GrapheneRosterCreateUserMutation.Field()
        roster_delete_user = GrapheneRosterDeleteUserMutation.Field()
        roster_promote_to_admin = GrapheneRosterPromoteToAdminMutation.Field()
        roster_demote_from_admin = GrapheneRosterDemoteFromAdminMutation.Field()
        roster_change_password = GrapheneRosterChangePasswordMutation.Field()

        class Meta:
            name = "Mutation"

    class RosterExtendedQuery(GrapheneQuery):
        roster_users = graphene.List(
            graphene.NonNull(GrapheneRosterUser),
        )
        roster_current_user = graphene.NonNull(GrapheneRosterCurrentUser)

        class Meta:
            name = "Query"

        def resolve_roster_users(self, graphene_info):
            auth = _require_admin(graphene_info)
            if auth is None:
                return []
            return [
                GrapheneRosterUser(**_user_to_dict(u))
                for u in _user_store.values()
            ]

        def resolve_roster_current_user(self, graphene_info):
            auth = _require_auth(graphene_info)
            if auth is None:
                return GrapheneRosterCurrentUser(
                    id=-1, username="", is_admin=False, is_authenticated=False
                )
            user = _find_user(auth["user_id"])
            if user is None:
                return GrapheneRosterCurrentUser(
                    id=-1, username="", is_admin=False, is_authenticated=False
                )
            return GrapheneRosterCurrentUser(
                id=user.id,
                username=user.username,
                is_admin=user.is_admin,
                is_authenticated=True,
            )

    return graphene.Schema(
        query=RosterExtendedQuery,
        mutation=RosterExtendedMutation,
        subscription=GrapheneSubscription,
        types=dagster_types(),
        auto_camelcase=True,
    )
