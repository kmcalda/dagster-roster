import os
import sys

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.responses import PlainTextResponse
from starlette.routing import Route
from starlette.testclient import TestClient

from dagster_roster.auth import _user_store, add_user
from dagster_roster.integration import (
    LOGIN_PAGE,
    LoginRequiredMiddleware,
    _fmt_login_error,
    _get_secret_key,
    _is_static_path,
)


def _make_test_app():
    from starlette.middleware.sessions import SessionMiddleware

    async def _secret(request):
        if "user_id" not in request.session:
            return PlainTextResponse("unauthorized", status_code=401)
        return PlainTextResponse("ok")

    async def _catch_all(request):
        return PlainTextResponse("catch-all")

    async def login_page(request):
        if request.method == "GET":
            from starlette.responses import HTMLResponse
            return HTMLResponse(LOGIN_PAGE.format(error=_fmt_login_error()))
        form = await request.form()
        from dagster_roster.auth import authenticate_user
        user = authenticate_user(form.get("username", ""), form.get("password", ""))
        if user is None:
            from starlette.responses import HTMLResponse
            return HTMLResponse(
                LOGIN_PAGE.format(error=_fmt_login_error("Invalid credentials")),
                status_code=401,
            )
        request.session["user_id"] = user.id
        request.session["is_admin"] = user.is_admin
        request.session["username"] = user.username
        from starlette.responses import RedirectResponse
        return RedirectResponse(url="/secret", status_code=302)

    async def logout_page(request):
        request.session.clear()
        from starlette.responses import RedirectResponse
        return RedirectResponse(url="/login", status_code=302)

    app = Starlette(
        middleware=[
            Middleware(SessionMiddleware, secret_key=_get_secret_key(), same_site="lax"),
            Middleware(LoginRequiredMiddleware),
        ],
        routes=[
            Route("/login", login_page, methods=["GET", "POST"]),
            Route("/logout", logout_page),
            Route("/secret", _secret),
            Route("/{path:path}", _catch_all),
        ],
    )
    return app


class TestIntegration:
    @classmethod
    def setup_class(cls):
        _user_store.clear()
        add_user("testuser", "testpass", is_admin=False)
        add_user("adminuser", "adminpass", is_admin=True)

    @classmethod
    def teardown_class(cls):
        _user_store.clear()

    def test_login_page_serves_html(self):
        app = _make_test_app()
        with TestClient(app) as client:
            resp = client.get("/login")
            assert resp.status_code == 200
            assert "Login" in resp.text
            assert "Sign in" in resp.text

    def test_login_success_redirects(self):
        app = _make_test_app()
        with TestClient(app) as client:
            resp = client.post(
                "/login",
                data={"username": "testuser", "password": "testpass"},
                follow_redirects=False,
            )
            assert resp.status_code == 302
            assert resp.headers["location"] == "/secret"

    def test_login_bad_credentials(self):
        app = _make_test_app()
        with TestClient(app) as client:
            resp = client.post(
                "/login", data={"username": "testuser", "password": "wrong"}
            )
            assert resp.status_code == 401
            assert "Invalid credentials" in resp.text

    def test_middleware_blocks_unauthenticated(self):
        app = _make_test_app()
        with TestClient(app) as client:
            resp = client.get("/secret", follow_redirects=False)
            assert resp.status_code == 302
            assert resp.headers["location"] == "/login"

    def test_middleware_allows_authenticated(self):
        app = _make_test_app()
        with TestClient(app) as client:
            client.post("/login", data={"username": "testuser", "password": "testpass"})
            resp = client.get("/secret")
            assert resp.status_code == 200
            assert resp.text == "ok"

    def test_middleware_allows_static_paths(self):
        app = _make_test_app()
        with TestClient(app) as client:
            resp = client.get("/static/js/app.js", follow_redirects=False)
            assert resp.status_code != 302
            assert resp.text == "catch-all"

    def test_logout_clears_session(self):
        app = _make_test_app()
        with TestClient(app) as client:
            client.post("/login", data={"username": "testuser", "password": "testpass"})
            resp = client.get("/logout", follow_redirects=False)
            assert resp.status_code == 302
            assert resp.headers["location"] == "/login"
            resp2 = client.get("/secret", follow_redirects=False)
            assert resp2.status_code == 302

    def test_nonexistent_path_redirects_to_login(self):
        app = _make_test_app()
        with TestClient(app) as client:
            resp = client.get("/nonexistent", follow_redirects=False)
            assert resp.status_code == 302
            assert resp.headers["location"] == "/login"

    def test_admin_session_fields(self):
        app = _make_test_app()
        with TestClient(app) as client:
            client.post(
                "/login", data={"username": "adminuser", "password": "adminpass"}
            )
            resp = client.get("/secret")
            assert resp.status_code == 200


class TestIsStaticPath:
    def test_js_path(self):
        assert _is_static_path("/static/js/main.abcd1234.js")

    def test_css_path(self):
        assert _is_static_path("/static/css/styles.css")

    def test_png_path(self):
        assert _is_static_path("/favicon.ico")
        assert _is_static_path("/assets/logo.png")

    def test_no_extension(self):
        assert not _is_static_path("/graphql")
        assert not _is_static_path("/")
        assert not _is_static_path("/login")
        assert not _is_static_path("/home")
