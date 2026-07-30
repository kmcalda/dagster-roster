"""Dagster webserver integration — adds session‑based auth to Dagster OSS.

Usage
-----
    from dagster_roster.integration import create_roster_app

    app = create_roster_app(workspace_process_context)
    # serve with uvicorn, e.g. uvicorn app:app
"""

import json as _json
import os
import re
import uuid
from typing import Optional

from starlette.middleware import Middleware
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.middleware.sessions import SessionMiddleware
from starlette.requests import Request
from starlette.responses import HTMLResponse, RedirectResponse, Response
from starlette.routing import Mount, Route

from dagster._core.storage.runs import SqlRunStorage

from dagster_roster.auth import _user_store, add_user, authenticate_user
from dagster_roster.graphql import build_roster_schema
from dagster_roster.models import User

try:
    from dagster_webserver.webserver import (
        DagsterTracedCounterMiddleware,
        DagsterWebserver,
    )
except ImportError:
    DagsterWebserver = None  # type: ignore
    DagsterTracedCounterMiddleware = None  # type: ignore


LOGIN_PAGE = """\
<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Login - Dagster</title>
<style>
  * {{ box-sizing: border-box; margin: 0; padding: 0; }}
  body {{
    font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
    background: #f5f5f5; display: flex; justify-content: center;
    align-items: center; min-height: 100vh;
  }}
  .card {{
    background: #fff; border-radius: 8px; padding: 2rem; width: 340px;
    box-shadow: 0 2px 8px rgba(0,0,0,.1);
  }}
  .logo {{ text-align: center; margin-bottom: 1.5rem; padding: 0 1rem; }}
  .logo img {{ width: 100px; height: auto; display: block; margin: 0 auto; }}
  .input-group {{ position: relative; margin-bottom: 1.25rem; width: 100%; }}
  .input-field {{
    width: 100%; padding: .6rem .75rem; font-size: .9rem; color: #333;
    background: #fff; border: 1.5px solid #d1d5db; border-radius: 6px;
    outline: none; transition: border-color .2s, box-shadow .2s;
    box-sizing: border-box;
  }}
  .input-field:focus {{
    border-color: #4f46e5;
    box-shadow: 0 0 0 3px rgba(79,70,229,.12);
  }}
  .floating-label {{
    position: absolute; pointer-events: none; left: .75rem; top: .6rem;
    color: #9ca3af; transition: all .2s ease; font-size: .9rem;
  }}
  .input-field:focus + .floating-label,
  .input-field:not(:placeholder-shown) + .floating-label {{
    top: -.6rem; left: .6rem; font-size: .75rem; padding: 0 .2rem;
    background: #fff; color: #4f46e5;
  }}
  button {{
    width: 100%; padding: .6rem; background: #4f46e5; color: #fff;
    border: none; border-radius: 6px; font-size: .95rem; font-weight: 500;
    cursor: pointer; transition: background .2s;
  }}
  button:hover {{ background: #4338ca; }}
  .error {{ color: #dc2626; margin-bottom: 1rem; text-align: center; font-size: .85rem; padding: .5rem; background: #fef2f2; border-radius: 6px; animation: shake .35s ease-in-out; }}
  @keyframes shake {{
    0%, 100% {{ transform: translateX(0); }}
    20% {{ transform: translateX(-6px); }}
    40% {{ transform: translateX(6px); }}
    60% {{ transform: translateX(-4px); }}
    80% {{ transform: translateX(4px); }}
  }}
  .input-group.has-error .input-field {{ border-color: #dc2626; }}
  .input-group.has-error .floating-label {{ color: #dc2626; }}
</style>
</head>
<body>
<div class="card">
  <div class="logo">
    <img src="https://cdn.prod.website-files.com/681399f654933b29e12fb8bd/6a4e96b15fd50cc9ecfc16b7_Dagster%20icon.svg" alt="Dagster"/>
  </div>
  <form method="post">
    {error}
    <div class="input-group">
      <input type="text" id="username" name="username" class="input-field" placeholder=" " required autofocus>
      <label for="username" class="floating-label">Username</label>
    </div>
    <div class="input-group">
      <input type="password" id="password" name="password" class="input-field" placeholder=" " required>
      <label for="password" class="floating-label">Password</label>
    </div>
    <button type="submit">Sign in</button>
  </form>
</div>
</body>
</html>"""


LOGOUT_STYLE = """\
<style nonce="NONCE-PLACEHOLDER">
#roster-sidebar-section {{border-top:1px solid var(--color-keyline-default);padding:4px 0;margin-top:4px;font-size:14px;color:var(--color-text-light)}}
#roster-sidebar-section .roster-trigger {{display:flex;align-items:center;gap:8px;cursor:pointer;padding:8px 16px 8px 12px;border-radius:8px;margin:0}}
#roster-sidebar-section .roster-trigger:hover .roster-uname {{text-decoration:none}}
#roster-sidebar-section .roster-trigger:hover {{background:var(--color-background-light-hover)}}
#roster-sidebar-section.roster-collapsed .roster-trigger {{justify-content:center;width:32px;padding:8px}}
#roster-sidebar-section.roster-collapsed .roster-uname {{display:none}}
#roster-sidebar-section .roster-avatar {{width:16px;height:16px;border-radius:50%;display:flex;align-items:center;justify-content:center;font-size:9px;font-weight:600;color:#fff;flex-shrink:0;line-height:1;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif}}
#roster-sidebar-section .roster-uname {{font-weight:400;color:var(--color-text-default);overflow:hidden;text-overflow:ellipsis;white-space:nowrap;text-transform:capitalize}}
.roster-menu {{position:fixed;background:var(--color-background-default);border:1px solid var(--color-keyline-default);border-radius:8px;padding:0;z-index:100;box-shadow:0 4px 16px var(--color-shadow-default);min-width:220px;display:none;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;font-size:14px;overflow:hidden}}
.roster-menu.roster-visible {{display:block}}
.roster-menu-header {{padding:16px 16px 12px}}
.roster-menu-name {{display:block;font-weight:600;color:var(--color-text-default);font-size:14px}}
.roster-menu-email {{display:block;color:var(--color-text-light);font-size:12px;margin-top:2px}}
.roster-menu hr {{border:none;border-top:1px solid var(--color-keyline-default);margin:0}}
.roster-menu-item {{display:flex;align-items:center;gap:8px;padding:10px 16px;color:var(--color-text-default);text-decoration:none;cursor:pointer}}
.roster-menu-item:hover {{background:var(--color-background-light-hover);text-decoration:none;color:var(--color-text-default)}}
.roster-menu-signout {{display:flex;align-items:center;gap:8px;color:var(--color-accent-primary)}}
.roster-menu-signout svg {{flex-shrink:0}}
.roster-deploy-items {{display:block;padding:8px 0 4px;margin-top:4px;border-top:1px solid var(--color-keyline-default)}}
.roster-deploy-item {{display:flex;align-items:center;gap:8px;padding:8px 16px 8px 15px;font-size:14px;text-decoration:none;border-radius:8px;margin:2px 0}}
.roster-deploy-item:link,.roster-deploy-item:visited {{color:var(--color-text-default)}}
.roster-deploy-items.roster-collapsed .roster-deploy-item {{padding:8px 9px;justify-content:center}}
.roster-deploy-items.roster-collapsed .roster-deploy-label {{display:none}}
.roster-deploy-item:hover {{background:var(--color-background-light-hover);text-decoration:none}}
</style>"""

LOGOUT_SCRIPT = """\
<script nonce="NONCE-PLACEHOLDER">
(function(){{
  var u = {username_json};
  var p = {prefix_json};
  if (!u) return;
  function e(s){{var d=document.createElement('div');d.appendChild(document.createTextNode(s));return d.innerHTML}}
  function c(s){{var p=['#4f46e5','#059669','#d97706','#dc2626','#7c3aed','#0891b2','#be185d','#65a30d'],h=0,i;for(i=0;i<s.length;i++) h=s.charCodeAt(i)+((h<<5)-h);return p[Math.abs(h)%p.length]}}
  function cap(s){{return s.charAt(0).toUpperCase()+s.slice(1)}}
  function i(){{
    if (document.getElementById('roster-sidebar-section')) return true;
    var nav = document.querySelector('nav');
    if (!nav) return false;
    var bg = nav.querySelector('[class*="bottomGroups"]');
    if (!bg) return false;
    bg.insertAdjacentHTML('beforeend',
      '<div id="roster-sidebar-section">' +
      '<div class="roster-trigger">' +
      '<span class="roster-avatar" style="background:'+c(u)+'">'+e(u[0].toUpperCase())+'</span>' +
      '<span class="roster-uname">'+e(u)+'</span>' +
      '</div>' +
      '</div>'
    );
    var menu = document.createElement('div');
    menu.className = 'roster-menu';
    menu.innerHTML =
      '<div class="roster-menu-header">' +
      '<span class="roster-menu-name">'+e(cap(u))+'</span>' +
      '<span class="roster-menu-email">'+e(u)+'@dagsterlabs.com</span>' +
      '</div><hr>' +
      '<a class="roster-menu-item" href="'+p+'/users">' +
      '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" style="display:block;flex-shrink:0"><path d="M18 8A6 6 0 0 0 6 8c0 7-3 9-3 9h18s-3-2-3-9"/><path d="M13.73 21a2 2 0 0 1-3.46 0"/></svg>' +
      'User settings</a>' +
      '<hr><a class="roster-menu-item roster-menu-signout" href="'+p+'/logout">' +
      '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4"/><polyline points="16 17 21 12 16 7"/><line x1="21" y1="12" x2="9" y2="12"/></svg>' +
      'Sign out</a>';
    document.body.appendChild(menu);
    document.getElementById('roster-sidebar-section').querySelector('.roster-trigger').onclick = function(ev){{
      ev.stopPropagation();
      var r = this.getBoundingClientRect();
      menu.style.left = r.left + 'px';
      menu.style.bottom = (window.innerHeight - r.top + 4) + 'px';
      menu.classList.toggle('roster-visible');
    }};
    document.addEventListener('click', function(ev){{
      if (!menu.contains(ev.target) && !document.querySelector('.roster-trigger').contains(ev.target)) {{
        menu.classList.remove('roster-visible');
      }}
    }});
    var ro2 = new ResizeObserver(function(e){{
      var s = document.getElementById('roster-sidebar-section');
      if (s) s.classList.toggle('roster-collapsed', e[0].contentRect.width < 64);
    }});
    ro2.observe(nav);
    return true;
  }}
  function injectNavItems(){{
    var nav = document.querySelector('nav');
    if (!nav) {{ setTimeout(injectNavItems, 300); return; }}
    var link = nav.querySelector('a[href*="/deployment"],a[href*="/Deployment"]');
    if (!link) {{
      var allEls = nav.querySelectorAll('*');
      for (var i = 0; i < allEls.length; i++) {{
        if (allEls[i].textContent.trim() === 'Deployment') {{
          link = allEls[i];
          break;
        }}
      }}
    }}
    if (!link) {{ setTimeout(injectNavItems, 300); return; }}
    var parent = link.closest('[class*="group"],[class*="Group"]') || link.parentElement;
    if (!parent || parent.querySelector('.roster-deploy-items')) return;
    var container = document.createElement('div');
    container.className = 'roster-deploy-items';
    container.innerHTML =
      '<a class="roster-deploy-item" href="#" onclick="showUsers();return false;">' +
      '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" style="display:block;flex-shrink:0"><path d="M17 21v-2a4 4 0 0 0-4-4H5a4 4 0 0 0-4 4v2"/><circle cx="9" cy="7" r="4"/><path d="M23 21v-2a4 4 0 0 0-3-3.87"/><path d="M16 3.13a4 4 0 0 1 0 7.75"/></svg>' +
      '<span class="roster-deploy-label">Users</span></a>' +
      '<a class="roster-deploy-item" href="'+p+'/roles">' +
      '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" style="display:block;flex-shrink:0"><path d="M12 1L3 5v6c0 5.55 3.84 10.74 9 12 5.16-1.26 9-6.45 9-12V5l-9-4z"/><polyline points="9 12 11 14 15 10"/></svg>' +
      '<span class="roster-deploy-label">Roles</span></a>' +
      '<a class="roster-deploy-item" href="'+p+'/audit-log">' +
      '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" style="display:block;flex-shrink:0"><path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z"/><polyline points="14 2 14 8 20 8"/><line x1="16" y1="13" x2="8" y2="13"/><line x1="16" y1="17" x2="8" y2="17"/></svg>' +
      '<span class="roster-deploy-label">Audit log</span></a>';
    parent.appendChild(container);
    var ro = new ResizeObserver(function(entries){{
      container.classList.toggle('roster-collapsed', entries[0].contentRect.width < 64);
    }});
    ro.observe(parent);
  }}
  if (!i()){{var o=new MutationObserver(function(){{if(i()){{o.disconnect();injectNavItems();}}}});o.observe(document.body,{{childList:true,subtree:true}});setTimeout(function(){{o.disconnect()}},15000)}}
  else {{injectNavItems();}}
  function showUsers(){{
    var c = document.querySelector('[class*=\"page\"]') || document.querySelector('main') || document.getElementById('__next')?.querySelector('div>div');
    if (c) {{
      c.innerHTML = '<div class=\"roster-page\" style=\"padding:24px\"><h1 style=\"font-size:20px;font-weight:600;margin-bottom:12px\">Users</h1><p style=\"color:var(--color-text-light)\">User management page coming soon.</p></div>';
    }}
  }}
}})();
</script>"""

INJECTED_LOGOUT_SCRIPT = LOGOUT_STYLE + LOGOUT_SCRIPT


def _fmt_login_error(msg: str = "") -> str:
    if msg:
        return f'<div class="error">{msg}</div>'
    return ""


def _get_secret_key() -> str:
    return os.environ.get("DAGSTER_ROSTER_SECRET_KEY", "dev-secret-change-me")


def _is_static_path(path: str) -> bool:
    last = path.rstrip("/").split("/")[-1]
    return bool(re.search(r"\.[a-zA-Z0-9]+$", last))


def ensure_admin_user(username: str = "admin", password: str | None = None) -> User:
    """Create a default admin user if no users exist yet.

    If *password* is omitted it is read from the environment variable
    ``DAGSTER_ROSTER_ADMIN_PASSWORD`` or falls back to ``"admin"``.
    """
    if _user_store:
        raise RuntimeError("User store is not empty; refusing to create default admin")
    pw = password or os.environ.get("DAGSTER_ROSTER_ADMIN_PASSWORD", "admin")
    return add_user(username, pw, is_admin=True)


class LoginRequiredMiddleware(BaseHTTPMiddleware):
    """Starlette middleware that blocks unauthenticated requests.

    Public paths (``/login``, ``/logout``) and static assets (paths with
    a file extension) are always allowed.
    """

    async def dispatch(self, request: Request, call_next):
        path = request.url.path.rstrip("/") or "/"

        if path in ("/login", "/logout"):
            return await call_next(request)

        if _is_static_path(path):
            return await call_next(request)

        if "user_id" not in request.session:
            return RedirectResponse(url="/login", status_code=302)

        return await call_next(request)


class RosterDagsterWebserver(DagsterWebserver):
    """A :class:`DagsterWebserver` subclass with session‑based authentication.

    Adds ``/login`` and ``/logout`` routes and a middleware that requires
    authentication for all non‑static paths.
    """

    def build_graphql_schema(self):
        return build_roster_schema()

    async def index_html_endpoint(self, request: Request):
        index_path = self.relative_path("webapp/build/index.html")
        with self.request_context(request) as context:
            run_storage_id = None
            if isinstance(context.instance.run_storage, SqlRunStorage):
                run_storage_id = context.instance.run_storage.get_run_storage_id()
            try:
                with open(index_path, encoding="utf8") as f:
                    rendered = f.read()
                    nonce = uuid.uuid4().hex
                    headers = {
                        **{"Content-Security-Policy": self.make_csp_header(nonce)},
                        **self.make_security_headers(),
                    }
                    content = (
                        rendered.replace(
                            "BUILDTIME_ASSETPREFIX_REPLACE_ME",
                            f"{self._app_path_prefix}",
                        )
                        .replace("__PATH_PREFIX__", self._app_path_prefix)
                        .replace("__INSTANCE_ID__", run_storage_id or "")
                        .replace(
                            '"__TELEMETRY_ENABLED__"',
                            str(context.instance.telemetry_enabled).lower(),
                        )
                        .replace("NONCE-PLACEHOLDER", nonce)
                    )
                    if self._live_data_poll_rate:
                        content = content.replace(
                            "__LIVE_DATA_POLL_RATE__", str(self._live_data_poll_rate)
                        )

                    username = request.session.get("username", "")
                    script = INJECTED_LOGOUT_SCRIPT.format(
                        username_json=_json.dumps(username),
                        prefix_json=_json.dumps(self._app_path_prefix or ""),
                    ).replace("NONCE-PLACEHOLDER", nonce)
                    content = content.replace("</body>", script + "</body>")
                    return HTMLResponse(content, headers=headers)
            except FileNotFoundError:
                raise Exception("Can't find webapp files.")

    async def login_page(self, request: Request) -> Response:
        if request.method == "GET":
            return HTMLResponse(
                LOGIN_PAGE.format(error=_fmt_login_error())
            )

        form = await request.form()
        username = form.get("username", "")
        password = form.get("password", "")
        user = authenticate_user(username, password)
        if user is None:
            return HTMLResponse(
                LOGIN_PAGE.format(error=_fmt_login_error("Invalid credentials")),
                status_code=401,
            )

        request.session["user_id"] = user.id
        request.session["is_admin"] = user.is_admin
        request.session["username"] = user.username
        return RedirectResponse(url="/", status_code=302)

    async def logout_page(self, request: Request) -> Response:
        request.session.clear()
        return RedirectResponse(url="/login", status_code=302)

    async def users_page(self, request: Request) -> Response:
        return RedirectResponse(url="/", status_code=302)

    def build_middleware(self) -> list[Middleware]:
        return [
            Middleware(
                SessionMiddleware,
                secret_key=_get_secret_key(),
                same_site="lax",
            ),
            Middleware(LoginRequiredMiddleware),
            Middleware(DagsterTracedCounterMiddleware),
        ]

    def build_routes(self):
        parent_routes = super().build_routes()
        auth_routes = [
            Route("/login", self.login_page, methods=["GET", "POST"]),
            Route("/logout", self.logout_page),
            Route("/users", self.users_page),
        ]

        if self._app_path_prefix:
            mount = parent_routes[0]
            new_inner = auth_routes + mount.routes
            return [Mount(self._app_path_prefix, routes=new_inner), parent_routes[1]]

        return auth_routes + parent_routes


def create_roster_app(
    workspace_process_context,
    path_prefix: str = "",
    live_data_poll_rate: Optional[float] = None,
    **kwargs,
):
    """Create a Starlette ASGI app with Dagster + roster authentication.

    This is a drop‑in replacement for
    ``dagster_webserver.app.create_app_from_workspace_process_context``.
    """
    server = RosterDagsterWebserver(
        workspace_process_context,
        path_prefix,
        live_data_poll_rate,
    )
    return server.create_asgi_app(**kwargs)
