"""Serve the built UI dashboard from FastAPI.

The UI is a React SPA built with Vite. Production assets live in ``ui/dist/``.
A catch-all route serves ``index.html`` for any ``/ui/*`` path that does not
match a static file, enabling React Router's client-side routing.

If the ``ui/dist/`` directory does not exist (e.g. on a dev machine that has
not built the UI), a warning is logged and the API continues without the UI.
"""

from __future__ import annotations

from pathlib import Path

import structlog
from fastapi import APIRouter, Request
from fastapi.responses import FileResponse, HTMLResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles

logger = structlog.get_logger(__name__)

router = APIRouter()

# Resolve the dist directory relative to the project root.
# The package lives at src/rfid_middleware/api/ui.py — walk up to the repo root.
_PACKAGE_DIR = Path(__file__).resolve().parent  # api/
_PROJECT_ROOT = _PACKAGE_DIR.parent.parent.parent  # repo root
_UI_DIST = _PROJECT_ROOT / "ui" / "dist"


def mount_ui(app: "fastapi.FastAPI") -> None:  # noqa: F821 — forward ref
    """Mount the UI static files and catch-all route on *app*.

    Call this from ``create_app()`` **after** all API routers have been
    registered so the catch-all ``/ui/{path}`` route does not shadow API
    endpoints.
    """
    if not _UI_DIST.is_dir():
        logger.warning("ui_dist_not_found", path=str(_UI_DIST),
                        hint="Run 'npm run build' in ui/ to generate production assets")
        return

    # Convenience redirect: / -> /ui/
    @app.get("/", include_in_schema=False)
    async def _root_redirect() -> RedirectResponse:
        return RedirectResponse(url="/ui/", status_code=302)

    # Mount static assets (JS, CSS, images) under /ui/assets/
    assets_dir = _UI_DIST / "assets"
    if assets_dir.is_dir():
        app.mount(
            "/ui/assets",
            StaticFiles(directory=str(assets_dir)),
            name="ui-assets",
        )

    # Serve favicon from dist root
    @app.get("/ui/favicon.ico", include_in_schema=False)
    async def _favicon() -> FileResponse:
        favicon = _UI_DIST / "favicon.ico"
        if favicon.exists():
            return FileResponse(str(favicon))
        return FileResponse(str(_UI_DIST / "index.html"), status_code=404)

    # Catch-all: serve index.html for any /ui path (client-side routing)
    @app.get("/ui/{path:path}", include_in_schema=False)
    async def _ui_catchall(request: Request, path: str = "") -> HTMLResponse:  # noqa: ARG001
        index = _UI_DIST / "index.html"
        if not index.exists():
            return HTMLResponse("<h1>UI not built</h1>", status_code=404)
        return HTMLResponse(index.read_text(encoding="utf-8"))

    logger.info("ui_mounted", dist_path=str(_UI_DIST))
