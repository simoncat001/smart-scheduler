"""Serve the local settings page even before a scheduler database exists."""
from pathlib import Path

from fastapi import APIRouter, FastAPI
from fastapi.responses import FileResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles

from app.config import PROJECT_DIR, get_settings
from app.workflows.assistant_settings import register_assistant_settings


def create_setup_app(settings=None, dist: Path | None = None):
    app = FastAPI(title="Smart Scheduler 配置")
    app.state.settings = settings or get_settings(use_configured_postgres=False)
    router = APIRouter(prefix="/api/v1")
    register_assistant_settings(router)
    app.include_router(router)
    root = dist or PROJECT_DIR / "ui" / "dist"
    app.mount("/assets", StaticFiles(directory=root / "assets", check_dir=False), name="assets")

    @app.get("/", include_in_schema=False)
    def index(view: str = ""):
        if view != "assistant-settings":
            return RedirectResponse("/?view=assistant-settings")
        return FileResponse(root / "index.html")

    return app


def main():
    import argparse
    import uvicorn

    parser = argparse.ArgumentParser(description="打开本机配置服务，设置模型网关与 PostgreSQL 连接")
    parser.add_argument("--port", type=int, default=8012)
    args = parser.parse_args()
    uvicorn.run(create_setup_app(), host="127.0.0.1", port=args.port, proxy_headers=False)


if __name__ == "__main__":
    main()
