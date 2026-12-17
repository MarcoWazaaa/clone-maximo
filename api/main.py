"""
Punto de entrada FastAPI para el sistema LSDFMS.

Configurado para despliegue en Render en un solo Web Service (0.0.0.0:$PORT),
con inicialización en runtime (compatible con disco persistente en /var/data
o modo efímero en /tmp) y recuperación automática de cola al arranque.
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from api.routes import router
from core.config import Settings, get_settings
from core.queue import JobQueueManager

STATIC_DIR = Path(__file__).resolve().parent / "static"


def create_app(data_dir_override: str | Path | None = None, start_worker: bool = True) -> FastAPI:
    """Factory de aplicación FastAPI (facilita pruebas aisladas y producción)."""
    settings: Settings = get_settings(data_dir_override)
    queue = JobQueueManager(settings)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if start_worker:
            queue.start()
        else:
            queue.initialize_and_recover()
        try:
            yield
        finally:
            if start_worker:
                queue.stop()

    app = FastAPI(
        title="LSDFMS - Gestión y Compactación de Deudas Universitarias",
        version="1.0.0",
        description=(
            "Large Scale Data File Management System con INDEX(), PACK() e INDEXPACK() "
            "paralelos, evaluado bajo la metodología HPC de Himanshu Sharma (2019)."
        ),
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.state.queue = queue

    app.include_router(router)
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    @app.get("/", include_in_schema=False)
    def serve_dashboard():
        return FileResponse(STATIC_DIR / "index.html")

    return app


app = create_app()

if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("PORT", "8000"))
    uvicorn.run("api.main:app", host="0.0.0.0", port=port, reload=False)
