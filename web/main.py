"""FastAPI application entrypoint for Thai Stock Screener Web Dashboard."""

from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from web.db import close_pool, init_pool
from web.routers import ai_radar, performance, portfolio, screener, stock_detail

STATIC_DIR = Path(__file__).resolve().parent / "static"
STATIC_DIR.mkdir(parents=True, exist_ok=True)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Initialize PostgreSQL connection pool on startup and close on shutdown."""
    init_pool()
    try:
        yield
    finally:
        close_pool()


app = FastAPI(
    title="Thai Stock Screener Web Dashboard",
    description="Read-only analytical dashboard for Thai stock uptrend screening, charts, AI radar, and portfolio.",
    version="1.0.0",
    lifespan=lifespan,
)

app.include_router(screener.router, prefix="/api")
app.include_router(stock_detail.router, prefix="/api")
app.include_router(portfolio.router, prefix="/api")
app.include_router(ai_radar.router, prefix="/api")
app.include_router(performance.router, prefix="/api")

app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/", include_in_schema=False)
def serve_index():
    """Serve the main SPA HTML page."""
    return FileResponse(str(STATIC_DIR / "index.html"))
