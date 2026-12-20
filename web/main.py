"""FastAPI application entrypoint for Thai Stock Screener Web Dashboard."""

from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from web.db import close_pool, init_pool
from web.routers import ai_radar, orders, performance, portfolio, preferences, screener, stock_detail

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
app.include_router(orders.router, prefix="/api")
app.include_router(portfolio.router, prefix="/api")
app.include_router(ai_radar.router, prefix="/api")
app.include_router(performance.router, prefix="/api")
app.include_router(preferences.router, prefix="/api")

app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/", include_in_schema=False)
@app.get("/screener", include_in_schema=False)
@app.get("/portfolio", include_in_schema=False)
@app.get("/ai-radar", include_in_schema=False)
@app.get("/performance", include_in_schema=False)
@app.get("/stocks/{symbol}", include_in_schema=False)
def serve_index(symbol: str = None):
    """Serve the main SPA HTML page for all client-side routes."""
    return FileResponse(str(STATIC_DIR / "index.html"))
