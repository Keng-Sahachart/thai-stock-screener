"""User preferences (watchlist & saved custom filter preset) persisted in PostgreSQL."""

from typing import Any, Dict, List

from fastapi import APIRouter
from pydantic import BaseModel, Field
from psycopg2.extras import Json

from web.db import get_cursor

router = APIRouter(tags=["preferences"])

_TABLE_READY = False


def ensure_preferences_table() -> None:
    """Ensure public.web_user_preferences exists."""
    global _TABLE_READY
    if _TABLE_READY:
        return
    with get_cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS public.web_user_preferences (
                pref_key TEXT PRIMARY KEY,
                pref_value JSONB NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
    _TABLE_READY = True


class WatchlistPayload(BaseModel):
    symbols: List[str] = Field(default_factory=list)


class CustomFilterPayload(BaseModel):
    filter: Dict[str, Any] = Field(default_factory=dict)


@router.get("/preferences")
def get_preferences():
    """Return saved watchlist and custom filter preset from PostgreSQL."""
    ensure_preferences_table()
    with get_cursor() as cur:
        cur.execute(
            """
            SELECT pref_key, pref_value
            FROM public.web_user_preferences
            WHERE pref_key IN ('watchlist', 'custom_filter')
            """
        )
        rows = cur.fetchall()

    data: Dict[str, Any] = {
        "watchlist": [],
        "custom_filter": None,
    }
    for row in rows:
        key = row["pref_key"]
        val = row["pref_value"]
        if key == "watchlist" and isinstance(val, list):
            data["watchlist"] = [str(s).strip().upper() for s in val if str(s).strip()]
        elif key == "custom_filter" and isinstance(val, dict):
            data["custom_filter"] = val
    return data


@router.put("/preferences/watchlist")
def save_watchlist(payload: WatchlistPayload):
    """Persist the user's watchlist symbols in PostgreSQL."""
    ensure_preferences_table()
    cleaned: List[str] = []
    seen = set()
    for raw in payload.symbols:
        sym = str(raw).strip().upper()
        if sym and sym not in seen:
            seen.add(sym)
            cleaned.append(sym)

    with get_cursor() as cur:
        cur.execute(
            """
            INSERT INTO public.web_user_preferences (pref_key, pref_value, updated_at)
            VALUES ('watchlist', %s, NOW())
            ON CONFLICT (pref_key)
            DO UPDATE SET pref_value = EXCLUDED.pref_value, updated_at = NOW()
            """,
            (Json(cleaned),),
        )
    return {"watchlist": cleaned}


@router.put("/preferences/custom-filter")
def save_custom_filter(payload: CustomFilterPayload):
    """Persist the user's saved custom filter preset in PostgreSQL."""
    ensure_preferences_table()
    with get_cursor() as cur:
        cur.execute(
            """
            INSERT INTO public.web_user_preferences (pref_key, pref_value, updated_at)
            VALUES ('custom_filter', %s, NOW())
            ON CONFLICT (pref_key)
            DO UPDATE SET pref_value = EXCLUDED.pref_value, updated_at = NOW()
            """,
            (Json(payload.filter),),
        )
    return {"custom_filter": payload.filter}


@router.delete("/preferences/custom-filter")
def delete_custom_filter():
    """Remove the saved custom filter preset from PostgreSQL."""
    ensure_preferences_table()
    with get_cursor() as cur:
        cur.execute(
            "DELETE FROM public.web_user_preferences WHERE pref_key = 'custom_filter'"
        )
    return {"custom_filter": None}
