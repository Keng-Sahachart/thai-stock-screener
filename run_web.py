#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Entrypoint to run the Thai Stock Screener Web Dashboard."""

import argparse
import uvicorn


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Thai Stock Screener Web Dashboard")
    parser.add_argument("--host", default="0.0.0.0", help="Bind host (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=8000, help="Bind port (default: 8000)")
    parser.add_argument("--reload", action="store_true", help="Enable auto-reload for development")
    args = parser.parse_args()

    uvicorn.run(
        "web.main:app",
        host=args.host,
        port=args.port,
        reload=args.reload,
    )


if __name__ == "__main__":
    main()
