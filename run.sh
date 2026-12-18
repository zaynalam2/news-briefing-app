#!/bin/sh
# Start The Briefing on http://localhost:8000
cd "$(dirname "$0")" && exec .venv/bin/python -u server.py
