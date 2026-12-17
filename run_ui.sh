#!/bin/bash
cd "$(dirname "$0")"
exec env -u PYTHONPATH .venv/bin/python ui.py
