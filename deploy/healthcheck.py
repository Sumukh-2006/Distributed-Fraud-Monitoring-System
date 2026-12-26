"""Healthy when the dashboard snapshot is under 90 seconds old."""
import os
import sys
import time

path = os.path.join(os.getenv("SNAPSHOT_DIR", "/snapshot"), "current", "status.json")
sys.exit(0 if os.path.exists(path) and time.time() - os.path.getmtime(path) < 90 else 1)
