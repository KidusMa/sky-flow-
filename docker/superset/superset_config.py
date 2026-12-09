"""Superset settings for SkyFlow (loaded from /app/pythonpath)."""

import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = os.environ["SUPERSET_DB_URI"]
# The warehouse is read through the read-only bi_reader role; never allow DML from SQL Lab.
PREVENT_UNSAFE_DB_CONNECTIONS = True
FEATURE_FLAGS = {"DASHBOARD_RBAC": True, "ALERT_REPORTS": False}
# Simple in-process cache; swap for Redis in production.
CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 300}
DATA_CACHE_CONFIG = CACHE_CONFIG
WTF_CSRF_ENABLED = True
TALISMAN_ENABLED = False  # served on plain http inside the compose network
ROW_LIMIT = 10000
