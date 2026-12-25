import os
from pathlib import Path

import psycopg


def connect():
    password = Path(os.getenv("DB_PASSWORD_FILE", "/auth/password")).read_text().strip()
    return psycopg.connect(
        host=os.getenv("DB_HOST", "postgres"), dbname="sensors", user="postgres",
        password=password, connect_timeout=10, autocommit=True,
    )
