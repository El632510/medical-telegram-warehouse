"""
api/database.py

Database connection and session management for the Analytical API.

Uses synchronous SQLAlchemy + psycopg2 (not asyncpg) deliberately:
on Windows, mixing asyncio-based DB drivers with Dagster's own event
loop later in Task 5 is a known source of pain. Sync engine + FastAPI's
threadpool-backed `def` endpoints sidesteps that entirely.
"""

import os
from urllib.parse import quote_plus
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker, Session
from dotenv import load_dotenv

load_dotenv()

# --- Connection settings -------------------------------------------------
DB_USER     = os.getenv("POSTGRES_USER",     "postgres")
DB_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres")
DB_HOST     = os.getenv("POSTGRES_HOST",     "localhost")
DB_PORT     = os.getenv("POSTGRES_PORT",     "5432")
DB_NAME     = os.getenv("POSTGRES_DB",       "medical_warehouse")

# quote_plus encodes special characters in credentials (@, :, /, # etc.)
# Without this, a password like "Eleni@123" gets misparsed as part of the
# host, producing: could not translate host name "123@localhost"
DATABASE_URL = (
    f"postgresql+psycopg2://{quote_plus(DB_USER)}:{quote_plus(DB_PASSWORD)}"
    f"@{DB_HOST}:{DB_PORT}/{DB_NAME}"
)

# pool_pre_ping avoids "server closed the connection unexpectedly" errors
# after idle periods -- common with local Postgres / Docker on Windows.
engine = create_engine(DATABASE_URL, pool_pre_ping=True, future=True)

SessionLocal = sessionmaker(
    autocommit=False, autoflush=False, bind=engine, future=True
)


def get_db() -> Session:
    """
    FastAPI dependency that yields a scoped DB session per request
    and guarantees it is closed afterwards, even on error.

    Usage in an endpoint:
        def endpoint(db: Session = Depends(get_db)):
            ...
    """
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
