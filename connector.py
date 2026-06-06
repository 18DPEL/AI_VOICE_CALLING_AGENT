from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker, Session
from config import DATABASE_URL
import logging

# Set up logging for the connector
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Global engine and session factory placeholders
_engine = None
_SessionFactory = None
_current_db_url = DATABASE_URL

def update_db_url(new_url: str):
    """
    Updates the database URL and resets the engine.
    This allows changing the DB from the UI without restarting the server.
    """
    global _current_db_url, _engine, _SessionFactory
    if new_url != _current_db_url:
        logger.info(f"Updating database URL to: {new_url}")
        _current_db_url = new_url
        _engine = None
        _SessionFactory = None

def get_db_engine():
    """
    Creates and returns a SQLAlchemy engine.
    Uses the current DB URL (which may have been updated from the UI).
    """
    global _engine, _current_db_url
    if _engine is None:
        try:
            _engine = create_engine(
                _current_db_url, 
                pool_pre_ping=True,
                pool_size=10,
                max_overflow=20
            )
            logger.info("Successfully created database engine.")
        except Exception as e:
            logger.error(f"Failed to create database engine: {e}")
            raise
    return _engine

def get_db_session() -> Session:
    """
    Creates and returns a new database session.
    """
    global _SessionFactory
    if _SessionFactory is None:
        engine = get_db_engine()
        _SessionFactory = sessionmaker(bind=engine, expire_on_commit=False)
    
    return _SessionFactory()

def check_db_connection() -> bool:
    """
    Performs a quick 'SELECT 1' to verify the database is reachable.
    Useful for health checks on startup.
    """
    try:
        engine = get_db_engine()
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
            logger.info("Database connection health check: PASSED")
            return True
    except Exception as e:
        logger.error(f"Database connection health check: FAILED. Error: {e}")
        return False

# Example of how a developer would use this in a modular way:
# session = get_db_session()
# try:
#     # do work
#     session.commit()
# finally:
#     session.close()
