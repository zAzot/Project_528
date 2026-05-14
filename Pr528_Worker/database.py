import os
import json
import asyncio
from psycopg2 import pool
from helpers import logger, config
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession, async_sessionmaker
from sqlalchemy.orm import declarative_base

def get_postgres_url(async_driver=False):
    user = config.get('POSTGRES_USER')
    password = config.get('POSTGRES_PASSWORD')
    host = config.get('POSTGRES_HOST')
    port = config.get('POSTGRES_PORT')
    dbname = config.get('POSTGRES_DATABASE')
    if async_driver:
        return f"postgresql+asyncpg://{user}:{password}@{host}:{port}/{dbname}"
    return f"postgresql://{user}:{password}@{host}:{port}/{dbname}"

_connection_pool = None

def get_conn_params():
    return {
        "host": config.get('POSTGRES_HOST'),
        "database": config.get('POSTGRES_DATABASE'),
        "user": config.get('POSTGRES_USER'),
        "password": config.get('POSTGRES_PASSWORD'),
        "port": str(config.get('POSTGRES_PORT'))
    }

def get_connection_pool():
    global _connection_pool
    if _connection_pool is None:
        _connection_pool = pool.ThreadedConnectionPool(10, 100, **get_conn_params())
    return _connection_pool

async def a_getconn():
    return await asyncio.to_thread(get_connection_pool().getconn)

async def a_putconn(conn):
    if conn:
        await asyncio.to_thread(get_connection_pool().putconn, conn)

async_engine = None
AsyncSessionLocal = None
Base = declarative_base()

async def init_async_db():
    global async_engine, AsyncSessionLocal
    async_db_url = get_postgres_url(async_driver=True)
    async_engine = create_async_engine(async_db_url, pool_size=10, max_overflow=20, pool_pre_ping=True, echo=False)
    AsyncSessionLocal = async_sessionmaker(async_engine, class_=AsyncSession, expire_on_commit=False)

async def get_async_db():
    async with AsyncSessionLocal() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()

class PostgreSQLDB:
    def __init__(self, conn):
        self.conn = conn

    def setup_tables(self):
        cursor = self.conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS Hospitals (
                id SERIAL PRIMARY KEY, 
                name VARCHAR UNIQUE, 
                address VARCHAR, 
                metadata JSONB
            );
        """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS Accounts (
                id SERIAL PRIMARY KEY, 
                username VARCHAR UNIQUE, 
                email VARCHAR UNIQUE, 
                password_hash VARCHAR, 
                role VARCHAR, 
                hospital_id INT REFERENCES Hospitals(id) ON DELETE SET NULL,
                position VARCHAR,
                hired_at VARCHAR,
                fired_at VARCHAR,
                created_at VARCHAR
            );
        """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS patients (
                id SERIAL PRIMARY KEY, 
                account_id INT REFERENCES Accounts(id) ON DELETE CASCADE, 
                medical_history JSONB DEFAULT '[]'
            );
        """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS salt_table (
                id SERIAL PRIMARY KEY, 
                salt BYTEA
            );
        """)
        self.conn.commit()
        cursor.close()
        logger.log("Перевірка та ініціалізація базових таблиць завершена.", "INFO")