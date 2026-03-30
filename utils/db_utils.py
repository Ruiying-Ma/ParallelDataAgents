from dotenv import load_dotenv
import os
import subprocess
from pathlib import Path
import json
import asyncio
import yaml
import logging

import sqlite3
import duckdb
from pymongo import MongoClient
import pandas as pd
import psycopg2.sql as sql
import sqlalchemy
import psycopg2

from utils.tool_utils import pretty_repr

load_dotenv()

PG_CLIENT = os.getenv("PG_CLIENT", "psql")
PG_USER = os.getenv("PG_USER", "postgres")
PG_PWD = os.getenv("PG_PWD", "")
PG_HOST = os.getenv("PG_HOST", "127.0.0.1")
PG_PORT = os.getenv("PG_PORT", "5432")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017/")


def _check_postgres_exist(db_path):
    conn = psycopg2.connect(
        dbname="postgres",
        user=PG_USER,
        password=PG_PWD,
        host=PG_HOST,
        port=PG_PORT,
    )
    conn.set_isolation_level(psycopg2.extensions.ISOLATION_LEVEL_AUTOCOMMIT)
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_database WHERE datname=%s;", (db_path,))
        exists = cur.fetchone() is not None
    conn.close()
    return exists
    

def _check_mongo_exist(db_path):
    with MongoClient(MONGO_URI) as mongo_client:
        dbs = mongo_client.list_database_names()
        return db_path in dbs


def _remove_postgres(db_path):
    logging.getLogger(__name__).debug(f"Removing postgres database '{db_path}'")
    conn = psycopg2.connect(
        dbname="postgres",
        user=PG_USER,
        password=PG_PWD,
        host=PG_HOST,
        port=PG_PORT,
    )
    conn.set_isolation_level(psycopg2.extensions.ISOLATION_LEVEL_AUTOCOMMIT)
    with conn.cursor() as cur:
        # Terminate all active connections to the target DB
        cur.execute("""SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname=%s AND pid <> pg_backend_pid();""", (db_path,))
        # Drop the database
        # cur.execute(f"DROP DATABASE {sql.Identifier(db_path)};")
        cur.execute(
            sql.SQL("DROP DATABASE {}").format(
                sql.Identifier(db_path)
            )
        )
    conn.close()
    


def _remove_mongo(db_path):
    logging.getLogger(__name__).debug(f"Removing MongoDB database '{db_path}'")
    with MongoClient(MONGO_URI) as mongo_client:
        if db_path in mongo_client.list_database_names():
            mongo_client.drop_database(db_path)
        

def _load_postgres(db_path, sql_path: Path):
    if _check_postgres_exist(db_path) == True:
        logging.getLogger(__name__).warning(f"Postgres database '{db_path}' already exists. Skip loading.")
        return
    
    logging.getLogger(__name__).debug(f"Loading postgres database '{db_path}'...")
    conn =  psycopg2.connect(
        dbname="postgres",
        user=PG_USER,
        password=PG_PWD,
        host=PG_HOST,
        port=PG_PORT,
    )
    conn.set_isolation_level(psycopg2.extensions.ISOLATION_LEVEL_AUTOCOMMIT)
    with conn.cursor() as cur:
        # Create the database
        # cur.execute(f"CREATE DATABASE {psycopg2.sql.Identifier(db_path)} WITH ENCODING = \'UTF8\' LC_COLLATE=\'C\' LC_CTYPE=\'C\' TEMPLATE=template0;")
        cur.execute(
            sql.SQL(
                "CREATE DATABASE {} WITH ENCODING='UTF8' LC_COLLATE='C' LC_CTYPE='C' TEMPLATE=template0"
            ).format(sql.Identifier(db_path))
        )
    conn.close()

    cmd = [
        PG_CLIENT,
        f"-h{PG_HOST}",
        f"-U{PG_USER}",
        "-d", db_path,
        "-f", str(sql_path.resolve()),
    ]
    env = os.environ.copy()
    env["PGPASSWORD"] = PG_PWD
    env["PGCLIENTENCODING"] = "UTF8"
    result = subprocess.run(cmd, check=True, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"PostgreSQL load error: {result.stderr}")

def _load_mongo(dump_path: Path, db_path: str):
    if _check_mongo_exist(db_path) == True:
        logging.getLogger(__name__).warning(f"Mongo database '{db_path}' already exists. Skip loading.")
        return
    logging.getLogger(__name__).debug(f"Loading mongo database '{db_path}'...")
    result = subprocess.run(
        ["mongorestore", f"--nsInclude={db_path}.*", str(dump_path.resolve())],
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    
    if result.returncode != 0:
        raise RuntimeError(f"MongoDB load error: {result.stderr}")
    

def setup_db(dataset_path: Path):
    """Set up databases based on the configuration in db_config.yaml. For SQLite and DuckDB, just check the existence of the database file. For PostgreSQL and MongoDB, create the database and load data if not exist.
    
    Return a dictionary with database name as key and a dictionary containing db_type and db_path as value."""
    
    dataset_path = dataset_path.resolve()
    with open(dataset_path / "db_config.yaml", "r") as f:
        raw_db_config = yaml.safe_load(f)['db_clients']
    db_config = dict()
    for db_name, db_info in raw_db_config.items():
        db_type = db_info['db_type']
        if db_type in ['sqlite', 'duckdb']:
            db_path = os.path.join(dataset_path, db_info['db_path'])
            assert os.path.exists(db_path), f"Database file does not exist: {db_path}"
        elif db_type == "postgres":
            db_path = db_info['db_name']
            sql_path = os.path.join(dataset_path, db_info['sql_file'])
            assert os.path.exists(sql_path), f"SQL file does not exist: {sql_path}"
            _load_postgres(db_path, Path(sql_path))
        elif db_type == "mongo":
            db_path = db_info['db_name']
            dump_path = os.path.join(dataset_path, db_info['dump_folder'])
            _load_mongo(Path(dump_path), db_path)
        else:
            raise ValueError(f"Unsupported database type: {db_type}")
    
        db_config[db_name] = {
            "db_type": db_type,
            "db_path": db_path
        }
    return db_config
            
    
def cleanup_db(db_config):
    """Clean up databases based on the configuration in db_config.yaml. For SQLite and DuckDB, just skip. For PostgreSQL and MongoDB, drop the database."""
    for db_name, db_info in db_config.items():
        db_type = db_info['db_type']
        if db_type == "postgres":
            _remove_postgres(db_info['db_path'])
        elif db_type == "mongo":
            _remove_mongo(db_info['db_path'])

    

def run_sqlite(db_path, query):
    """
    db_path: physical path to sqlite file
    query: SQL query string
    """
    uri = f"file:{db_path}?mode=ro"
    with sqlite3.connect(uri, uri=True) as conn:
        result_df = pd.read_sql_query(query, conn)
    return result_df

def run_duckdb(db_path, query):
    """
    db_path: physical path to duckdb file
    query: SQL query string
    """
    with duckdb.connect(database=str(db_path), read_only=True) as conn: # duckdb files are mounted as read-only mode, so set read_only=True
        result_df = conn.execute(query).fetchdf()
    return result_df

def run_postgres(db_path, query):
    """
    db_path: physical database name
    query: SQL query string
    """
    uri = (
        f"postgresql+psycopg2://{PG_USER}:{PG_PWD}"
        f"@{PG_HOST}:{PG_PORT}/{db_path}"
        "?options=-c default_transaction_read_only=on"
    )

    with sqlalchemy.create_engine(uri).connect() as conn:
        result_df = pd.read_sql(sqlalchemy.text(query), conn)

    return result_df


def run_mongo(db_path, query):
    """
    db_path: physical database name
    query: a dictionary with collection, filter, projection, limit
    """
    if (query == None) or ('collection' not in query) or (query['collection'] is None):
        with MongoClient(MONGO_URI) as mongo_client:
            collection_names = mongo_client[db_path].list_collection_names()
            return pd.DataFrame(collection_names, columns=["collection_name"])

    collection = query['collection']
    projection = query.get('projection', None)
    filter = query.get('filter', {})
    limit = query.get('limit', None)

    with MongoClient(MONGO_URI) as mongo_client:
        db = mongo_client[db_path]
        cursor = db[collection].find(filter, projection)
        if limit is not None:
            cursor = cursor.limit(limit)
        result = list(cursor)
    
    if not result:
        result_df = pd.DataFrame()
    else:
        result_df = pd.DataFrame(result)
        if '_id' in result_df.columns:
            result_df['_id'] = result_df['_id'].astype(str)

    return result_df



def run_query(db_type, db_path, query, out_path):
    try:
        if db_type == "mongo":
            query = json.loads(query)
    except Exception as e:
        raise RuntimeError(f"Error parsing query for MongoDB: {type(e).__name__}: {str(e)}")
    
    query_db_func = None
    if db_type == "sqlite":
        query_db_func = run_sqlite
    elif db_type == "duckdb":
        query_db_func = run_duckdb
    elif db_type == "postgres":
        query_db_func = run_postgres
    elif db_type == "mongo":
        query_db_func = run_mongo
    if query_db_func is None:
        raise ValueError(f"Unknown database type: {db_type}")

    try:
        result_df = query_db_func(db_path, query)
    except Exception as e:
        raise RuntimeError(f"Error executing query in {db_type}: {type(e).__name__}: {str(e)}")
    
    try:
        result_df.to_parquet(out_path, index=False)
    except Exception as e:
        raise RuntimeError(f"Error saving query result to Parquet: {type(e).__name__}: {str(e)}")
    
    return pretty_repr(result_df, use_header=True)
    


   
async def arun_query(db_type, db_path, query, out_path):
    return await asyncio.to_thread(run_query, db_type, db_path, query, out_path)