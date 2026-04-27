import pandas as pd
import numpy as np
from datetime import datetime, date
from enum import Enum
import sys
from pprint import pformat
from pathlib import Path
import os
import re




def serialize(obj):
    """Recursively convert objects into JSON-serializable structures."""
    try:
        # --- Pandas ---
        if isinstance(obj, pd.DataFrame):
            return [serialize(row) for row in obj.to_dict(orient='records')]
        if isinstance(obj, pd.Series):
            return serialize(obj.to_dict())
        # --- Numpy ---
        if isinstance(obj, (np.integer, )):
            return int(obj)
        if isinstance(obj, (np.floating, )):
            return float(obj)
        if isinstance(obj, (np.ndarray, )):
            return serialize(obj.tolist())
        if isinstance(obj, (np.datetime64, )):
            return str(pd.to_datetime(obj))
        # --- Datetime / Date ---
        if isinstance(obj, (datetime, date)):
            return obj.isoformat()
        # --- Collections ---
        if isinstance(obj, dict):
            return {serialize(k): serialize(v) for k, v in obj.items()}
        if isinstance(obj, list):
            return [serialize(v) for v in obj]
        if isinstance(obj, tuple):
            return tuple(serialize(v) for v in obj)
        if isinstance(obj, set):
            return {serialize(v) for v in obj}
        # --- Enum ---
        if isinstance(obj, Enum):
            return obj.value
        # --- SQLAlchemy row object ---
        if hasattr(obj, "_asdict"):  # RowMapping or row tuple
            return serialize(obj._asdict())
        if hasattr(obj, "__dict__") and not isinstance(obj, type):
            # Avoid serializing class definitions or modules
            return serialize(vars(obj))
        # --- Fallback: try to convert unknown object ---
        return str(obj)
    except Exception:
        try:
            return repr(obj)
        except Exception:
            return "<Unserializable object>"
        

def pretty_repr(result_df: pd.DataFrame, use_header: bool, row_thresh=1000, car_thresh=10000):
    row_thresh = row_thresh
    truncate_rows = (len(result_df) > row_thresh)
    df = result_df.head(row_thresh) if truncate_rows else result_df

    if use_header:
        result = serialize(df)
    else:
        result = serialize(df.to_numpy())
    
    char_thresh = car_thresh
    pretty_result = pformat(result, width=120, compact=True).strip()
    if (len(pretty_result) > char_thresh) or (truncate_rows == True):
        pretty_result = pretty_result[:char_thresh].strip() + "\n... (truncated)"

    return pretty_result.strip() + "\n"
    



def pretty_print(result_df: pd.DataFrame, use_header: bool, row_thresh=1000, car_thresh=10000):
    print(pretty_repr(result_df, use_header, row_thresh=row_thresh, car_thresh=car_thresh), file=sys.stdout, flush=True)


def _get_root_path():
    return Path(__file__).parent.parent.resolve() / "results"

def get_session_path(session_id: str):
    session_path = _get_root_path() / session_id
    os.makedirs(session_path, exist_ok=True)
    return session_path

def get_agent_path(session_id: str, agent_id: str):
    agent_path = get_session_path(session_id) / agent_id
    os.makedirs(agent_path, exist_ok=True)
    return agent_path

def get_out_path(session_id, agent_id, result_name):
    agent_path = get_agent_path(session_id, agent_id)
    out_path = agent_path / f"{to_filename(result_name)}.parquet"
    os.makedirs(out_path.parent, exist_ok=True)
    return out_path

def get_timestamp():
    """Return: yyyy-mm-dd__hh-mm-ss"""
    return datetime.now().strftime("%Y-%m-%d__%H-%M-%S")

def to_filename(s: str, max_length: int = 255) -> str:
    WINDOWS_RESERVED = {
        "CON", "PRN", "AUX", "NUL",
        *(f"COM{i}" for i in range(1, 10)),
        *(f"LPT{i}" for i in range(1, 10)),
    }
    # Remove invalid characters
    s = re.sub(r'[<>:"/\\|?*\x00-\x1F]', '', s)
    
    # Normalize whitespace
    s = re.sub(r'\s+', '_', s.strip())
    
    # Avoid reserved names (Windows)
    if s.upper() in WINDOWS_RESERVED:
        s = f"_{s}"
    
    # Trim length
    return s[:max_length] or "untitled"

def get_agent_name(db_name: str):
    return f"{db_name}_agent"

def format_result_df_name(agent_name, file_path):
    return f"{agent_name.replace('_agent', '')}_{file_path.stem}"

def get_map_result_dfs_paths(db_config, session_id):
    agent_list = ["master_agent"] + [get_agent_name(db_name) for db_name in db_config.keys()]
    map_result_dfs_paths = dict() # {result_df_name: result_df_path, ...}
    for agent_name in agent_list:
        agent_path = get_agent_path(session_id, agent_name)
        if agent_path.exists():
            for file in agent_path.iterdir():
                if file.is_file() and file.name.endswith(".parquet"):
                    result_df_name = format_result_df_name(agent_name, file)
                    map_result_dfs_paths[result_df_name] = file
    return map_result_dfs_paths