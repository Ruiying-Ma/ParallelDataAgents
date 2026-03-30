import pandas as pd
import io
import contextlib
import asyncio

from utils.tool_utils import pretty_repr

def run_code(code: str, prev_result_paths: dict, out_path):
    """
    Execute python code that must produce a pandas dataframe named `result_df`.
    prev_result_dfs: dict[str, pd.DataFrame]
    """
    prev_result_dfs = dict()
    for tc_id, p in prev_result_paths.items():
        try:
            prev_result_dfs[tc_id] = pd.read_parquet(p)
        except Exception as e:
            raise RuntimeError(f"Error loading the result of tool call ID {tc_id}")

    exec_env = {
        "__builtins__": __builtins__,
        "pd": pd,
        "prev_result_dfs": prev_result_dfs
    }

    stdout_buffer = io.StringIO()

    try:
        with contextlib.redirect_stdout(stdout_buffer): # hides print statements in the executed code
            exec(code, exec_env, exec_env)

        if "result_df" not in exec_env:
            raise ValueError("Could not find variable `result_df` in executed code.")

        result_df = exec_env["result_df"]

        if not isinstance(result_df, pd.DataFrame):
            raise ValueError("`result_df` must be a pandas DataFrame.")
    except Exception as e:
        raise RuntimeError(f"Error executing code: {type(e).__name__}: {str(e)}")
    
    try:
        result_df.to_parquet(out_path, index=False)
    except Exception as e:
        raise RuntimeError(f"Error saving python result to Parquet: {type(e).__name__}: {str(e)}")
    
    return pretty_repr(result_df, use_header=True)
    
async def arun_code(code, prev_result_paths, out_path):
    return await asyncio.to_thread(run_code, code, prev_result_paths, out_path)
