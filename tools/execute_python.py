from pathlib import Path
import pandas as pd
import re

from langchain.tools import tool, ToolRuntime
from langgraph.types import Command
from langchain.messages import ToolMessage

from utils.tool_utils import get_out_path, get_agent_path
from utils.py_utils import arun_code


execute_python_schema = {
    "type": "object",
    "properties": {
        "code": {"type": "string", "description": """The Python code excerpt to execute, with optional access to results from previous tool calls.
- You can use the result of a previous tool call by specifying its result name in the code excerpt. For example, if you have a previous tool call with a result named `name_x`, you can access this result as a pandas DataFrame through the `prev_result_dfs` dictionary:
      prev_result_dfs['name_x']
- Do **not** return anything directly in this code excerpt. Instead, assign the final result to `result_df` (a pandas DataFrame) in this excerpt:
      result_df = <your DataFrame>
- Ensure `result_df` is always a pandas DataFrame. If there is no result in this excerpt, assign an empty DataFrame:
      result_df = pd.DataFrame()
- Only the `result_df` will be captured by this tool call and made accessible for subsequent tool calls or messages. Any other variables or print statements in this code excerpt will not be captured.
- You do **not** need to import pandas in this code excerpt. Pandas is already available in the execution environment, and you can access it directly using `pd`."""},
        "result_name": {"type": "string", "description": "The name of this tool result, which can be used to reference it in later tool calls."},
    },
        "required": ["code", "result_name"],
}

@tool(args_schema=execute_python_schema)
async def execute_python(code: str, result_name, runtime: ToolRuntime):
    """Execute a Python code excerpt with access to results from previous tool calls. The code excerpt must assign the final result to `result_df` (a pandas DataFrame)."""

    out_path = get_out_path(runtime.context['session_id'], runtime.context['agent_id'], result_name)
    # result_storage_path = out_path.parent
    # existing_result_names = [f.stem for f in result_storage_path.iterdir()]
    
    # prev_result_paths = {rname: get_out_path(runtime.context['session_id'], runtime.context['agent_id'], rname) for rname in existing_result_names}

    # extract referred result names from the code by looking for patterns like prev_result_dfs['result_name']
    pattern = r"prev_result_dfs\[['\"](.*?)['\"]\]"
    matches = re.findall(pattern, code)
    referred_result_names = list(set(matches))
    prev_result_paths = dict()
    for rname in referred_result_names:
        result_path = get_out_path(runtime.context['session_id'], runtime.context['agent_id'], rname)
        if not result_path.exists():
            raise RuntimeError(f"Referred result name `{rname}` does not exist. Please verify that the result name is correct. If it is correct, this may indicate that the sub-agent failed to produce this result in a previous tool call.")
        else:
            prev_result_paths[rname] = result_path

    result_content = await arun_code(code, prev_result_paths, out_path)

    return ToolMessage(content=result_content, tool_call_id=runtime.tool_call_id)
