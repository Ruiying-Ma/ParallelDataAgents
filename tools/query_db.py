from pathlib import Path

import pandas as pd

from langchain.tools import tool, ToolRuntime
from langgraph.types import Command
from langchain.messages import ToolMessage

from utils.tool_utils import get_out_path
from utils.db_utils import arun_query


query_db_schema = {
    "type": "object",
    "properties": {
        "db_name": {"type": "string", "description": "The name of the database you want to query."},
        "query": {"type": "string", "description": """The query to execute.
- For SQL databases (PostgreSQL, SQLite, DuckDB), the query should be a valid SQL query string. 
- For PostgreSQL, unquoted table and column names are automatically converted to lowercase. If your table or column names contain uppercase or mixed-case letters, wrap them in double quotes (") to preserve the exact casing. 
- For MongoDB, the query should be a JSON string that includes the `collection` field to specify which collection to query, and optional `filter`, `projection`, and `limit` fields to specify the query parameters. To query the database schema, provide an empty JSON `{}` as the query, in which case the tool returns a list of all collection names in the database."""},
        "result_name": {"type": "string", "description": "The name of the tool result, which will be used to refer to this result in later tool calls. The name should reflect the content of the result to facilitate easier reference in later tool calls."},
    },
    "required": ["db_name", "query", "result_name"],
}

@tool(args_schema=query_db_schema)
async def query_db(db_name: str, query: str, result_name: str, runtime: ToolRuntime):
    """Given the name of a database and a query, execute the query on the specified database and return the result as a pandas DataFrame. The result will be stored with the specified `result_name`, which can be referred to in later tool calls.
    """
    if db_name not in runtime.context['db_config']:
        raise RuntimeError(f"Unknown database: {db_name}.")
    db_type = runtime.context['db_config'][db_name]['db_type']
    db_path = runtime.context['db_config'][db_name]['db_path']
    out_path = get_out_path(runtime.context['session_id'], runtime.context['agent_id'], result_name)
    result_content = await arun_query(db_type, db_path, query, out_path)
    return ToolMessage(content=result_content, tool_call_id=runtime.tool_call_id)

    # return Command(
    #     update={
    #         "messages": [ToolMessage(content=result_content, tool_call_id=runtime.tool_call_id)],
    #     }
    # )

