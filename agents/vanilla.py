import os
from pathlib import Path
import yaml
from typing import Callable, TYPE_CHECKING, Annotated, TypedDict
import operator
from dotenv import load_dotenv
import json
import pickle
if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
import traceback
import logging

from langchain.agents import create_agent
from langchain.agents.middleware import wrap_tool_call, wrap_model_call, ModelRequest, ModelResponse, ModelRetryMiddleware, ModelCallLimitMiddleware, ToolRetryMiddleware, AgentMiddleware, AgentState 
from langchain.agents.middleware.types import ResponseT, ContextT
from langchain.chat_models import init_chat_model
from langchain.messages import ToolMessage, HumanMessage, AIMessage, SystemMessage, AnyMessage
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from utils.agent_utils import(
    create_model,
    DataAgentContext,
    DataAgentState,
    DataAgentModelCallTimestampMiddleware,
    DataAgentToolArtifactMiddleware,
    pretty_messages_repr
)
from utils.tool_utils import (
    get_timestamp,
    get_session_path
)
from utils.db_utils import (
    setup_db,
    cleanup_db
)

from tools.query_db import query_db
from tools.execute_python import execute_python


def get_vanilla_config():
    return {"configurable": {"thread_id": f"vanilla_agent"}, "recursion_limit": 10000}


system_msg = """You are a data analysis agent. Your task is to answer the user's query using data from multiple databases. 

The databases may be of the following types: SQLite, DuckDB, PostgreSQL, or MongoDB.

You are provided with the name and the type of each database.

You can solve the task using the following tools:
- query_db(db_name, query): Executes a query on the specified database. The format of `query` depends on the database type. For SQL databases (SQLite, DuckDB, PostgreSQL), `query` must be a valid SQL query string. For MongoDB, `query` must be a valid JSON string representing a MongoDB query, or an empty JSON `{}` to retrieve the database schema (i.e., a list of all collection names).
- execute_python(code): Executes a Python code excerpt with access to the results of previous tool calls. The code excerpt must assign the final result to a variable named `result_df`. `result_df` must be a pandas DataFrame. Only `result_df` will be captured as the tool result. Any other variables or print statements in this code excerpt will be ignored.

Use `execute_python` for data processing as needed.

Each tool is executed by the system when you call it with the appropriate tool name and arguments.
The results of tool calls are stored and available for later use:
- In messages, tool results may be truncated if they are very long.
- In `execute_python`, you can use the full result of a tool call only by explicitly specifying its tool call ID in the code and accessing it through the `prev_result_dfs` dictionary. The keys of this dictionary are the tool call IDs specified in the code, and the values are the corresponding tool result as pandas DataFrames.

You **must** strictly follow these rules:
- Use tool calls to solve the task.
- Do not output any plain-text message until you are ready to provide the final answer.
- Any plain-text message you produce will be treated as the final answer and immediately returned to the user. This will terminate your execution.
- Therefore, before producing the final answer, you may only produce tool calls.
- When you have obtained enough information to answer the user's query, output a single plain-text message containing the final answer."""


def create_vanilla_agent(chat_model, tools, model_call_limit, system_prompt, agent_name, checkpointer):
    return create_agent(
        model=chat_model,
        name=agent_name,
        tools=tools,
        middleware=[
            ModelCallLimitMiddleware(thread_limit=model_call_limit, exit_behavior="end"),
            DataAgentModelCallTimestampMiddleware(),
            ModelRetryMiddleware(),
            DataAgentToolArtifactMiddleware(),
            ToolRetryMiddleware(max_retries=0, on_failure='continue'),
        ],
        system_prompt=SystemMessage(content=system_prompt.strip()),
        state_schema=DataAgentState,
        context_schema=DataAgentContext,
        checkpointer=checkpointer,
    )


async def run(model: str, model_call_limit: int, query_path: Path):
    db_config = setup_db(query_path.parent)
    query = json.load(open(query_path / "query.json", "r"))

    parsed_model_provider, parsed_model_name = [part.strip() for part in model.split("/", 1)]
    chat_model = create_model(parsed_model_name, parsed_model_provider)

    vanilla_agent = create_vanilla_agent(
        chat_model=chat_model,
        tools=[query_db, execute_python],
        model_call_limit=model_call_limit,
        system_prompt=system_msg,
        agent_name="vanilla",
        checkpointer=InMemorySaver(),
    )
    
    session_id = f"{Path(__file__).stem}/{model.split('/')[-1]}/{query_path.parent.name}/{query_path.stem}/{get_timestamp()}"

    final_answer = None
    start_ts = get_timestamp()
    try: 
        final_state: DataAgentState = await vanilla_agent.ainvoke(
            input=DataAgentState(messages=[HumanMessage(content=f"QUERY: {query.strip()}\nDATABASES: {', '.join([f'{name}({info['db_type']})' for name, info in db_config.items()])}")]),
            context=DataAgentContext(db_config=db_config, session_id=session_id, agent_id="vanilla"),
            config=get_vanilla_config(),
        )
        end_ts = get_timestamp()

        final_answer = final_state['messages'][-1].content
        with open(get_session_path(session_id) / "final_answer.txt", "w") as f:
            f.write(final_answer)

        with open(get_session_path(session_id) / "messages.txt", "w") as f:
            f.write(pretty_messages_repr(final_state['messages']))
            # f.write("\n\n".join([msg.pretty_repr() for msg in final_state['messages']]))
        
    except Exception as e:
        end_ts = get_timestamp()
        error_msg = f"Agent execution error: {type(e).__name__}: {str(e)}\n{traceback.format_exc()}"
        logging.warning(f"Agent execution error: {type(e).__name__}: {str(e)}")
        with open(get_session_path(session_id) / "error.txt", "w") as f:
            f.write(error_msg)
        
        last_state = list(vanilla_agent.get_state_history(config=get_vanilla_config()))[0]
        messages = last_state.values['messages']
        with open(get_session_path(session_id) / "messages.txt", "w") as f:
            # f.write("\n\n".join([msg.pretty_repr() for msg in messages]))
            f.write(pretty_messages_repr(messages))
        
    finally:
        try: 
            with open(get_session_path(session_id) / "timestamps.txt", "w") as f:
                f.write(f"{start_ts}\n{end_ts}")
        except Exception as e:
            logging.warning(f"Error writing timestamps: {type(e).__name__}: {str(e)}")

        try:
            cleanup_db(db_config)
        except Exception as e:
            logging.warning(f"Error during database cleanup: {type(e).__name__}: {str(e)}")
        
        try:
            with open(get_session_path(session_id) / "checkpoints.pkl", "wb") as f:
                pickle.dump(list(vanilla_agent.get_state_history(config=get_vanilla_config())), f)
        except Exception as e:
            logging.warning(f"Error saving checkpoints: {type(e).__name__}: {str(e)}")

        return final_answer