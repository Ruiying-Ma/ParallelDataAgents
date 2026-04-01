import os
from pathlib import Path
import yaml
from typing import Callable, TYPE_CHECKING, Annotated, TypedDict
import operator
from dotenv import load_dotenv
import json
import pickle
import traceback
import logging
from pydantic import BaseModel, Field
import shutil

from langchain.agents import create_agent
from langchain.agents.middleware import ModelRetryMiddleware, ModelCallLimitMiddleware, ToolRetryMiddleware, AgentMiddleware, ToolCallLimitMiddleware
from langchain.tools import tool, ToolRuntime
from langchain.agents.middleware.types import ResponseT, ContextT
from langchain.chat_models import init_chat_model
from langchain.messages import ToolMessage, HumanMessage, AIMessage, SystemMessage, AnyMessage
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from utils.agent_utils import(
    create_model,
    pretty_messages_repr,
    DataAgentContext,
    DataAgentState,
    DataAgentModelCallTimestampMiddleware,
    DataAgentToolArtifactMiddleware,
)
from utils.tool_utils import (
    get_timestamp,
    get_session_path,
    get_out_path
)
from utils.db_utils import (
    setup_db,
    cleanup_db
)
from tools.query_db import query_db
from tools.execute_python import execute_python



def get_master_config():
    return {"configurable": {"thread_id": "master_agent"}, "recursion_limit": 10000}


master_system_msg = """You are a data analysis agent. Your task is to answer the user's query using data from multiple databases. 

The databases may be of the following types: SQLite, DuckDB, PostgreSQL, or MongoDB.

You are provided with the name and the type of each database.

You can use the following tools to complete your task:
- ask_{db_name}_agent(query): The `ask_{db_name}_agent(query)` interface represents a collection of tools, each corresponding to a specific database named `{db_name}`. To answer the user's query, you can decompose it into smaller subqueries. For SQL databases (SQLite, DuckDB, PostgreSQL), each subquery must be a valid SQL query string. For MongoDB, each subquery must be a valid JSON string representing a MongoDB query, or an empty JSON `{}` to retrieve the database schema (i.e., a list of all collection names). For each subquery, call the appropriate ask_{db_name}_agent tool and pass the subquery as the `query` argument. Each subquery is handled by the sub-agent responsible for the corresponding database, which executes the query and returns both the answer and a brief description of that answer. Within a single message, you **must not** call the same sub-agent tool more than once. However, you may call different `ask_{db_name}_agent` tools within the same message, as long as each call targets a different database.
- execute_python(code): Executes a Python code excerpt with access to the results of previous tool calls. The code excerpt must assign the final result to a variable named `result_df`. `result_df` must be a pandas DataFrame. Only `result_df` will be captured as the tool result. Any other variables or print statements in this code excerpt will be ignored.

The results of tool calls are stored and available for later use:
- In messages, tool results may be truncated if they are very long.
- In `execute_python`, you can use the full result of a tool call (as well as the provided subquery answers) only by explicitly specifying its tool call ID in the code and accessing it through the `prev_result_dfs` dictionary. The keys of this dictionary are the tool call IDs specified in the code, and the values are the corresponding tool result as pandas DataFrames.

You **must** strictly follow these rules:
- Use tool calls to solve the task.
- Within a single message, you **must not** call the same sub-agent tool more than once.
- Do not output any plain-text message until you are ready to provide the final answer.
- Any plain-text message you produce will be treated as the final answer and immediately returned to the user. This will terminate your execution.
- Therefore, before producing the final answer, you may only produce tool calls.
- When you have obtained enough information to answer the user's query, output a single plain-text message containing the final answer."""
# - The user's query is guaranteed to be solvable with a non-null answer. You must continue trying until you can answer it, even if some subqueries or tool calls fail. If a sub-agent cannot answer a query, use its response to understand why and adjust your approach. Do not give up; use the feedback to find an alternative path to the solution."""

sub_system_msg = """You are a data analysis agent. Your task is to answer queries on a database.

The database can be one of the following types: SQLite, DuckDB, PostgreSQL, or MongoDB. The format of the queries depends on the database type. For SQL databases (SQLite, DuckDB, PostgreSQL), queries will be valid SQL query strings. For MongoDB, queries will be valid JSON strings, or empty JSON `{}` to retrieve the database schema (i.e., a list of all collection names).

You are provided with the name and the type of the database.

You can use the following tools to complete your task:
- query_db(db_name, query): Executes a query on the specified database. The format of `query` depends on the database type. For SQL databases (SQLite, DuckDB, PostgreSQL), `query` must be a valid SQL query string. For MongoDB, `query` must be a valid JSON string representing a MongoDB query, or an empty JSON `{}` to retrieve the database schema (i.e., a list of all collection names).
- execute_python(code): Executes a Python code excerpt with access to the results of previous tool calls. The code excerpt must assign the final result to a variable named `result_df`. `result_df` must be a pandas DataFrame. Only `result_df` will be captured as the tool result. Any other variables or print statements in this code excerpt will be ignored.

Use `execute_python` for data processing as needed.

Each tool is executed by the system when you call it with the appropriate tool name and arguments.
The results of tool calls are stored and available for later use:
- In messages, tool results may be truncated if they are very long.
- In `execute_python`, you can use the full result of a tool call only by explicitly specifying its tool call ID in the code and accessing it through the `prev_result_dfs` dictionary. The keys of this dictionary are the tool call IDs specified in the code, and the values are the corresponding tool result as pandas DataFrames.

You **must** strictly follow these rules:
- Use tool calls to solve the task.
- Output the final answer as a plain-text message that strictly follows the format specified below. The final answer must contain two fields:
    - `tool_call_id` (string): the tool call ID of the tool call whose result answers the user's query. This tool call must be made during the execution of this agent, and its result must be the final answer to the user's query. If the user's query cannot be answered, the tool call ID should instead correspond to the tool call in which you determine that the query cannot be answered during the execution.
    - `answer_description` (string): a brief natural-language description of the tool call result that is being returned as the final answer, explaining what information it contains and how it answers the user's query. If the user's query cannot be answered, the description should clearly explain why. The description must not exceed three sentences and must not include any tool call IDs.
- Do not output any plain-text message until you are ready to provide the final answer.
- Any plain-text message you produce will be treated as the final answer and immediately returned to the user. This will terminate your execution.
- Therefore, before producing the final answer, you may only produce tool calls.
- When you have obtained enough information to answer the user's query, output a single plain-text message in the required format.""" # instructions


class QueryResult(BaseModel): # for structured output of handle-subtask-agent
    """The final result of a query on a database."""
    tool_call_id: str = Field(description="The tool call ID of the tool call whose result answers the user's query.")
    answer_description: str = Field(description="A brief natural-language description of the tool call result that is being returned as the final answer.")


class CallRunLimitExceededError(Exception):
    """Custom exception raised when a sub-agent tool is called more than once in the same message."""
    pass

class SubagentCallRunLimitMiddleware(AgentMiddleware):
    async def aafter_model(self, state, runtime):
        if "messages" not in state:
            return None
        
        last_ai_msg = None
        for msg in reversed(state['messages']):
            if isinstance(msg, AIMessage):
                last_ai_msg = msg
                break
        if (last_ai_msg is None) or (not last_ai_msg.tool_calls):
            return None

        # logging.info(f"[{runtime.context['agent_id']}] {last_ai_msg.pretty_repr()}")
        
        tool_call_set = set()
        for tool_call in last_ai_msg.tool_calls:
            tool_name = tool_call['name']
            if tool_name in tool_call_set and tool_name.startswith("ask_") and tool_name.endswith("_agent"):
                raise CallRunLimitExceededError(f"Sub-agent tool {tool_name} called more than once in the same message, which is not allowed.")
            tool_call_set.add(tool_name)
        return None
    

def get_subagent_config(db_name: str):
    return {"configurable": {"thread_id": db_name}, "recursion_limit": 10000}
        

def create_subagents(chat_model, model_call_limit: int, db_config: dict):
    subagents = {}
    for db_name, db_info in db_config.items():
        subagents[db_name] = create_agent(
            model=chat_model,
            name=f"{db_name}_agent",
            tools=[query_db, execute_python],
            middleware=[
                ModelCallLimitMiddleware(thread_limit=model_call_limit, exit_behavior="error"),
                DataAgentModelCallTimestampMiddleware(),
                ModelRetryMiddleware(on_failure='error'),
                DataAgentToolArtifactMiddleware(),
                ToolRetryMiddleware(max_retries=0, on_failure='continue'),
            ],
            system_prompt=SystemMessage(content=sub_system_msg.strip() + "\n\n" + f"DATABASE: {db_name}({db_info['db_type']})"),
            state_schema=DataAgentState,
            context_schema=DataAgentContext,
            # checkpointer=True,
            checkpointer=InMemorySaver(),
            response_format=QueryResult,
        )
    return subagents

def create_tools(subagents: dict):
    tools = dict()

    def make_tool(db_name: str):
        call_subagent_description = f"Query the sub-agent responsible for the database named `{db_name}` with a SQL query (if it's a SQL database) or a JSON query (if it's a MongoDB database), and return the final answer along with a brief description of the result."
        call_subagent_schema = {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": f"""The `query` argument must refer exclusively to the database named `{db_name}`, without referencing or depending on any other databases.
- For SQL databases (PostgreSQL, SQLite, DuckDB), the query should be a valid SQL query string. 
- For PostgreSQL, unquoted table and column names are automatically converted to lowercase. If your table or column names contain uppercase or mixed-case letters, wrap them in double quotes (") to preserve the exact casing. 
- For MongoDB, the query should be a JSON string that includes the `collection` field to specify which collection to query, and optional `filter`, `projection`, and `limit` fields to specify the query parameters. To query the database schema, provide an empty JSON `{{}}` as the query, in which case the tool returns a list of all collection names in the database."""},
            },
            "required": ["query"],
        }

        @tool(
            f"ask_{db_name}_agent",
            description=call_subagent_description,
            args_schema=call_subagent_schema,
        )
        async def call_subagent_tool(query: str, runtime: ToolRuntime):
            subagent = subagents[db_name]
            final_state = await subagent.ainvoke(
                input=DataAgentState(messages=[HumanMessage(query.strip())]),
                context=DataAgentContext(db_config={db_name: runtime.context['db_config'][db_name]}, session_id=runtime.context['session_id'], agent_id=f"{db_name}_agent"),
                config=get_subagent_config(db_name),
            )
            final_answer: QueryResult = final_state['structured_response']
            orig_tool_call_id = final_answer.tool_call_id
            orig_tool_msg = None
            for msg in final_state['messages']:
                if isinstance(msg, ToolMessage) and msg.tool_call_id == orig_tool_call_id:
                    orig_tool_msg = msg
                    break
            if orig_tool_msg == None:
                raise RuntimeError(f"Subagent cannot answer the query: {final_answer.answer_description}")
            if orig_tool_msg.status != "success":
                raise RuntimeError(f"Subagent cannot answer the query: {final_answer.answer_description}")
            
            new_tool_msg_content = "\n".join(orig_tool_msg.content.strip().split("\n")[:-1]).strip() + "\n\n" + f"Answer description: {final_answer.answer_description}"
            orig_tool_result_path = get_out_path(runtime.context['session_id'], f"{db_name}_agent", orig_tool_call_id) # must exist for a successful tool call
            new_tool_call_id = runtime.tool_call_id
            new_tool_result_path = get_out_path(runtime.context['session_id'], runtime.context['agent_id'], new_tool_call_id)
            shutil.copy(orig_tool_result_path, new_tool_result_path)
            new_tool_msg = ToolMessage(content=new_tool_msg_content, tool_call_id=new_tool_call_id)
            return new_tool_msg

        return call_subagent_tool

    for db_name in subagents.keys():
        tools[db_name] = make_tool(db_name)

    return tools

async def run(model: str, per_model_call_limit: int, query_path: Path):
    db_config = setup_db(query_path.parent)
    query = json.load(open(query_path / "query.json", "r"))

    parsed_model_provider, parsed_model_name = [part.strip() for part in model.split("/", 1)]
    chat_model = create_model(parsed_model_name, parsed_model_provider)

    subagents = create_subagents(chat_model, per_model_call_limit, db_config)
    call_subagent_tools = create_tools(subagents)

    master_agent = create_agent(
        model=chat_model,
        name="master_agent",
        tools=[execute_python] + list(call_subagent_tools.values()),
        middleware=[
            ModelCallLimitMiddleware(thread_limit=per_model_call_limit, exit_behavior="error"),
            DataAgentModelCallTimestampMiddleware(),
            ModelRetryMiddleware(on_failure='error'),
            # ModelRetryMiddleware(retry_on=CallRunLimitExceededError, on_failure='continue', max_retries=0),
            SubagentCallRunLimitMiddleware(),
            DataAgentToolArtifactMiddleware(),
            ToolRetryMiddleware(max_retries=0, on_failure='continue'),
        ],
        system_prompt=SystemMessage(content=master_system_msg.strip()),
        state_schema=DataAgentState,
        context_schema=DataAgentContext,
        checkpointer=InMemorySaver(),
    )

    session_id = f"{Path(__file__).stem}/{model.split('/')[-1]}/{query_path.parent.name}/{query_path.stem}/{get_timestamp()}"

    final_answer = None
    start_ts = get_timestamp()
    try:
        final_state: DataAgentState = await master_agent.ainvoke(
            input=DataAgentState(messages=[HumanMessage(content=f"QUERY: {query.strip()}\n\nDATABASES: {', '.join([f'{name}({info['db_type']})' for name, info in db_config.items()])}")]),
            context=DataAgentContext(db_config=db_config, session_id=session_id, agent_id="master_agent"),
            config=get_master_config(),
        )
        end_ts = get_timestamp()
        
        final_answer = final_state['messages'][-1].content
        with open(get_session_path(session_id) / "final_answer.txt", "w") as f:
            f.write(final_answer)

        with open(get_session_path(session_id) / "master_agent_messages.txt", "w") as f:
            f.write(pretty_messages_repr(final_state['messages']))
            # f.write("\n\n".join([msg.pretty_repr() for msg in final_state['messages']]))

        for db_name, subagent in subagents.items():
            subagent_state = subagent.get_state(config=get_subagent_config(db_name))
            if subagent_state:
                if 'messages' in subagent_state.values:
                    subagent_messages = subagent_state.values['messages']
                    with open(get_session_path(session_id) / f"{db_name}_agent_messages.txt", "w") as f:
                        # f.write("\n\n".join([msg.pretty_repr() for msg in subagent_messages]))
                        f.write(pretty_messages_repr(subagent_messages))
        
    except Exception as e:
        end_ts = get_timestamp()
        error_msg = f"Agent execution error: {type(e).__name__}: {str(e)}\n{traceback.format_exc()}"
        logging.warning(f"Agent execution error: {type(e).__name__}: {str(e)}")
        with open(get_session_path(session_id) / "error.txt", "w") as f:
            f.write(error_msg)

        last_state = list(master_agent.get_state_history(config=get_master_config()))[0]
        messages = last_state.values['messages']
        with open(get_session_path(session_id) / "master_agent_messages.txt", "w") as f:
            # f.write("\n\n".join([msg.pretty_repr() for msg in messages]))
            f.write(pretty_messages_repr(messages))

        for db_name, subagent in subagents.items():
            subagent_state = subagent.get_state(config=get_subagent_config(db_name))
            if subagent_state:
                if 'messages' in subagent_state.values:
                    subagent_messages = subagent_state.values['messages']
                    with open(get_session_path(session_id) / f"{db_name}_agent_messages.txt", "w") as f:
                        # f.write("\n\n".join([msg.pretty_repr() for msg in subagent_messages]))
                        f.write(pretty_messages_repr(subagent_messages))
        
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
            with open(get_session_path(session_id) / "master_agent_checkpoints.pkl", "wb") as f:
                pickle.dump(list(master_agent.get_state_history(config=get_master_config())), f)
            
            for db_name, subagent in subagents.items():
                with open(get_session_path(session_id) / f"{db_name}_agent_checkpoints.pkl", "wb") as f:
                    pickle.dump(list(subagent.get_state_history(config=get_subagent_config(db_name))), f)

        except Exception as e:
            logging.warning(f"Error saving checkpoints: {type(e).__name__}: {str(e)}")

        try:
            graph_mermaid = master_agent.get_graph().draw_mermaid()
            with open(get_session_path(session_id) / "graph.mmd", "w") as f:
                f.write(graph_mermaid)
        except Exception as e:
            logging.warning(f"Error saving agent graph: {type(e).__name__}: {str(e)}")

        return final_answer



