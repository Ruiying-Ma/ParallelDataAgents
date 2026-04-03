"""
Diff from v1.1:
- Remove the requirement of persisting result_dfs defined by master agent; Instead, provide a `list_result_dfs` tool to master agent to list all available result_dfs produced by subagents and inspect them as needed.
"""

import os
from pathlib import Path
import yaml
from typing import Callable, TYPE_CHECKING, Annotated, TypedDict, Dict, Any
import operator
from dotenv import load_dotenv
import json
import pickle
import traceback
import logging
from pydantic import BaseModel, Field
import shutil
import pprint

from langchain.agents import create_agent, AgentState
from langchain.agents.middleware import ModelRetryMiddleware, ModelCallLimitMiddleware, ToolRetryMiddleware, AgentMiddleware, ToolCallLimitMiddleware
from langchain.tools import tool, ToolRuntime
from langchain.agents.middleware.types import ResponseT, ContextT
from langchain.chat_models import init_chat_model
from langchain.messages import ToolMessage, HumanMessage, AIMessage, SystemMessage, AnyMessage
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from utils.agent_utils import(
    DataAgentState,
    create_model,
    pretty_messages_repr,
    DataAgentContext,
    DataAgentModelCallTimestampMiddleware,
    DataAgentToolArtifactMiddleware,
)
from utils.tool_utils import (
    get_timestamp,
    get_session_path,
    get_out_path,
    get_agent_path
)
from utils.db_utils import (
    setup_db,
    cleanup_db
)
from tools.query_db import query_db
from tools.execute_python import execute_python
from agents.vanilla import create_vanilla_agent


master_system_msg = """You are a master data analysis agent that can delegate work to database-specific sub-agents.

You will be given:
1) A natural-language user QUERY that may require consulting one or more databases.
2) A DATABASES line listing available databases and their types.

Your job is to use tool calls to answer the QUERY.

================================================================================
DATABASES
================================================================================
- You will be told the names and types of the available databases in the form:
    DATABASES: db_name1(type1), db_name2(type2), ...
- Supported database types: SQLite, DuckDB, PostgreSQL, MongoDB.
- Each database has a dedicated sub-agent. You can query a sub-agent using the name of its corresponding database.

================================================================================
TOOLS
================================================================================
You may use the following tools:
1) query_subagent(db_name, query, result_schema): query the sub-agent responsible for the database `db_name` by providing a natural-language `query`, along with a `result_schema` that explicitly specifies all required result DataFrames. You need to define in `result_schema` the exact results you want the sub-agent to produce and persist when answering the `query`, so that you can reference them by name in subsequent `execute_python` calls to compute the final answer. The sub-agent will produce and persist the required results, answer the `query`, and describe the content of each produced required result. If the sub-agent cannot produce a required result, it will explain why in its final response.
2) execute_python(code, result_name): executes Python `code` with access to previously stored tool results and persists the result as a DataFrame under name `result_name`.

Query rules for `query_subagent`:
- When querying a sub-agent using `query_subagent`, any tables, columns, or data from the underlying database that you reference MUST be accurate. Your query (including `query` and `result_schema`) should be grounded in the the database schema (e.g., table and column names, their enforced data types and structures), as well as in the actual data stored in the database (e.g., values and their representations or formats).
- If you need to reference certain tables, columns, or data from the underlying database but are unsure about them, you may first query the sub-agent to inspect the database.
- You only need to ensure correctness for the tables, columns, and data from the underlying database that you explicitly reference. For any database elements you do NOT reference, you do NOT need to ensure their correctness.

Design rules for `result_schema` in `query_subagent`:
- If you want to persist specific results from the sub-agent when it answers the `query`, and reference these results in later `execute_python` calls to compute the final answer, you MUST explicitly specify these results in the `result_schema` argument of `query_subagent`. For each result, define a `required_result_name` and its corresponding `required_result_definition`, including column names, data types, and a clear natural-language description of what the result represents.
- DO NOT merge multiple logically distinct required results into a single result. Instead, define each logically distinct required result as a separate DataFrame and include multiple required results in the `result_schema` to represent them. This ensures the sub-agent does not need to perform extra work to merge the logically distinct results into one DataFrame, and allows you to reference each required result individually in later `execute_python` calls.
- The description in each `required_result_definition` should briefly explain what the result contains or represents (e.g., expected values or content), rather than describing the schema. Since the schema is already defined in the `columns` field, the description should focus on the content of the result, not its structure.

Naming rules for result names in the `result_schema` argument of `query_subagent` and the `result_name` argument of `execute_python`:
- You MUST use unique names for the required results in the `result_schema` passed to a single `query_subagent`.
- You MAY overwrite a previously stored tool result by reusing the same result name.
    - Important: only the latest tool result stored under a given `result_name` is accessible.
- If you want to keep a previously stored tool result, you MUST ensure that all subsequent tool calls use different result names for their results.

Tool results and their accessibility:
- Large tool results may be truncated in messages, but the full results are always stored and accessible for later use by explicitly referencing their result names in later tool calls. For example, if you store a tool result under the name `name_x`, you can access this result as a pandas DataFrame in subsequent `execute_python` tool calls through the `prev_result_dfs` dictionary:
    prev_result_dfs['name_x']

================================================================================
CRITICAL EXECUTION RULES (do not violate)
================================================================================
- You MUST use tool calls to do the work.
- Do NOT output any plain-text message until you are ready to finish.
    - Any plain-text you output will be treated as the final answer and will stop execution.
    - Before the final answer, you may only produce tool calls.
- You MUST first query all relevant sub-agents **in parallel** to obtain information from the databases. You MUST NOT use the response from one sub-agent to construct or refine queries for another, and you MUST NOT issue queries sequentially or with dependencies between them. After all sub-agent responses have been received, you MUST use `execute_python` to compute the final answer based on the collected information.
- The user's QUERY is guaranteed to be solvable with a non-null answer. 
    - You MUST make a serious attempt to solve the QUERY and obtain the correct answer, even if some tool calls fail. 
    - If a tool call fails, or a sub-agent fails to answer a query or produce a required result, you should use the error message and any available information to understand why it failed and adjust your approach accordingly. 
    - Do not give up easily; persist in trying to solve the QUERY using the tools at your disposal, learning from any failures along the way.
- You MUST immediately return a final answer once you have obtained enough information to answer the QUERY. You MUST NOT continue making tool calls after you have obtained enough information to answer the QUERY.

When you have obtained enough information, output exactly one final plain-text message that answers the QUERY."""

sub_system_msg = """You are a data analysis sub-agent.

You will be given:
1) The name and type of the database you are responsible for.
2) A natural-language QUERY about exactly the database you are responsible for.
3) A RESULT SCHEMA that defines the required results you need to produce to answer the QUERY.

Your job is to use tool calls to produce all required results defined in the RESULT SCHEMA. When you are finished, you must return exactly one final plain-text message that:
- Answers the QUERY, and
- Describes the contents of each required result you produced.

================================================================================
RESULT SCHEMA
================================================================================
- The RESULT SCHEMA is a mapping: {required_result_name -> required_result_definition}.
- Each required_result_definition describes a required DataFrame with:
    - columns: {column_name -> data_type} (e.g., int, float, string, datetime)
    - description: what the result, represented as a DataFrame, means in natural language.
- The RESULT SCHEMA may request multiple required results. You must materialize EVERY required result as a separate DataFrame that conforms to its required_result_definition.

Terminology used below:
- required_result_name: a key from the RESULT SCHEMA (must correspond to a required final DataFrame).
- intermediate_result_name: any result_name that is NOT a key in the RESULT SCHEMA (used only for your internal intermediate steps).

================================================================================
DATABASE
================================================================================
- You will be told the database name and the database type.
- Supported database types: SQLite, DuckDB, PostgreSQL, MongoDB.

================================================================================
TOOLS
================================================================================
You may use the following tools:
1) query_db(db_name, query, result_name): executes `query` on the specified database `db_name` and persists the result as a DataFrame under name `result_name`.
2) execute_python(code, result_name): executes Python `code` with access to previously stored DataFrames and persists the result as a DataFrame under name `result_name`.

For BOTH tools, `result_name` is the storage handle under which the returned tool result is persisted. Persisted tool results can be referenced in later `execute_python` calls via the `prev_result_dfs` dictionary.

Rules for choosing `result_name`:
- To produce a required result from the RESULT SCHEMA:
    - You MUST use the exact corresponding required_result_name as `result_name`.
- To produce an intermediate tool result for your own reasoning (not required by the RESULT SCHEMA):
    - You MUST use an intermediate_result_name that is not present in the RESULT SCHEMA.
- You MAY overwrite a previously stored tool result by reusing the same `result_name`.
    - For example, if you previously stored a tool result under a required_result_name defined in the RESULT SCHEMA, and later determines that the tool result is incorrect, you can reuse the same required_result_name to overwrite the previous incorrect result with the new, correct result.
    - Important: only the latest tool result stored under a given `result_name` is accessible.
- If you want to keep a previously stored tool result, you MUST ensure that all subsequent tool calls that produce new results use different `result_name`s.

Schema conformance:
- `query_db` returns whatever schema the database query produces; it may not match the required schema.
- Therefore, if you are unsure whether a `query_db` result conforms to a required_result_definition, you should:
    1) Store the raw query result under an intermediate_result_name, then
    2) Use `execute_python` to validate/transform it into the required schema, and
    3) Store the transformed DataFrame under the exact required_result_name.

Tool results and their accessibility:
- Large tool results may be truncated in messages, but the full results are always stored and accessible for later use by explicitly referencing their result names in later tool calls. For example, if you store a tool result under the name `name_x`, you can access this result as a pandas DataFrame in subsequent `execute_python` tool calls through the `prev_result_dfs` dictionary:
    prev_result_dfs['name_x']

================================================================================
CRITICAL EXECUTION RULES (do not violate)
================================================================================
- You MUST use tool calls to do the work.
- Do NOT output any plain-text message until you are ready to finish.
    - Any plain-text you output will be treated as the final answer and will stop execution.
    - Before the final answer, you may only produce tool calls.
- If a required result cannot be obtained:
    - Do NOT store any DataFrame under that required_result_name.
    - In the final answer, clearly explain why it could not be obtained.
- Do not give up easily: make a serious attempt to obtain every required result.
- If the QUERY cannot be answered using the database contents/schema, still return a final answer explaining why.

================================================================================
FINAL ANSWER
================================================================================
When you have obtained enough information, output exactly one final plain-text message containing:
1) The answer to the QUERY, and
2) A description of each produced required result (by required_result_name).

In the description of each produced required result, explain what the result contains (e.g., the values or content), rather than describing the schema. Since the schema is already defined in the RESULT SCHEMA, the description should focus on the content of the result, not its structure."""

SUBAGENTS = dict()

def get_agent_config(agent_name: str, has_mem: bool):
    if has_mem:
        return {"configurable": {"thread_id": agent_name}, "recursion_limit": 10000}
    else:
        return {"recursion_limit": 10000}

def get_agent_name(db_name: str):
    return f"{db_name}_agent"

def create_subagents(chat_model, model_call_limit: int, db_config: dict):
    """Create a specialized sub-agent for each database and store them in the global SUBAGENTS dictionary."""
    for db_name, db_info in db_config.items():
        subagent_name = get_agent_name(db_name)
        SUBAGENTS[subagent_name] = create_vanilla_agent(
            chat_model=chat_model,
            tools=[query_db, execute_python],
            model_call_limit=model_call_limit,
            system_prompt=sub_system_msg.strip() + "\n\n" + f"You have access to the following DATABASE: {db_name}({db_info['db_type']}).",
            agent_name=subagent_name,
            checkpointer=None, # stateful subagents are implemented by our custom implementation, so we don't use the built-in checkpointer
        )

query_subagent_schema = {
    "type": "object",
    "properties": {
        "db_name": {
            "type": "string",
            "description": "The name of the database to query.",
        },
        "query": {
            "type": "string",
            "description": "The natural-language query to delegate to the sub-agent of the database specified by `db_name`. You do not need to specify the schemas of the result schema in this argument, as it should be defined in the `result_schema` argument.",
        },
        "result_schema": {
            "type": "string",
            "description": (
                "A JSON string encoding a mapping {required_result_name -> required_result_definition}, where:\n"
                "- `required_result_name` is the name of a required result that the sub-agent must produce and persist as a DataFrame to answer the query. You can reference this required result in later `execute_python` calls using this exact name.\n"
                "- `required_result_definition` is a mapping that defines the required result with two fields:\n"
                "(1) `columns`: a mapping {column_name -> data_type}, where data_type is a string describing the type of the column (e.g., int, float, string, datetime); and "
                "(2) `description`: a brief natural-language description of what the result contains/represents (describe the values/content expected, not the schema).\n\n"
            ),
        },
    },
    "required": ["db_name", "query", "result_schema"],
}


class SubagentInvocSnapshot(AgentMiddleware):
    async def abefore_model(self, state, runtime):
        # update the latest invoc timestampe of each subagent
        last_invoc_ts_by_agent = dict() # {agent_name: last_invoc_ts, ...}
        for agent_name, invoc_ts, msg_list in state['subagents_states']:
            if agent_name not in last_invoc_ts_by_agent:
                last_invoc_ts_by_agent[agent_name] = invoc_ts
            else:
                if invoc_ts > last_invoc_ts_by_agent[agent_name]:
                    last_invoc_ts_by_agent[agent_name] = invoc_ts
        return {
            "subagents_latest_invocs": last_invoc_ts_by_agent
        }
        

class MasterAgentState(AgentState):
    subagents_states: Annotated[list, operator.add] # [..., [agent_name, invoc_ts, [messages]], ...]
    subagents_latest_invocs: dict # {agent_name: latest_invoc_ts, ...}


@tool(args_schema=query_subagent_schema)
async def query_subagent(db_name, query: str, result_schema: str, runtime: ToolRuntime) -> str:
    """Delegate a natural-language query to the sub-agent responsible for the database `db_name`.

### Usage
The master agent uses this tool to query a database-specific sub-agent by providing:
- A natural-language query
- A result schema that defines the required results the master agent needs the sub-agent to produce and persist when answering the query. The master agent can then reference these required results in later `execute_python` calls to compute the final answer.

### Sub-Agent Behavior
The sub-agent will produce and persist the required result DataFrames as defined in the result schema. It will then return a final plain-text message that answers the query and describes each produced required result.
If the sub-agent cannot produce a required result, it will explain why in its final response.

### Accessing Results
The master agent can reference the produced required results in later `execute_python` tool calls using the exact `required_result_name` specified in the result schema.

### Return Value
The tool returns the final plain-text message from the sub-agent that answers the query and describes each produced required result."""

    if db_name not in runtime.context['db_config']:
        raise RuntimeError(f"Unknown database: {db_name}.")
    
    try:
        result_schema_dict = json.loads(result_schema)
    except Exception as e:
        raise RuntimeError(f"Invalid result_schema format. It should be a JSON string encoding a mapping of required_result_name to required_result_definition. Error details: {type(e).__name__}: {str(e)}")

    if not isinstance(result_schema_dict, dict):
        raise RuntimeError(f"Invalid result_schema format. It should be a JSON string encoding a mapping of required_result_name to required_result_definition. Got: {type(result_schema_dict).__name__}")
    
    subagent_name = get_agent_name(db_name)
    subagent = SUBAGENTS[subagent_name]
    # collect prev messages
    messages = []
    latest_invoc_ts = runtime.state['subagents_latest_invocs'].get(subagent_name, None)
    if latest_invoc_ts != None:
        unsorted_msg = []
        for agent_name, invoc_ts, msg_list in runtime.state['subagents_states']:
            if agent_name == subagent_name and invoc_ts <= latest_invoc_ts:
                unsorted_msg.append((invoc_ts, msg_list))
        for invoc_ts, msg_list in sorted(unsorted_msg, key=lambda x: x[0]):
            messages.extend(msg_list)
    
    result_schema_str = pprint.pformat(result_schema_dict, indent=2, width=120, compact=True)
    human_msg = HumanMessage(content=f"QUERY:\n{query.strip()}\n\nRESULT SCHEMA:\n{result_schema_str}")
    messages.append(human_msg)
    # invoke subagent
    subagent_context = DataAgentContext(db_config={db_name: runtime.context['db_config'][db_name]}, session_id=runtime.context['session_id'], agent_id=subagent_name) # here, we must use master_agent's session_id for tracing (file storage)
    try:
        final_state = await subagent.ainvoke(
            input=DataAgentState(messages=messages),
            context=subagent_context,
            config=get_agent_config(subagent_name, has_mem=False),
        )
    except Exception as e:
        final_state = {
            "messages": [human_msg, AIMessage(content=f"Agent execution error: {type(e).__name__}: {str(e)}\n{traceback.format_exc()}")] # these are the messages for provided to the subagent in the next invocation
        }
    
    # update master agent state
    final_messages_reversed = []
    for msg in final_state['messages'][::-1]:
        final_messages_reversed.append(msg)
        if isinstance(msg, HumanMessage):
            break
    
    final_response = final_state['messages'][-1]
    final_msg = ToolMessage(content=final_response.content, tool_call_id=runtime.tool_call_id)
    for result_name in result_schema_dict.keys():
        subagent_storage_path: Path = get_out_path(
            subagent_context['session_id'],
            subagent_context['agent_id'],
            result_name
        )
        if subagent_storage_path.exists():
            master_agent_storage_path = get_out_path(runtime.context['session_id'], runtime.context['agent_id'], result_name)
            shutil.copy(subagent_storage_path, master_agent_storage_path)

    return Command(
        update={
            "messages": [final_msg], # the state of master agent,
            "subagents_states": [(subagent_name, get_timestamp(), final_messages_reversed[::-1])], # append the new messages to the subagents_states
        }
    )
    

list_result_dfs_schema = {} # TODO
async def list_result_dfs(runtime: ToolRuntime):
    """Return a mapping {db_name: [result_df1, result_df2, ...]} that lists all available result DataFrames produced by sub-agents for each database, where db_name is the name of a database and result_df is the name of a result DataFrame defined in the result schema of a query_subagent call to the corresponding sub-agent. The mapping also includes the master agent's result DataFrames under the key "master_agent"."""
    for db_name in runtime.context['db_config']:
        subagent_name = get_agent_name(db_name)
        agent_path = get_agent_path
        


async def run(model: str, per_model_call_limit: int, query_path: Path):
    db_config = setup_db(query_path.parent)
    query = json.load(open(query_path / "query.json", "r"))

    parsed_model_provider, parsed_model_name = [part.strip() for part in model.split("/", 1)]
    chat_model = create_model(parsed_model_name, parsed_model_provider)

    create_subagents(chat_model, per_model_call_limit, db_config)

    master_agent_name = get_agent_name("master")
    master_agent_config = get_agent_config(master_agent_name, has_mem=True)
    master_agent = create_agent(
        model=chat_model,
        name=master_agent_name,
        tools=[query_subagent, execute_python],
        middleware=[
            ModelCallLimitMiddleware(thread_limit=per_model_call_limit, exit_behavior="end"),
            SubagentInvocSnapshot(),
            DataAgentModelCallTimestampMiddleware(),
            ModelRetryMiddleware(),
            DataAgentToolArtifactMiddleware(),
            ToolRetryMiddleware(max_retries=0, on_failure='continue'),
        ],
        system_prompt=SystemMessage(content=master_system_msg.strip()),
        state_schema=MasterAgentState,
        context_schema=DataAgentContext,
        checkpointer=InMemorySaver(),
    )

    session_id = f"{Path(__file__).stem}/{model.split('/')[-1]}/{query_path.parent.name}/{query_path.stem}/{get_timestamp()}"

    final_answer = None
    start_ts = get_timestamp()
    try:
        final_state: MasterAgentState = await master_agent.ainvoke(
            input=MasterAgentState(
                messages=[HumanMessage(content=f"QUERY: {query.strip()}\n\nDATABASES: {', '.join([f'{name}({info['db_type']})' for name, info in db_config.items()])}")],
                subagents_states=[],
                subagents_latest_invocs=dict(),
            ),
            context=DataAgentContext(db_config=db_config, session_id=session_id, agent_id=master_agent_name),
            config=master_agent_config,
        )
        end_ts = get_timestamp()

        final_answer = final_state['messages'][-1].content
        with open(get_session_path(session_id) / "final_answer.txt", "w") as f:
            f.write(final_answer)
        
    except Exception as e:
        end_ts = get_timestamp()
        error_msg = f"Agent execution error: {type(e).__name__}: {str(e)}\n{traceback.format_exc()}"
        logging.warning(f"Agent execution error: {type(e).__name__}: {str(e)}")
        with open(get_session_path(session_id) / "error.txt", "w") as f:
            f.write(error_msg)

        final_state = list(master_agent.get_state_history(config=master_agent_config))[0].values
    
    finally:
        try: # log master agent messages
            with open(get_session_path(session_id) / f"{master_agent_name}_messages.txt", "w") as f:
                f.write(pretty_messages_repr(final_state['messages']))
        except Exception as e:
            logging.warning(f"Error writing master agent messages: {type(e).__name__}: {str(e)}")

        try: # log master agent checkpoints
            with open(get_session_path(session_id) / "master_agent_checkpoints.pkl", "wb") as f:
                pickle.dump(list(master_agent.get_state_history(config=master_agent_config)), f)
        except Exception as e:
            logging.warning(f"Error saving master agent checkpoints: {type(e).__name__}: {str(e)}")

        try: # log subagent messages and checkpoints
            map_subagent_messages = dict() # {subagent_name: messages sorted by invoc_ts}
            for subagent_name, invoc_ts, msg_list in final_state['subagents_states']:
                if subagent_name not in map_subagent_messages:
                    map_subagent_messages[subagent_name] = [(invoc_ts, msg_list)]
                else:
                    map_subagent_messages[subagent_name].append((invoc_ts, msg_list))
            
            for subagent_name in SUBAGENTS.keys():
                subagent_messages = []
                if subagent_name in map_subagent_messages:
                    for invoc_ts, msg_list in sorted(map_subagent_messages[subagent_name], key=lambda x: x[0]):
                        subagent_messages.extend(msg_list)
                with open(get_session_path(session_id) / f"{subagent_name}_messages.txt", "w") as f:
                    f.write(pretty_messages_repr(subagent_messages))
                with open(get_session_path(session_id) / f"{subagent_name}_checkpoints.pkl", "wb") as f:
                    pickle.dump(subagent_messages, f)
        except Exception as e:
            logging.warning(f"Error writing subagent messages/checkpoints: {type(e).__name__}: {str(e)}")
        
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
            graph_mermaid = master_agent.get_graph().draw_mermaid()
            with open(get_session_path(session_id) / "graph.mmd", "w") as f:
                f.write(graph_mermaid)
        except Exception as e:
            logging.warning(f"Error saving agent graph: {type(e).__name__}: {str(e)}")

        return final_answer



