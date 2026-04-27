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
import re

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
    get_agent_path,
    get_agent_name,
    get_map_result_dfs_paths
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
1) query_subagent(db_name, query): query the sub-agent responsible for the database `db_name` by providing a natural-language `query`. If the sub-agent cannot answer the query, it will explain why in its response.
2) list_result_dfs(): list the names of all available result DataFrames produced by the master agent (yourself) and sub-agents, if any. The names indicate the content of the DataFrames. You can reference them in `execute_python` calls to access the actual DataFrames for computation as needed.
3) execute_python(code, result_name): executes Python `code` with access to previously stored tool results (i.e., the results listed by `list_result_dfs`, including those from yourself and from sub-agents). The result is persisted as a DataFrame under the name `result_name`, which reflects the content of the result and can be referenced in later `execute_python` calls.

Query rules for `query_subagent`:
- When querying a sub-agent using `query_subagent`, any tables, columns, or data from the underlying database that you reference MUST be accurate. Your query should be grounded in the the database schema (e.g., table and column names, their enforced data types and structures), as well as in the actual data stored in the database (e.g., values and their representations or formats).
- If you need to reference certain tables, columns, or data from the underlying database but are unsure about them, you may first query the sub-agent to inspect the database.
- You only need to ensure correctness for the tables, columns, and data from the underlying database that you explicitly reference. For any database elements you do NOT reference, you do NOT need to ensure their correctness.
- Your query must be clearly written and explicit, so that the sub-agent understands exactly what information is required and how to structure its response. In particular, you MUST specify the expected contents and schema of the result (e.g., required fields), ensuring the sub-agent produces a precise answer rather than a vague response.

Tool results and their accessibility:
- Large tool results may be truncated in messages, but the full results (i.e., the result DataFrames) are always stored and accessible for later use. You can access them in `execute_python` calls via the `prev_result_dfs` dictionary. For example, if a result if stored under the name `name_x`, you can access this result as a pandas DataFrame using:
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

Your job is to use tool calls to answer the QUERY.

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

For BOTH tools, `result_name` is the storage handle under which the returned tool result is persisted. Persisted tool results can be referenced in later `execute_python` calls via the `prev_result_dfs` dictionary. `result_name` reflects the content of the tool result, so that you can easily keep track of what information each tool result contains and reference them correctly in later tool calls.

Tool results and their accessibility:
- Large tool results may be truncated in messages, but the full results (i.e., the result DataFrames) are always stored and accessible for later use. You can access them in `execute_python` calls via the `prev_result_dfs` dictionary. For example, if a result if stored under the name `name_x`, you can access this result as a pandas DataFrame using:
    prev_result_dfs['name_x']

================================================================================
CRITICAL EXECUTION RULES (do not violate)
================================================================================
- You MUST use tool calls to do the work.
- Do NOT output any plain-text message until you are ready to finish.
    - Any plain-text you output will be treated as the final answer and will stop execution.
    - Before the final answer, you may only produce tool calls.
- If the QUERY cannot be fully answered, you MUST directly answer the parts that can be answered, and explicitly explain which parts cannot be answered and why. If the QUERY cannot be answered using the database contents/schema, still return a final answer explaining why.
- Do not give up easily: make a serious attempt to answer the QUERY. If a tool call fails, you should use the error message and any available information to understand why it failed and adjust your approach accordingly.
- You MUST immediately return a final answer once you have obtained enough information to answer the QUERY. You MUST NOT continue making tool calls after you have obtained enough information to answer the QUERY.

When you have obtained enough information, output exactly one final plain-text message that answers the QUERY."""

SUBAGENTS = dict()

def get_agent_config(agent_name: str, has_mem: bool):
    if has_mem:
        return {"configurable": {"thread_id": agent_name}, "recursion_limit": 10000}
    else:
        return {"recursion_limit": 10000}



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
            "description": "The natural-language query to delegate to the sub-agent of the database specified by `db_name`. You need to clearly specify the expected contents and schema of the result, ensuring the sub-agent produces a precise answer rather than a vague response. If the sub-agent cannot answer the query, it will explain why in its response.",
        }
    },
    "required": ["db_name", "query"],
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
async def query_subagent(db_name, query: str, runtime: ToolRuntime) -> str:
    """Delegate a natural-language query to the sub-agent responsible for the database `db_name`.

### Usage
The master agent uses this tool to query a database-specific sub-agent by providing:
- A natural-language query with clear specifications of the expected contents and schema of the result.

### Return Value
The sub-agent will produce answer to the query. 
- If the query is answerable using the database contents/schema, the sub-agent will produce a precise answer that directly addresses the query. 
- If the query partially answerable, the sub-agent will directly answer the parts that can be answered, and explicitly explain which parts cannot be answered and why. 
- If the query is not answerable at all, the sub-agent will still return a final answer explaining why.

### Accessing Results
When a sub-agent is handling a query, the results of its intermediate tool calls are stored and made accessible to the master agent. The master agent can access these results as DataFrames in later `execute_python` calls by referencing their `result_name`, which reflects the content of the result. The available result names can be retrieved using the `list_result_dfs` tool."""

    if db_name not in runtime.context['db_config']:
        raise RuntimeError(f"Unknown database: {db_name}.")
    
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
    
    human_msg = HumanMessage(content=f"QUERY:\n{query.strip()}")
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
            "messages": [human_msg, AIMessage(content=f"Agent execution error: {type(e).__name__}: {str(e)}")] # these are the messages for provided to the subagent in the next invocation
        }
    
    # update master agent state
    final_messages_reversed = []
    for msg in final_state['messages'][::-1]:
        final_messages_reversed.append(msg)
        if isinstance(msg, HumanMessage):
            break
    
    final_response = final_state['messages'][-1]
    final_msg = ToolMessage(content=final_response.content, tool_call_id=runtime.tool_call_id)

    return Command(
        update={
            "messages": [final_msg], # the state of master agent,
            "subagents_states": [(subagent_name, get_timestamp(), final_messages_reversed[::-1])], # append the new messages to the subagents_states
        }
    )
    



# list_result_dfs_schema = {
#     "type": "object",
#     "properties": {
#     },
#     "required": [],
# }
# @tool(args_schema=list_result_dfs_schema)
@tool
async def list_result_dfs(runtime: ToolRuntime):
    """Return a list of the names of all available result DataFrames produced by the master agent and the sub-agents. These names indicate the content of each DataFrame, allowing you to easily track what information each result contains and reference them correctly in later `execute_python` calls."""
    map_result_dfs_paths = get_map_result_dfs_paths(runtime.context['db_config'], runtime.context['session_id'])
    result_df_names = list(map_result_dfs_paths.keys())
    # return the result following the order that master_agent's result_dfs are listed first, then the sub-agents' result_dfs (ordered by subagent name)
    agent_list = ["master"] + sorted(list(runtime.context['db_config'].keys()))
    ordered_result_df_names = []
    for agent_name in agent_list:
        for result_df_name in result_df_names:
            if result_df_name.startswith(agent_name.replace("_agent", "") + "_"):
                ordered_result_df_names.append(result_df_name)
    assert len(ordered_result_df_names) == len(result_df_names)
    return "\n".join(ordered_result_df_names)
    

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
        tools=[query_subagent, execute_python, list_result_dfs],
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



