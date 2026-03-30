import yaml
import os
from pathlib import Path
from typing import TypedDict, Annotated, Callable
import operator
from enum import Enum
from datetime import datetime, timezone
import json
import pickle
import pandas as pd
from dotenv import load_dotenv
import logging

from langchain.agents import AgentState, create_agent
from langchain.messages import SystemMessage
from langchain_core.messages import BaseMessage
from langchain.agents.middleware import wrap_tool_call, wrap_model_call, ModelRequest, ModelResponse, ModelRetryMiddleware, ModelCallLimitMiddleware, ToolRetryMiddleware, AgentMiddleware, AgentState 
from langchain.messages import ToolMessage, HumanMessage, AIMessage, SystemMessage, AnyMessage
from langgraph.types import Command
from langchain.chat_models import init_chat_model
from langchain_openai import AzureChatOpenAI

from utils.tool_utils import get_timestamp

DEFAULT_RUNNABLE_CONFIG = {"configurable": {"thread_id": "1"}, "recursion_limit": 10000} 


class ToolArtifact(TypedDict):
    caller: str
    start_timestamp: str
    end_timestamp: str
    

class DataAgentContext(TypedDict):
    session_id: str
    agent_id: str
    db_config: dict # E.g., {"logical_db_name": {"db_type": "db_type", "db_path": "physical_db_name"}}


class DataAgentState(AgentState):
    pass


class DataAgentModelCallTimestampMiddleware(AgentMiddleware):
    """Capture model call artifacts such as start timestamp and end timestamp. This wrapper should be applied outside the ModelRetryMiddleware."""
    async def awrap_model_call(self, request, handler):
        start_ts = get_timestamp()
        response = await handler(request)
        end_ts = get_timestamp()
        for msg in response.result:
            assert isinstance(msg, AIMessage)
            msg.response_metadata['start_timestamp'] = start_ts
            msg.response_metadata['end_timestamp'] = end_ts
            logging.info(f"[{request.runtime.context['agent_id']}] {msg.pretty_repr()}")
        return response

class DataAgentToolArtifactMiddleware(AgentMiddleware):
    """Capture tool call artifacts such as caller, start timestamp, and end timestamp. This wrapper should be applied outside the ToolRetryMiddleware."""
    async def awrap_tool_call(self, request, handler):
        start_ts = get_timestamp()
        response= await handler(request)
        end_ts = get_timestamp()
        artifact = ToolArtifact(
            # caller=str(request.runtime.tool_call_id),
            caller=request.runtime.context['agent_id'],
            start_timestamp=start_ts,
            end_timestamp=end_ts
        )
        # if response.status == "success":
        #     response.content += f"\n\nYou can access the full result as a pandas DataFrame in subsequent `execute_python` tool calls by specifying the tool call ID `{request.runtime.tool_call_id}` through the `prev_result_dfs` dictionary."
        if isinstance(response, ToolMessage):
            response.artifact = artifact
            # logging.info(f"[{request.runtime.context['agent_id']}] {response.pretty_repr()}")
        elif isinstance(response, Command):
            msgs = response.update.get("messages", [])
            if len(msgs) > 0:
                for msg in msgs:
                    if isinstance(msg, ToolMessage):
                        msg.artifact = artifact
        return response
    
def create_model(model_name, model_provider):
    load_dotenv()
    # if "azure" in model_provider.strip().lower():
    #     model = AzureChatOpenAI(
    #         azure_endpoint=os.getenv("AZURE_API_BASE"),
    #         openai_api_version=os.getenv("AZURE_API_VERSION"),
    #         openai_api_key=os.getenv("AZURE_API_KEY"),
    #         deployment_name=model_name.strip().lower(),
    #         reasoning_effort="medium",
    #     )
    if "azure" in model_provider.lower():
        model = init_chat_model(
            model=model_name.strip().lower(),
            model_provider=model_provider.strip().lower(),
            azure_endpoint=os.getenv("AZURE_API_BASE"),
            openai_api_version=os.getenv("AZURE_API_VERSION"),
            api_key=os.getenv("AZURE_API_KEY"),
            reasoning_effort="medium",
        )
    else:
        raise NotImplementedError(f"Model provider {model_provider} is not supported.")
    return model


def create_data_agent(model: str, name: str, tools: list, model_call_limit: int, system_msg: str,):
    """Create a compiled workflow for the vanilla agent.
    
    Args:
        model: The model to use for the agent, specified in the format "model_provider/model_name". For example, "azure/gpt-4" or "openai/gpt-3.5-turbo".
        name: The name of the agent.
        model_call_limit: The maximum number of model calls allowed during the agent's execution.
    """
    parsed_model_provider, parsed_model_name = [part.strip() for part in model.split("/", 1)]
    chat_model = create_model(parsed_model_name, parsed_model_provider)
    return create_agent(
        model=chat_model,
        name=name,
        tools=tools,
        middleware=[
            ModelCallLimitMiddleware(run_limit=model_call_limit, exit_behavior="error"),
            DataAgentModelCallTimestampMiddleware(),
            ModelRetryMiddleware(on_failure='error'),
            DataAgentToolArtifactMiddleware(),
            ToolRetryMiddleware(max_retries=0, on_failure='error'),
        ],
        system_prompt=SystemMessage(content=system_msg.strip()),
        state_schema=DataAgentState,
        context_schema=DataAgentContext,
    )


def get_cost_usd(prompt_tokens, completion_tokens, cached_tokens, model):
    model_name = model.split("/")[-1].lower() if "/" in model else model.lower()
    if model_name == "gpt-5-mini": # Accessed date: 2026-3-10
        input_price = 0.25
        cached_input_price = 0.025
        output_price = 2
    else:
        raise NotImplementedError
    
    return (prompt_tokens * input_price + cached_tokens * cached_input_price + completion_tokens * output_price) / 1000000

def pretty_messages_repr(messages: list[BaseMessage]):
    msg_repr = ""
    for msg in messages:
        assert isinstance(msg, BaseMessage)

        if isinstance(msg, ToolMessage):
            start_ts = msg.artifact['start_timestamp']
            end_ts = msg.artifact['end_timestamp']
            msg_str = f"[{start_ts} - {end_ts}] {msg.pretty_repr()}"
            msg_repr += msg_str + "\n\n"
        elif isinstance(msg, AIMessage):
            start_ts = msg.response_metadata['start_timestamp']
            end_ts = msg.response_metadata['end_timestamp']
            msg_str = f"[{start_ts} - {end_ts}] {msg.pretty_repr()}"
            msg_repr += msg_str + "\n\n"
        else:
            msg_repr += msg.pretty_repr() + "\n\n"
    return msg_repr.strip()