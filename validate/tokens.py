import pickle
import json
from langgraph.types import StateSnapshot
from langchain.messages import ToolMessage, HumanMessage, AIMessage, SystemMessage, AnyMessage
from langchain_core.messages.base import BaseMessage
from pathlib import Path
import sys
import logging

from langchain.agents import create_agent
from langchain.agents.middleware import ModelRetryMiddleware, ModelCallLimitMiddleware, ToolRetryMiddleware, AgentMiddleware, ToolCallLimitMiddleware
from langchain.tools import tool, ToolRuntime
from langchain.agents.middleware.types import ResponseT, ContextT
from langchain.chat_models import init_chat_model
from langchain.messages import ToolMessage, HumanMessage, AIMessage, SystemMessage, AnyMessage
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

sys.path.append(str(Path(__file__).absolute().parent.parent))

def last_msg_input_tokens(pickle_file):
    with open(pickle_file, "rb") as f:
        stats_history = list(pickle.load(f))

    latest_state: StateSnapshot = stats_history[0]
    # print(latest_state.values)
    messages = latest_state.values['messages']
    last_msg = messages[-1]
    assert isinstance(last_msg, AIMessage)

    input_tokens = last_msg.response_metadata['token_usage']['prompt_tokens']
    content = last_msg.content

    return input_tokens, content

if __name__ == "__main__":
    dataset_dir = Path("/home/ruiying/DataAgentBench-local")
    query_list = [ # threshL gemini-3-pro 0 < pass@1 < 0.1
        "query_bookreview/query2",
        "query_crmarenapro/query2",
        "query_crmarenapro/query6",
        "query_crmarenapro/query7",
        "query_stockmarket/query5",
    ]

    llm_model = "gpt-5"
    arch = "vanilla"
    # arch = "parallel_subtask"

    for q in query_list:
        query_dir = dataset_dir / q
        result_dir = Path(__file__).parent.parent / "results" / arch / llm_model / q
        trial_folders = sorted(list(result_dir.iterdir()))

        input_tokens_list = []
        for trial_folder in trial_folders[:5]:
            if arch == "vanilla":
                pickle_file = trial_folder / "checkpoints.pkl"
            elif arch == "parallel_subtask":
                pickle_file = trial_folder / "master_agent_checkpoints.pkl"
        
            if not pickle_file.exists():
                logging.getLogger(__name__).warning(f"⚠️ {pickle_file} not found")
                continue
            input_tokens = last_msg_input_tokens(pickle_file)
            input_tokens_list.append(input_tokens)
        
        avg_input_tokens = sum(t[0] for t in input_tokens_list)/len(input_tokens_list) if input_tokens_list else float('nan')
        print(f"Arch: {arch}, Model: {llm_model}, Trials: {len(input_tokens_list)}\n- {q}: {avg_input_tokens:.2f}")
