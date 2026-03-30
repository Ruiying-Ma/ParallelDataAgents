import pickle
import json
from langgraph.types import StateSnapshot
from langchain.messages import ToolMessage, HumanMessage, AIMessage, SystemMessage, AnyMessage
from langchain_core.messages.base import BaseMessage
from pathlib import Path
import logging
import sys
sys.path.append(str(Path(__file__).absolute().parent.parent))

from langchain.agents import create_agent
from langchain.agents.middleware import ModelRetryMiddleware, ModelCallLimitMiddleware, ToolRetryMiddleware, AgentMiddleware, ToolCallLimitMiddleware
from langchain.tools import tool, ToolRuntime
from langchain.agents.middleware.types import ResponseT, ContextT
from langchain.chat_models import init_chat_model
from langchain.messages import ToolMessage, HumanMessage, AIMessage, SystemMessage, AnyMessage
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from validate.latency import parse_timestamp

def get_model_call_time(msg: AIMessage):
    start_ts = parse_timestamp(msg.response_metadata['start_timestamp'])
    end_ts = parse_timestamp(msg.response_metadata['end_timestamp'])
    assert start_ts and end_ts, "Invalid timestamps in message metadata"
    return end_ts - start_ts





def tool_calls_brekdown_per_subagent(pickle_file):
    with open(pickle_file, "rb") as f:
        stats_history = list(pickle.load(f))

    latest_state: StateSnapshot = stats_history[0]
    messages = latest_state.values['messages']
    
    sessions = []
    for msg in messages:
        if isinstance(msg, HumanMessage):
            sessions.append([msg])
        else:
            assert len(sessions) > 0, "First message should be HumanMessage"
            sessions[-1].append(msg)
    
    session_stats = []
    for session in sessions:
        assert isinstance(session[0], HumanMessage)
        if len(session) == 1:
            # No response, skip
            logging.warning(f"⚠️ Session with only HumanMessage found, skipping. Content: {session[0].content}")
            continue
        assert all(isinstance(m, (ToolMessage, AIMessage)) for m in session[1:])
        assert isinstance(session[-1], AIMessage), "Last message should be AIMessage"

        model_call_times = [get_model_call_time(m) for m in session if isinstance(m, AIMessage)]
        stats = {
            "num_tool_calls": len([m for m in session if isinstance(m, ToolMessage)]),
            "num_model_calls": len([m for m in session if isinstance(m, AIMessage)]),
            "num_messages": len(session),
            "time_first_model_call": model_call_times[0] if model_call_times else None,
            "time_last_model_call": model_call_times[-1] if model_call_times else None,
            "time_model_calls": sum(model_call_times) if model_call_times else None,
        }
        session_stats.append(stats)

    return session_stats



if __name__ == "__main__":
    dataset_dir = Path("/home/ruiying/DataAgentBench-local")
    query_list = [ # threshL gemini-3-pro 0 < pass@1 < 0.1
        # "query_bookreview/query2",
        "query_crmarenapro/query2",
        "query_crmarenapro/query6",
        # "query_crmarenapro/query7",
        # "query_stockmarket/query5",
    ]

    llm_model = "gpt-5"
    # arch = "vanilla"
    arch = "parallel_subtask"

    for q in query_list:
        query_dir = dataset_dir / q
        result_dir = Path(__file__).parent.parent / "results" / arch / llm_model / q
        trial_folders = sorted(list(result_dir.iterdir()))

        tool_calls_list = []
        for trial_folder in trial_folders[-5:]:
            if arch == "vanilla":
                pickle_file = trial_folder / "checkpoints.pkl"
            elif arch == "parallel_subtask":
                pickle_file = trial_folder / "master_agent_checkpoints.pkl"
        
            if not pickle_file.exists():
                logging.getLogger(__name__).warning(f"⚠️ {pickle_file} not found")
                continue
            calls = tool_calls_per_agent(pickle_file)
            tool_calls_list.append(calls)
        
        avg_calls = sum(tool_calls_list)/len(tool_calls_list) if tool_calls_list else float('nan')
        print(f"Arch: {arch}, Model: {llm_model}, Trials: {len(tool_calls_list)}\n- {q}: {avg_calls:.2f}")

