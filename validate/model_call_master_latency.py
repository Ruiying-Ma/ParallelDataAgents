import pickle
import json
from langgraph.types import StateSnapshot
from langchain.messages import ToolMessage, HumanMessage, AIMessage, SystemMessage, AnyMessage
from langchain_core.messages.base import BaseMessage
from pathlib import Path
import logging
import sys
sys.path.append(str(Path(__file__).resolve().parent.parent))

from langchain.agents import create_agent
from langchain.agents.middleware import ModelRetryMiddleware, ModelCallLimitMiddleware, ToolRetryMiddleware, AgentMiddleware, ToolCallLimitMiddleware
from langchain.tools import tool, ToolRuntime
from langchain.agents.middleware.types import ResponseT, ContextT
from langchain.chat_models import init_chat_model
from langchain.messages import ToolMessage, HumanMessage, AIMessage, SystemMessage, AnyMessage
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from latency import parse_timestamp

def avg_model_call_latency_per_agent(pickle_file):
    with open(pickle_file, "rb") as f:
        stats_history = list(pickle.load(f))

    latest_state: StateSnapshot = stats_history[0]
    # print(latest_state.values)
    messages = latest_state.values['messages']
    model_calls = [msg for msg in messages if isinstance(msg, AIMessage)]
    model_call_latencies = [(parse_timestamp(msg.response_metadata['end_timestamp']) - parse_timestamp(msg.response_metadata['start_timestamp'])).total_seconds() for msg in model_calls]
    
    avg_model_call_latency = sum(model_call_latencies)/len(model_call_latencies) if model_call_latencies else float('nan')

    avg_model_call_with_tool_latency = sum(model_call_latencies[:-1]) / len(model_call_latencies[:-1]) if len(model_call_latencies) > 1 else float('nan')

    if len(model_calls) > 0:
        if (not model_calls[-1].tool_calls) or (len(model_calls[-1].tool_calls) == 0):
            answer_model_call_latency = model_call_latencies[-1]
    else:
        answer_model_call_latency = float('nan')

    return avg_model_call_latency, avg_model_call_with_tool_latency, answer_model_call_latency



if __name__ == "__main__":
    dataset_dir = Path("/home/ruiying/DataAgentBench-local")
    query_list = [ # threshL gemini-3-pro 0 < pass@1 < 0.1
        "query_bookreview/query2",
        "query_crmarenapro/query1",
        "query_crmarenapro/query3",
        "query_crmarenapro/query4",
        "query_crmarenapro/query5",
        "query_crmarenapro/query9",
        "query_crmarenapro/query11",
        "query_PANCANCER_ATLAS/query2",
        "query_stockindex/query1",
        "query_stockmarket/query1",
        "query_yelp/query6",
    ]

    llm_model = "gpt-5.4"

    for arch in [
        "parallel_subtask_v1",
        "vanilla",
    ]:
        for q in query_list:
            query_dir = dataset_dir / q
            result_dir = Path(__file__).parent.parent / "results" / arch / llm_model / q
            trial_folders = sorted(list(result_dir.iterdir()))

            mc_latency_list = []
            mc_with_tool_latency_list = []
            ans_mc_latency_list = []
            for trial_folder in trial_folders:
                if arch == "vanilla":
                    pickle_file = trial_folder / "checkpoints.pkl"
                else:
                    pickle_file = trial_folder / "master_agent_checkpoints.pkl"
            
                if not pickle_file.exists():
                    logging.getLogger(__name__).warning(f"⚠️ {pickle_file} not found")
                    continue
                    
                avg_mc_latency, avg_mc_with_tool_latency, ans_mc_latency = avg_model_call_latency_per_agent(pickle_file)

                if avg_mc_latency != float('nan'):
                    mc_latency_list.append(avg_mc_latency)
                if avg_mc_with_tool_latency != float('nan'):
                    mc_with_tool_latency_list.append(avg_mc_with_tool_latency)
                if ans_mc_latency != float('nan'):
                    ans_mc_latency_list.append(ans_mc_latency)

            avg_model_call_latency = sum(mc_latency_list)/len(mc_latency_list) if mc_latency_list else float('nan')
            avg_model_call_with_tool_latency = sum(mc_with_tool_latency_list)/len(mc_with_tool_latency_list) if mc_with_tool_latency_list else float('nan')
            avg_answer_model_call_latency = sum(ans_mc_latency_list)/len(ans_mc_latency_list) if ans_mc_latency_list else float('nan')
            print(f"Arch: {arch}, Model: {llm_model}, Trials: {len(mc_latency_list)}\n- {q}: Avg MC Latency: {avg_model_call_latency:.2f}, Avg MC with Tool Latency: {avg_model_call_with_tool_latency:.2f}, Avg Answer MC Latency: {avg_answer_model_call_latency:.2f}")
                

