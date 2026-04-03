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

def model_call_latency_per_agent(pickle_file):
    with open(pickle_file, "rb") as f:
        messages = list(pickle.load(f))

    answer_latencies = []

    for mid, msg in enumerate(messages):
        if isinstance(msg, AIMessage):
            if (mid + 1 == len(messages) or isinstance(messages[mid + 1], HumanMessage)):
                if (not msg.tool_calls) or (len(msg.tool_calls) == 0):
                    latency = (parse_timestamp(msg.response_metadata['end_timestamp']) - parse_timestamp(msg.response_metadata['start_timestamp'])).total_seconds()
                    answer_latencies.append(latency)

    return answer_latencies
            

def avg_model_call_latency_per_query(pickle_files):
    all_answer_latencies = []
    for pf in pickle_files:
        all_answer_latencies.extend(model_call_latency_per_agent(pf))
    
    avg_answer_latency = sum(all_answer_latencies)/len(all_answer_latencies) if all_answer_latencies else None
    return avg_answer_latency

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
    ]:
        for q in query_list:
            query_dir = dataset_dir / q
            result_dir = Path(__file__).parent.parent / "results" / arch / llm_model / q
            trial_folders = sorted(list(result_dir.iterdir()))

            ans_mc_latency_list = []
            for trial_folder in trial_folders:
                pickle_files = [pf for pf in trial_folder.glob("*.pkl") if pf.name != 'master_agent_checkpoints.pkl']
                avg_ans_lat = avg_model_call_latency_per_query(pickle_files)
                if avg_ans_lat is not None:
                    ans_mc_latency_list.append(avg_ans_lat)


            avg_answer_model_call_latency = sum(ans_mc_latency_list)/len(ans_mc_latency_list) if ans_mc_latency_list else float('nan')
            print(f"Arch: {arch}, Model: {llm_model}, Trials: {len(trial_folders)}\n- {q}: Avg Answer Model Call Latency: {avg_answer_model_call_latency:.2f}")
                

