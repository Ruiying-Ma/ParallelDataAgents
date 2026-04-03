import pickle
import json
import logging
logging.basicConfig(level=logging.INFO)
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

def get_messages(pickle_file):
    with open(pickle_file, "rb") as f:
        messages = list(pickle.load(f))

    return messages

def model_call_latency_breakdown_by_tool_per_subagent(messages):
    model_calls = [msg for msg in messages if isinstance(msg, AIMessage)]
    
    query_latencies = []
    exec_latencies = []

    for mc in model_calls:
        mc_latency = (parse_timestamp(mc.response_metadata['end_timestamp']) - parse_timestamp(mc.response_metadata['start_timestamp'])).total_seconds()
        if mc.tool_calls and len(mc.tool_calls) > 0:
            raw_tool_types = [tc['name'] for tc in mc.tool_calls]

            if 'query_db' in raw_tool_types:
                query_latencies.append(mc_latency)
            if 'execute_python' in raw_tool_types:
                exec_latencies.append(mc_latency)
    
    return query_latencies, exec_latencies

def avg_model_call_latency_breakdown_by_tool_per_query(pickle_files):
    query_latencies = []
    exec_latencies = []

    for pf in pickle_files:
        ql, el = model_call_latency_breakdown_by_tool_per_subagent(get_messages(pf))
        query_latencies.extend(ql)
        exec_latencies.extend(el)
    
    avg_query_latency = sum(query_latencies)/len(query_latencies) if query_latencies else None
    avg_exec_latency = sum(exec_latencies)/len(exec_latencies) if exec_latencies else None
    return avg_query_latency, avg_exec_latency
    
        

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

            query_model_call_latency_list = []
            execute_model_call_latency_list = []
            for trial_folder in trial_folders:
                pickle_files = [pf for pf in trial_folder.glob("*.pkl") if pf.name != 'master_agent_checkpoints.pkl']
                avg_query_model_call_latency, avg_execute_model_call_latency = avg_model_call_latency_breakdown_by_tool_per_query(pickle_files)
                if avg_query_model_call_latency != None:
                    query_model_call_latency_list.append(avg_query_model_call_latency)
                if avg_execute_model_call_latency != None:
                    execute_model_call_latency_list.append(avg_execute_model_call_latency)

            # logging.info("avg_query_model_call_latency_list: " + ", ".join([f"{lat:.2f}" for lat in query_model_call_latency_list]))
            # logging.info("avg_execute_model_call_latency_list: " + ", ".join([f"{lat:.2f}" for lat in execute_model_call_latency_list]))

            avg_query_model_call_latency = sum(query_model_call_latency_list)/len(query_model_call_latency_list) if query_model_call_latency_list else float('nan')
            avg_execute_model_call_latency = sum(execute_model_call_latency_list)/len(execute_model_call_latency_list) if execute_model_call_latency_list else float('nan')
            
            print(f"Arch: {arch}, Model: {llm_model}, Trials: {len(trial_folders)}\n- {q}: Avg Query Model Call Latency: {avg_query_model_call_latency:.2f}, Avg Execute Model Call Latency: {avg_execute_model_call_latency:.2f}")                

                

