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
        stats_history = list(pickle.load(f))

    latest_state: StateSnapshot = stats_history[0]
    print(pickle_file, latest_state)
    messages = latest_state.values['messages']
    return messages

def avg_model_call_latency_breakdown_by_tool_per_agent(messages):
    model_calls = [msg for msg in messages if isinstance(msg, AIMessage)]
    model_call_latencies = [(parse_timestamp(msg.response_metadata['end_timestamp']) - parse_timestamp(msg.response_metadata['start_timestamp'])).total_seconds() for msg in model_calls]
    
    model_calls_tool = []
    for mc in model_calls:
        if mc.tool_calls and len(mc.tool_calls) > 0:
            raw_tool_types = [tc['name'] for tc in mc.tool_calls]
            assert len(set(raw_tool_types)) == 1, f"Multiple tool types found in model call: {raw_tool_types}"

            if raw_tool_types[0].startswith("execute_"):
                model_calls_tool.append("execute_python")
            else:
                assert raw_tool_types[0].startswith("query_"), f"Unknown tool type found: {raw_tool_types[0]}"
                model_calls_tool.append("query")
    
    assert len(model_calls_tool) <= len(model_call_latencies), "More tool calls than model calls, which should not happen"
    assert len(model_calls_tool) >= len(model_call_latencies) - 1, "If there are model calls without tool calls, there should be at most one (the final answer call)"

    # m_tool_latencies = dict()
    # for tool_type, latency in zip(model_calls_tool, model_call_latencies[:len(model_calls_tool)]):
    #     if tool_type not in m_tool_latencies:
    #         m_tool_latencies[tool_type] = []
    #     m_tool_latencies[tool_type].append(latency)

    # m_model_call_tool_avg_latency = {
    #     tool_type: sum(latencies)/len(latencies) if latencies else float('nan')
    #     for tool_type, latencies in m_tool_latencies.items()
    # }
    # return m_model_call_tool_avg_latency

    query_model_call_latencies = [lat for tool, lat in zip(model_calls_tool, model_call_latencies) if tool == "query"]
    execute_model_call_latencies = [lat for tool, lat in zip(model_calls_tool, model_call_latencies) if tool == "execute_python"]

    avg_query_model_call_latency = sum(query_model_call_latencies)/len(query_model_call_latencies) if query_model_call_latencies else None
    avg_execute_model_call_latency = sum(execute_model_call_latencies)/len(execute_model_call_latencies) if execute_model_call_latencies else None

    # logging.info(f"Model calls with query tool: {len(query_model_call_latencies)}, avg latency: {avg_query_model_call_latency:.2f} seconds")
    # logging.info(f"Model calls with execute_python tool: {len(execute_model_call_latencies)}, avg latency: {avg_execute_model_call_latency:.2f} seconds")

    return avg_query_model_call_latency, avg_execute_model_call_latency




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

            query_model_call_latency_list = []
            execute_model_call_latency_list = []
            for trial_folder in trial_folders:
                if arch == "vanilla":
                    pickle_file = trial_folder / "checkpoints.pkl"
                else:
                    pickle_file = trial_folder / "master_agent_checkpoints.pkl"
            
                if not pickle_file.exists():
                    logging.getLogger(__name__).warning(f"⚠️ {pickle_file} not found")
                    continue
                    
                avg_query_model_call_latency, avg_execute_model_call_latency = avg_model_call_latency_breakdown_by_tool_per_agent(get_messages(pickle_file))
                if avg_query_model_call_latency != None:
                    query_model_call_latency_list.append(avg_query_model_call_latency)
                if avg_execute_model_call_latency != None:
                    execute_model_call_latency_list.append(avg_execute_model_call_latency)

            # logging.info("avg_query_model_call_latency_list: " + ", ".join([f"{lat:.2f}" for lat in query_model_call_latency_list]))
            # logging.info("avg_execute_model_call_latency_list: " + ", ".join([f"{lat:.2f}" for lat in execute_model_call_latency_list]))

            avg_query_model_call_latency = sum(query_model_call_latency_list)/len(query_model_call_latency_list) if query_model_call_latency_list else float('nan')
            avg_execute_model_call_latency = sum(execute_model_call_latency_list)/len(execute_model_call_latency_list) if execute_model_call_latency_list else float('nan')
            
            print(f"Arch: {arch}, Model: {llm_model}, Trials: {len(trial_folders)}\n- {q}: Avg Query Model Call Latency: {avg_query_model_call_latency:.2f}, Avg Execute Model Call Latency: {avg_execute_model_call_latency:.2f}")                

                

