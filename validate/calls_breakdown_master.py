import pickle
import json
from langgraph.types import StateSnapshot
from langchain.messages import ToolMessage, HumanMessage, AIMessage, SystemMessage, AnyMessage
from langchain_core.messages.base import BaseMessage
from pathlib import Path
import logging
logging.basicConfig(level=logging.INFO)
import sys

from langchain.agents import create_agent
from langchain.agents.middleware import ModelRetryMiddleware, ModelCallLimitMiddleware, ToolRetryMiddleware, AgentMiddleware, ToolCallLimitMiddleware
from langchain.tools import tool, ToolRuntime
from langchain.agents.middleware.types import ResponseT, ContextT
from langchain.chat_models import init_chat_model
from langchain.messages import ToolMessage, HumanMessage, AIMessage, SystemMessage, AnyMessage
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

sys.path.append(str(Path(__file__).absolute().parent.parent))

def calls_per_agent(pickle_file):
    with open(pickle_file, "rb") as f:
        stats_history = list(pickle.load(f))

    latest_state: StateSnapshot = stats_history[0]
    # print(latest_state.values)
    messages = latest_state.values['messages']
    model_calls = [msg for msg in messages if isinstance(msg, AIMessage)]
    

    execute_num = 0
    query_num = 0
    for mc in model_calls:
        if mc.tool_calls and len(mc.tool_calls) > 0:
            for tc in mc.tool_calls:
                if tc['name'].startswith("execute_"):
                    execute_num += 1
                else: 
                    assert tc['name'].startswith("query_"), f"Unknown tool type found: {tc['name']}"
                    query_num += 1
    logging.info({pickle_file.stem: {"model_calls": len(model_calls), "execute_calls": execute_num, "query_calls": query_num}})
    return query_num, execute_num

    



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

            query_num_list = []
            exec_num_list = []
            for trial_folder in trial_folders:
                if arch == "vanilla":
                    pickle_file = trial_folder / "checkpoints.pkl"
                else:
                    pickle_file = trial_folder / "master_agent_checkpoints.pkl"
            
                if not pickle_file.exists():
                    logging.getLogger(__name__).warning(f"⚠️ {pickle_file} not found")
                    continue
                    
                qnum, enum = calls_per_agent(pickle_file)
                query_num_list.append(qnum)
                exec_num_list.append(enum)


            avg_query_model_calls = sum(query_num_list)/len(query_num_list) if query_num_list else 0
            avg_exec_model_calls = sum(exec_num_list)/len(exec_num_list) if exec_num_list else 0
            print(f"Arch: {arch}, Model: {llm_model}, Trials: {len(trial_folders)}\n- {q}: Query Calls: {avg_query_model_calls:.2f}, Execute Calls: {avg_exec_model_calls:.2f}")

