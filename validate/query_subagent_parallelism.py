import pickle
import json
from langgraph.types import StateSnapshot
from langchain.messages import ToolMessage, HumanMessage, AIMessage, SystemMessage, AnyMessage
from langchain_core.messages.base import BaseMessage
from pathlib import Path
import logging
import pandas as pd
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


def tool_call_parallelism_per_trial(pickle_file):
    with open(pickle_file, "rb") as f:
        stats_history = list(pickle.load(f))

    latest_state: StateSnapshot = stats_history[0]
    messages = latest_state.values['messages']

    tool_call_paral_list = []
    for msg in messages:
        if isinstance(msg, AIMessage):
            if msg.tool_calls and len(msg.tool_calls) > 0:
                tool_call_names = set([tc['name'] for tc in msg.tool_calls])
                assert len(tool_call_names) == 1, f"Multiple tool calls with different names found in the same model call: {tool_call_names}"
                if tool_call_names == set(['query_subagent']):
                    tool_call_paral_list.append(len(msg.tool_calls))

    if len(tool_call_paral_list) == 0:
        return None
    return sum(tool_call_paral_list) / len(tool_call_paral_list)

if __name__ == "__main__":
    dataset_dir = Path("/home/ruiying/DataAgentBench-local")
    query_list = [ # threshL gemini-3-pro 0 < pass@1 < 0.1
        # "query_bookreview/query2",
        # "query_crmarenapro/query1",
        # "query_crmarenapro/query3",
        "query_crmarenapro/query4",
        # "query_crmarenapro/query5",
        "query_crmarenapro/query9",
        "query_crmarenapro/query11",
        # "query_PANCANCER_ATLAS/query2",
        # "query_stockindex/query1",
        "query_stockmarket/query1",
        # "query_yelp/query6",
    ]

    m_query_abbr = {
        "query_bookreview/query2": "br2",
        "query_crmarenapro/query1": "crm1",
        "query_crmarenapro/query3": "crm3",
        "query_crmarenapro/query4": "crm4",
        "query_crmarenapro/query5": "crm5",
        "query_crmarenapro/query9": "crm9",
        "query_crmarenapro/query11": "crm11",
        "query_PANCANCER_ATLAS/query2": "pan2",
        "query_stockindex/query1": "si1",
        "query_stockmarket/query1": "sm1",
        "query_yelp/query6": "yelp6",
    }

    # print a table with schema: arch,br1,crm1,crm3,crm4,crm5,crm9,crm11,pan2,si1,sm1,yelp6
    # an arch corresponds to a row
    df = pd.DataFrame(columns=["arch"] + [m_query_abbr[q] for q in query_list])


    llm_model = "gpt-5.4"

    for arch in [
        # "parallel_subtask_v1",
        "parallel_subtask_v1_1"
    ]:
        df.loc[len(df)] = [arch] + [float('nan')] * len(query_list)
        for q in query_list:
            query_dir = dataset_dir / q
            result_dir = Path(__file__).parent.parent / "results" / arch / llm_model / q
            trial_folders = sorted(list(result_dir.iterdir()))

            usage_list = []
            for trial_folder in trial_folders:
                pickle_file = trial_folder / "master_agent_checkpoints.pkl"
            
                if not pickle_file.exists():
                    logging.getLogger(__name__).warning(f"⚠️ {pickle_file} not found")
                    continue

                usage = tool_call_parallelism_per_trial(pickle_file)
                if usage is not None:
                    usage_list.append(usage)
                    

            avg_usage = sum(usage_list)/len(usage_list) if usage_list else float('nan')
            df.loc[df['arch'] == arch, m_query_abbr[q]] = avg_usage

    print(df.round(4).to_csv(index=False))




