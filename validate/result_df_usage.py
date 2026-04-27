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


def result_df_usage_per_trial(pickle_file):
    """The **upper bound** usage of the defined result dfs: #used_result_dfs / #defined_result_dfs
- #used_result_dfs: the number of defined result dfs that are actually used in the code of execute_python tool calls (including failed execute_python executions)
- #defined_result_dfs: the number of result dfs defined in the result_schema of query_subagent tool calls (excluding syntactically failed query_subagent calls)"""
    with open(pickle_file, "rb") as f:
        stats_history = list(pickle.load(f))

    latest_state: StateSnapshot = stats_history[0]
    messages = latest_state.values['messages']

    defined_result_dfs = []
    for msg in messages:
        if isinstance(msg, AIMessage) and msg.tool_calls and len(msg.tool_calls) > 0:
            for tc in msg.tool_calls:
                if tc['name'] == 'query_subagent':
                    if 'result_schema' in tc['args']:
                        try:
                            result_schema = json.loads(tc['args']['result_schema'])
                            defined_result_dfs.extend(list(result_schema.keys()))
                        except Exception as e:
                            # logging.getLogger(__name__).warning(f"⚠️ Failed to parse result_schema in {pickle_file.stem}: {tc['args']['result_schema']}")
                            continue

    if len(defined_result_dfs) == 0:
        return None

    used_resul_dfs = set()
    for msg in messages:
        if isinstance(msg, AIMessage) and msg.tool_calls and len(msg.tool_calls) > 0:
            for tc in msg.tool_calls:
                if tc['name'] == 'execute_python':
                    if 'code' in tc['args']:
                        code = tc['args']['code']
                        for defined_rdf in defined_result_dfs:
                            if defined_rdf in code:
                                used_resul_dfs.add(defined_rdf)
    
    return len(used_resul_dfs) / len(set(defined_result_dfs))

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

                usage = result_df_usage_per_trial(pickle_file)
                if usage is not None:
                    usage_list.append(usage)
                    

            avg_usage = sum(usage_list)/len(usage_list) if usage_list else float('nan')
            df.loc[df['arch'] == arch, m_query_abbr[q]] = avg_usage

    print(df.round(4).to_csv(index=False))




