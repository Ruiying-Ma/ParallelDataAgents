import pickle
import json
from langgraph.types import StateSnapshot
from langchain.messages import ToolMessage, HumanMessage, AIMessage, SystemMessage, AnyMessage
from langchain_core.messages.base import BaseMessage
from pathlib import Path
import logging
logging.basicConfig(level=logging.INFO)
import pandas as pd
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

from latency import parse_timestamp


def result_dfs(pickle_file):
    """The **upper bound** usage of the defined result dfs: #used_result_dfs / #defined_result_dfs
- #used_result_dfs: the number of defined result dfs that are actually used in the code of execute_python tool calls (including failed execute_python executions)
- #defined_result_dfs: the number of result dfs defined in the result_schema of query_subagent tool calls (excluding syntactically failed query_subagent calls)"""
    with open(pickle_file, "rb") as f:
        stats_history = list(pickle.load(f))

    latest_state: StateSnapshot = stats_history[0]
    messages = latest_state.values['messages']

    defined_result_dfs = dict()

    for msg in messages:
        if isinstance(msg, AIMessage) and msg.tool_calls and len(msg.tool_calls) > 0:
            for tc in msg.tool_calls:
                if tc['name'] == 'query_subagent':

                    if 'db_name' in tc['args'] and 'result_schema' in tc['args']:
                        db_name = tc['args']['db_name']
                        if db_name not in defined_result_dfs:
                            defined_result_dfs[db_name] = set()
                        try:
                            result_schema = json.loads(tc['args']['result_schema'])
                            defined_result_dfs[db_name].update(set(result_schema.keys()))
                        except Exception as e:
                            # logging.getLogger(__name__).warning(f"⚠️ Failed to parse result_schema in {pickle_file.stem}: {tc['args']['result_schema']}")
                            continue

    return defined_result_dfs


def exec_python_for_result_df_usage_latency_per_trial(trial_folder: Path):
    master_pickle_file = trial_folder / "master_agent_checkpoints.pkl"
    subagents_pickle_file = [f for f in trial_folder.iterdir() if f.name.endswith("_agent_checkpoints.pkl") and f.name != "master_agent_checkpoints.pkl"]

    defined_result_dfs = result_dfs(master_pickle_file) # dict of db_name to set of result_dfs

    exec_python_usage_latency_ratio_list = []
    for sub_pickle_file in subagents_pickle_file:
        subagent_name = sub_pickle_file.stem.replace("_agent_checkpoints", "")
        with open(sub_pickle_file, "rb") as f:
            messages = list(pickle.load(f))

        sessions = []
        cur_session = []
        for msg in messages:
            if isinstance(msg, HumanMessage):
                if len(cur_session) > 0:
                    sessions.append(cur_session)
                cur_session = []
            else:
                cur_session.append(msg)
        
        if len(cur_session) > 0:
            sessions.append(cur_session)

        for session in sessions:
            first_msg = session[0]
            last_msg = session[-1]
            assert isinstance(first_msg, AIMessage)
            start_ts = parse_timestamp(first_msg.response_metadata['start_timestamp'])
            if isinstance(last_msg, AIMessage):
                end_ts = parse_timestamp(last_msg.response_metadata['end_timestamp'])
            else:
                assert isinstance(last_msg, ToolMessage)
                end_ts = parse_timestamp(last_msg.artifact['end_timestamp'])
            
            session_latency = (end_ts - start_ts).total_seconds()
            exec_py_result_df_latency = 0
            for msg in session:
                if isinstance(msg, AIMessage) and msg.tool_calls and len(msg.tool_calls) > 0:
                    num_tc = len(msg.tool_calls)
                    used_tc = 0
                    for tc in msg.tool_calls:
                        result_df_name = tc['args']['result_name']
                        if result_df_name in defined_result_dfs[subagent_name]:
                            used_tc += 1
                    
                    if used_tc > 0:
                        msg_latency = parse_timestamp(msg.response_metadata['end_timestamp']) - parse_timestamp(msg.response_metadata['start_timestamp'])
                        exec_py_result_df_latency += msg_latency.total_seconds() * (used_tc / num_tc)
            
            exec_python_usage_latency_ratio_list.append(exec_py_result_df_latency / session_latency)
            logging.info(f"{trial_folder.name} - {subagent_name} - ratio: {exec_py_result_df_latency / session_latency:.4f}")
    return sum(exec_python_usage_latency_ratio_list) / len(exec_python_usage_latency_ratio_list) if exec_python_usage_latency_ratio_list else float('nan')
            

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
                usage = exec_python_for_result_df_usage_latency_per_trial(trial_folder)
                if usage is not None:
                    usage_list.append(usage)
                    

            avg_usage = sum(usage_list)/len(usage_list) if usage_list else float('nan')
            df.loc[df['arch'] == arch, m_query_abbr[q]] = avg_usage

    print(df.round(4).to_csv(index=False))




