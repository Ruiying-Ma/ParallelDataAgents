import pickle
import json
from langgraph.types import StateSnapshot
from langchain.messages import ToolMessage, HumanMessage, AIMessage, SystemMessage, AnyMessage
from langchain_core.messages.base import BaseMessage
from pathlib import Path
import sys

from langchain.agents import create_agent
from langchain.agents.middleware import ModelRetryMiddleware, ModelCallLimitMiddleware, ToolRetryMiddleware, AgentMiddleware, ToolCallLimitMiddleware
from langchain.tools import tool, ToolRuntime
from langchain.agents.middleware.types import ResponseT, ContextT
from langchain.chat_models import init_chat_model
from langchain.messages import ToolMessage, HumanMessage, AIMessage, SystemMessage, AnyMessage
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from datetime import datetime
import pandas as pd
import logging
sys.path.append(str(Path(__file__).absolute().parent.parent))

def parse_timestamp(timestamp_str: str):
    # yyyy-mm-dd__hh-mm-ss
    try:
        return datetime.strptime(timestamp_str, "%Y-%m-%d__%H-%M-%S")
    except ValueError:
        logging.getLogger(__name__).warning(f"⚠️ Invalid timestamp format: {timestamp_str}")
        return None



def master_vs_sub_time(checkpoint_pkl):
    with open(checkpoint_pkl, "rb") as f:
        stats_history = list(pickle.load(f))

    # print(stats_history)

    latest_state: StateSnapshot = stats_history[0]
    # print(latest_state.values)
    messages = latest_state.values['messages']

    master_latency = 0
    subagents_sum_latency = 0

    m_tc_id_name = dict()

    for msg in messages:
        if isinstance(msg, AIMessage):
            start_dt = parse_timestamp(msg.response_metadata['start_timestamp'])
            end_dt = parse_timestamp(msg.response_metadata['end_timestamp'])
            # the ts are in the format of 2026-03-18__20-57-57 datetime.now().strftime("%Y-%m-%d__%H-%M-%S")
            # compute the duration (in unit of seconds)
            # start_dt = datetime.strptime(start_ts, "%Y-%m-%d__%H-%M-%S")
            # end_dt = datetime.strptime(end_ts, "%Y-%m-%d__%H-%M-%S")
            latency = (end_dt - start_dt).total_seconds()
            master_latency += latency
            for tool_call in msg.tool_calls:
                tc_id = tool_call['id']
                tc_name = tool_call['name']
                assert tc_id not in m_tc_id_name, f"Duplicate tool call ID {tc_id} in the same master agent execution trace."
                m_tc_id_name[tc_id] = tc_name
        elif isinstance(msg, ToolMessage):
            start_dt = parse_timestamp(msg.artifact['start_timestamp'])
            end_dt = parse_timestamp(msg.artifact['end_timestamp'])
            # start_dt = datetime.strptime(start_ts, "%Y-%m-%d__%H-%M-%S")
            # end_dt = datetime.strptime(end_ts, "%Y-%m-%d__%H-%M-%S")
            latency = (end_dt - start_dt).total_seconds()

            tc_id = msg.tool_call_id
            assert tc_id in m_tc_id_name, f"Tool call ID {tc_id} not found in master agent's tool calls."
            tc_name = m_tc_id_name[tc_id]

            if tc_name == "execute_python":
                master_latency += latency
            else:
                assert tc_name == 'query_subagent', f"Unexpected tool call name {tc_name} for subagent call."
                subagents_sum_latency += latency


    e2e_timestamp_file = Path(checkpoint_pkl).parent / "timestamps.txt"
    with open(e2e_timestamp_file, 'r') as file:
        lines = file.readlines()
    e2e_start_ts = parse_timestamp(lines[0].strip())
    e2e_end_ts = parse_timestamp(lines[1].strip())

    e2e_duration = (e2e_end_ts - e2e_start_ts).total_seconds()

    subagents_act_latency = e2e_duration - master_latency

    e2e_speedup = (master_latency + subagents_sum_latency) / e2e_duration

    subagents_speedup = subagents_sum_latency / subagents_act_latency if subagents_act_latency > 0 else float('inf')

    return master_latency / e2e_duration, subagents_speedup, e2e_speedup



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
        'parallel_subtask_v1',
        # 'vanilla',
    ]:
        for q in query_list:
            query_dir = dataset_dir / q
            result_dir = Path(__file__).parent.parent / "results" / arch / llm_model / q
            trial_folders = list(result_dir.iterdir())

            master_latency_list = []
            subagents_sum_latency_list = []
            e2e_duration_list = []
            for trial_folder in trial_folders:
                checkpoint_file = trial_folder / "master_agent_checkpoints.pkl"
                if not checkpoint_file.exists():
                    logging.getLogger(__name__).warning(f"⚠️ {checkpoint_file} not found")
                    continue
                master_latency, subagents_sum_latency, e2e_duration = master_vs_sub_time(checkpoint_file)
                master_latency_list.append(master_latency)
                subagents_sum_latency_list.append(subagents_sum_latency)
                e2e_duration_list.append(e2e_duration)
            
            avg_master_latency = sum(master_latency_list)/len(master_latency_list) if master_latency_list else float('nan')
            avg_subagents_sum_latency = sum(subagents_sum_latency_list)/len(subagents_sum_latency_list) if subagents_sum_latency_list else float('nan')
            avg_e2e_duration = sum(e2e_duration_list)/len(e2e_duration_list) if e2e_duration_list else float('nan')

            print(f"Arch: {arch}, Model: {llm_model}, Trials: {len(master_latency_list)}\n- {q}: Master Latency Ratio: {avg_master_latency:.2f}, Subagents Speedup: {avg_subagents_sum_latency:.2f}, E2E Speedup: {avg_e2e_duration:.2f}")

