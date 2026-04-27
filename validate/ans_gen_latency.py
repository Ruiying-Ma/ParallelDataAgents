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



def ans_gen_latency_portion_per_trial(trial_folder: Path):
    subagents_pickle_file = [f for f in trial_folder.iterdir() if f.name.endswith("_agent_checkpoints.pkl") and f.name != "master_agent_checkpoints.pkl"]

    ans_gen_latency_ratio_list = []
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
            assert isinstance(last_msg, AIMessage)
            end_ts = parse_timestamp(last_msg.response_metadata['end_timestamp'])
            
            session_latency = (end_ts - start_ts).total_seconds()
            answer_latency = (parse_timestamp(last_msg.response_metadata['end_timestamp']) - parse_timestamp(last_msg.response_metadata['start_timestamp'])).total_seconds()
            ans_gen_latency_ratio_list.append(answer_latency / session_latency)
            
            logging.info(f"{trial_folder.name} - {subagent_name} - ratio: {answer_latency / session_latency:.4f}")

    return sum(ans_gen_latency_ratio_list)/len(ans_gen_latency_ratio_list) if ans_gen_latency_ratio_list else float('nan')
            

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
        "parallel_subtask_v1_2"
    ]:
        df.loc[len(df)] = [arch] + [float('nan')] * len(query_list)
        for q in query_list:
            query_dir = dataset_dir / q
            result_dir = Path(__file__).parent.parent / "results" / arch / llm_model / q
            trial_folders = sorted(list(result_dir.iterdir()))

            usage_list = []
            for trial_folder in trial_folders:
                usage = ans_gen_latency_portion_per_trial(trial_folder)
                if usage is not None:
                    usage_list.append(usage)
                    

            avg_usage = sum(usage_list)/len(usage_list) if usage_list else float('nan')
            df.loc[df['arch'] == arch, m_query_abbr[q]] = avg_usage

    print(df.round(4).to_csv(index=False))




