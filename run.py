from pathlib import Path
import sys
sys.path.append(str(Path(__file__).absolute().parent)) 
import asyncio
import logging
logging.basicConfig(level=logging.WARNING, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')

import mlflow
mlflow.langchain.autolog()
ARCH_NAME = "parallel_subtask_v1_1"
# ARCH_NAME = "parallel_subtask_v1_2"
# ARCH_NAME = "vanilla"
mlflow.set_experiment(ARCH_NAME)
mlflow.set_tracking_uri("http://localhost:5000")

from agents import parallel_subtask_sanity_check_v0, parallel_subtask_v0, vanilla, parallel_subtask_v1, parallel_subtask_v1_1, parallel_subtask_v1_2
from validate.validate import validate_per_answer


async def run_vanilla(query_list, trials, model):
    for q in query_list:
        for _ in range(trials):
            await vanilla.run(
                model=model,
                model_call_limit=100,
                query_path=Path(f"/home/ruiying/DataAgentBench-local/{q}"),
            )

async def run_parallel_subtask_v0(query_list, trials, model):
    for q in query_list:
        for _ in range(trials):
            await parallel_subtask_v0.run(
                model=model,
                per_model_call_limit=100,
                query_path=Path(f"/home/ruiying/DataAgentBench-local/{q}"),
            )


async def run_parallel_subtask_sanity_check_v0(query_list, trials, model):
    for q in query_list:
        for _ in range(trials):
            await parallel_subtask_sanity_check_v0.run(
                model=model,
                per_model_call_limit=100,
                query_path=Path(f"/home/ruiying/DataAgentBench-local/{q}"),
            )

async def run_parallel_subtask_v1(query_list, trials, model):
    for q in query_list:
        for _ in range(trials):
            await parallel_subtask_v1.run(
                model=model,
                per_model_call_limit=100,
                query_path=Path(f"/home/ruiying/DataAgentBench-local/{q}"),
            )


async def run_parallel_subtask_v1_1(query_list, trials, model):
    for q in query_list:
        for _ in range(trials):
            await parallel_subtask_v1_1.run(
                model=model,
                per_model_call_limit=100,
                query_path=Path(f"/home/ruiying/DataAgentBench-local/{q}"),
            )

async def run_parallel_subtask_v1_2(query_list, trials, model):
    for q in query_list:
        for _ in range(trials):
            await parallel_subtask_v1_2.run(
                model=model,
                per_model_call_limit=100,
                query_path=Path(f"/home/ruiying/DataAgentBench-local/{q}"),
            )


if __name__ == "__main__":

    # query_list = [ # high acc, long latency
    #     "query_bookreview/query2",
    #     "query_crmarenapro/query2",
    #     "query_crmarenapro/query6",
    #     "query_crmarenapro/query7",
    #     "query_stockmarket/query5",
    # ]
    # trials = 4
    # model = "azure_openai/gpt-5"
    # asyncio.run(run_vanilla(query_list, trials, model))

    query_list = [ # high acc, long latency
        # "query_bookreview/query2",
        # "query_crmarenapro/query1",
        # "query_crmarenapro/query3",
        # "query_crmarenapro/query4",
        # "query_crmarenapro/query5",
        # "query_crmarenapro/query9",
        # "query_crmarenapro/query11",
        # "query_PANCANCER_ATLAS/query2",
        "query_stockindex/query1",
        # "query_stockmarket/query1",
        "query_yelp/query6",
    ]
    trials = 5
    model = "azure_openai/gpt-5.4"
    # model = "azure_openai/gpt-5-mini"
    if ARCH_NAME == "vanilla":
        asyncio.run(run_vanilla(query_list, trials, model))
    elif ARCH_NAME == "parallel_subtask_v0":
        asyncio.run(run_parallel_subtask_v0(query_list, trials, model))
    elif ARCH_NAME == "parallel_subtask_sanity_check_v0":
        asyncio.run(run_parallel_subtask_sanity_check_v0(query_list, trials, model))
    elif ARCH_NAME == "parallel_subtask_v1":
        asyncio.run(run_parallel_subtask_v1(query_list, trials, model))
    elif ARCH_NAME == "parallel_subtask_v1_1":
        asyncio.run(run_parallel_subtask_v1_1(query_list, trials, model))
    elif ARCH_NAME == "parallel_subtask_v1_2":
        asyncio.run(run_parallel_subtask_v1_2(query_list, trials, model))
    else:
        raise ValueError(f"Unknown architecture name: {ARCH_NAME}")
    
