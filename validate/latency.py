from pathlib import Path
from datetime import datetime
import importlib.util
import logging

def parse_timestamp(timestamp_str: str):
    # yyyy-mm-dd__hh-mm-ss
    try:
        return datetime.strptime(timestamp_str, "%Y-%m-%d__%H-%M-%S")
    except ValueError:
        logging.getLogger(__name__).warning(f"⚠️ Invalid timestamp format: {timestamp_str}")
        return None

if __name__ == "__main__":
    dataset_dir = Path("/home/ruiying/DataAgentBench-local")
    query_list = [ # threshL gemini-3-pro 0 < pass@1 < 0.1
        # "query_bookreview/query2",
        "query_crmarenapro/query2",
        "query_crmarenapro/query6",
        # "query_crmarenapro/query7",
        # "query_stockmarket/query5",
    ]

    llm_model = "gpt-5"
    # arch = "vanilla"
    arch = "parallel_subtask"

    for q in query_list:
        query_dir = dataset_dir / q
        result_dir = Path(__file__).parent.parent / "results" / arch / llm_model / q
        trial_folders = sorted(list(result_dir.iterdir()))

        latency_list = []
        for trial_folder in trial_folders[:5]:
            ts_path = trial_folder / "timestamps.txt"
            if not ts_path.exists():
                logging.getLogger(__name__).warning(f"⚠️ {ts_path} not found")
                continue
            with open(ts_path, encoding="utf-8") as f:
                timestamps = f.read().strip().splitlines()
                start_time = parse_timestamp(timestamps[0])
                end_time = parse_timestamp(timestamps[1])
                if start_time and end_time:
                    latency = (end_time - start_time).total_seconds()
                    latency_list.append(latency)
        
        avg_latency = sum(latency_list)/len(latency_list) if latency_list else float('nan')        
        print(f"Arch: {arch}, Model: {llm_model}, Trials: {len(latency_list)}\n- {q}: {avg_latency:.2f}")

