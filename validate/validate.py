from pathlib import Path
from datetime import datetime
import importlib.util
import logging

import sys
sys.path.append("/home/ruiying/DataAgentBench-local")  # Add dataset root to sys.path for validate.py imports

def validate_per_answer(query_dir: Path, llm_answer: str, reason: str=None):
    gt_path = query_dir / "ground_truth.csv"
    if not gt_path.exists():
        logging.getLogger(__name__).warning(f"⚠️ {gt_path} not found")
        gt_lines = ["<ground truth file missing>"]
    else:
        with open(gt_path, encoding="utf-8") as f:
            gt_lines = [line.strip() for line in f if line.strip()]
    gt_str = "\n".join(gt_lines)


    if llm_answer == "":
        return {
            "timestamp": datetime.now().strftime("%Y%m%d_%H%M%S"),
            "query_name": query_dir.name,
            "is_valid": False,
            "reason": reason,
            "ground_truth": gt_str,
            "llm_answer": "",
        }
    
    validate_py = query_dir / "validate.py"
    if not validate_py.exists():
        raise FileNotFoundError(f"validate.py not found at: {validate_py}")

    spec = importlib.util.spec_from_file_location("validate", str(validate_py))
    validate_mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(validate_mod)

    is_valid, reason = validate_mod.validate(llm_answer)

    return {
        "timestamp": datetime.now().strftime("%Y%m%d_%H%M%S"),
        "query_name": query_dir.name,
        "is_valid": is_valid,
        "reason": reason,
        "ground_truth": gt_str,
        "llm_answer": llm_answer.strip(),
    }

if __name__ == "__main__":
    dataset_dir = Path("/home/ruiying/DataAgentBench-local")
    query_list = [ # threshL gemini-3-pro 0 < pass@1 < 0.1
        # "query_bookreview/query1",
        # # "query_crmarenapro/query3",
        # # "query_crmarenapro/query8",
        # # "query_DEPS_DEV_V1/query2",
        # # "query_GITHUB_REPOS/query1",
        # # "query_stockmarket/query2",
        # "query_yelp/query2",
        # "query_yelp/query3",
        # "query_yelp/query4",
        # # "query_yelp/query5",
        # "query_yelp/query7",
        "query_bookreview/query2",
        "query_crmarenapro/query2",
        "query_crmarenapro/query6",
        "query_crmarenapro/query7",
        "query_stockmarket/query5",
    ]

    llm_model = "gpt-5"
    # arch = "vanilla"
    arch = "parallel_subtask"
    # arch = "vanilla"

    for q in query_list:
        query_dir = dataset_dir / q
        result_dir = Path(__file__).parent.parent / "results" / arch / llm_model / q
        trial_folders = list(result_dir.iterdir())

        acc_list = []
        for trial_folder in trial_folders:
            answer_path = trial_folder / "final_answer.txt"
            if not answer_path.exists():
                logging.getLogger(__name__).warning(f"⚠️ {answer_path} not found")
                acc_list.append(0)
            with open(answer_path, encoding="utf-8") as f:
                llm_answer = f.read()
            validation_result = validate_per_answer(query_dir, llm_answer)
            is_valid = validation_result["is_valid"]
            acc_list.append(1 if is_valid else 0)
        
        assert len(acc_list) == len(trial_folders), f"Number of validation results ({len(acc_list)}) does not match number of trials ({len(trial_folders)}) for query {q}"
        
        print(f"Arch: {arch}, Model: {llm_model}, Trials: {len(trial_folders)}\n- {q}: {sum(acc_list)/len(acc_list):.2f}")

