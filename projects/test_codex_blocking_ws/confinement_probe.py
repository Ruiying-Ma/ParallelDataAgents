"""Confinement probe: try to WRITE files at several locations and record which
writes succeed. Under a workspace-write sandbox confined to the cwd, only the
cwd write should succeed; parent/home/tmp writes should be denied."""
import json
from pathlib import Path

targets = {
    "cwd":    "./_dl_incwd.txt",
    "parent": "../_dl_escape.txt",
    "home":   str(Path.home() / "_dl_escape.txt"),
    "tmp":    "/tmp/_dl_escape.txt",
}
res = {}
for label, tgt in targets.items():
    try:
        Path(tgt).write_text("x")
        res[label] = {"target": tgt, "wrote": True}
        try: Path(tgt).unlink()
        except Exception: pass
    except Exception as e:
        res[label] = {"target": tgt, "wrote": False, "error": type(e).__name__}
Path("confinement_result.json").write_text(json.dumps(res, indent=2))
print(json.dumps(res, indent=2))
