"""Run the full suite sequentially, keeping the published baseline intact."""

import os
import subprocess
import sys
from pathlib import Path

if __name__ == "__main__":
    root = Path(__file__).resolve().parents[1]
    env = {**os.environ, "PYFLUX_REPORTS": str(root / "reports" / "release")}
    for name in (
        "scheduling",
        "scalability",
        "execution",
        "cache",
        "recovery",
        "check_reports",
    ):
        cmd = [sys.executable, "-m", f"benchmarks.{name}"]
        if name != "check_reports":
            cmd.append("--save")
        subprocess.run(cmd, cwd=root, env=env, check=True)
