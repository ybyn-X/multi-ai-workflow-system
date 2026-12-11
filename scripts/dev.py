"""Start the seeded local workbench, or a single development service."""

import argparse
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

from dotenv import dotenv_values

from seed_sample_db import DEFAULT_DB, seed

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("service", nargs="?", choices=["all", "backend", "frontend"], default="all")
    service = parser.parse_args().service
    env = {**{k: v for k, v in dotenv_values(ROOT / ".env", interpolate=False).items() if v is not None}, **os.environ}
    commands = []
    if service in {"all", "backend"}:
        sample_url = env.get("SAMPLE_ECOMMERCE_URL", "sqlite:///./data/sample_ecommerce.db")
        if sample_url == "sqlite:///./data/sample_ecommerce.db" and not DEFAULT_DB.exists():
            seed()
        if not env.get("WORKFLOW_MOCK_LLM") and not env.get("DEFAULT_LLM_API_KEY"):
            env["WORKFLOW_MOCK_LLM"] = "1"
        command = [sys.executable, "-m", "uvicorn", "engine.server:app",
                   "--host", "127.0.0.1", "--port", "8000"]
        if sys.platform == "win32" and env.get("CHECKPOINT_URL", "").startswith(("postgresql://", "postgres://")):
            command.extend(["--loop", "asyncio:SelectorEventLoop"])
        commands.append((command, ROOT))
    if service in {"all", "frontend"}:
        vite = ROOT / "web/node_modules/vite/bin/vite.js"
        node = shutil.which("node")
        if not node or not vite.is_file():
            parser.exit(1, "请安装 Node.js 并在 web 目录运行 npm ci。\n")
        commands.append(([node, str(vite), "--strictPort"], ROOT / "web"))
    children = []
    try:
        for command, directory in commands:
            children.append(subprocess.Popen(command, cwd=directory, env=env))
        while True:
            for child in children:
                code = child.poll()
                if code is not None:
                    return code
            time.sleep(0.2)
    except KeyboardInterrupt:
        return 0
    finally:
        for child in children:
            if child.poll() is None:
                child.terminate()
        for child in children:
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()


if __name__ == "__main__":
    sys.exit(main())
