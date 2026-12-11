"""Run a local Pi task in print mode and collect its review artifacts."""

import asyncio
import json
import shutil
import time
from contextlib import suppress
from pathlib import Path

from langgraph.errors import GraphBubbleUp

from .diagnostics import StepTrace
from .env import environment


_DIFF_LIMIT = 32 * 1024


class PiExitError(RuntimeError):
    """Pi reported a nonzero exit status."""


class _ProcessTimeout(TimeoutError):
    def __init__(self, timeout, code, stdout, stderr):
        super().__init__(f"进程执行超过 {timeout} 秒，已终止。")
        self.code, self.stdout, self.stderr = code, stdout, stderr


class MockPiRunner:
    async def run(self, instruction, workspace, node):
        return (dict(answer="已完成离线文件修改演示。", exit_code=0, changed_files=["example.txt"],
                     git_diff="diff --git a/example.txt b/example.txt\n--- a/example.txt\n+++ b/example.txt\n@@ -1 +1 @@\n-old\n+new\n"), "")


async def _capture(command, workspace, timeout, stdin=None):
    process = await asyncio.create_subprocess_exec(
        *command, cwd=workspace, stdin=asyncio.subprocess.PIPE if stdin is not None else asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    communication = asyncio.create_task(process.communicate(stdin))
    try:
        stdout, stderr = await asyncio.wait_for(asyncio.shield(communication), timeout)
    except (TimeoutError, asyncio.CancelledError) as exc:
        with suppress(ProcessLookupError):
            process.kill()
        stdout, stderr = await communication
        if isinstance(exc, TimeoutError):
            raise _ProcessTimeout(timeout, process.returncode, stdout, stderr) from None
        raise
    return process.returncode, stdout, stderr


def _command(executable):
    path = shutil.which(executable)
    if not path:
        raise FileNotFoundError(f"找不到 Pi 可执行文件：{executable}")
    shim = Path(path).absolute()
    if shim.suffix.lower() in {".cmd", ".bat"}:
        # Invoke the npm entry point directly so timeout can terminate Pi itself.
        for scope in ("@earendil-works", "@mariozechner"):
            package = shim.parent / "node_modules" / scope / "pi-coding-agent"
            manifest = package / "package.json"
            if shim.stem.lower() == "pi" and manifest.is_file():
                entry = json.loads(manifest.read_text(encoding="utf-8"))["bin"]
                node = shim.with_name("node.exe")
                return [str(node) if node.is_file() else "node", str(package / (entry["pi"] if isinstance(entry, dict) else entry))]
        raise ValueError("请使用 Pi 的原生可执行文件或 npm 安装的 Pi 入口。")
    return [str(shim)]


async def _git_changes(workspace):
    git = ["git", "--no-optional-locks"]
    try:
        code, root, _ = await _capture([*git, "rev-parse", "--show-toplevel"], workspace, 15)
    except FileNotFoundError:
        return [], ""
    if code:
        return [], ""
    root = Path(root.decode("utf-8", errors="replace").strip())

    async def git_output(*args, allowed=(0,)):
        code, output, error = await _capture([*git, *args], root, 15)
        if code not in allowed:
            raise RuntimeError(error.decode("utf-8", errors="replace").strip() or f"git 退出码 {code}")
        return code, output

    _, status = await git_output("status", "--porcelain", "-z", "--untracked-files=all")
    entries = iter(status.decode("utf-8", errors="replace").rstrip("\0").split("\0")) if status else iter(())
    files, untracked = [], []
    for entry in entries:
        flag, name = entry[:2], entry[3:]
        files.append(name)
        if "R" in flag or "C" in flag:
            next(entries, None)  # Porcelain -z puts the previous path second.
        if flag == "??":
            untracked.append(name)
    if not files:
        return [], ""
    options = ("--no-ext-diff", "--no-textconv")
    head, _ = await git_output("rev-parse", "--verify", "--quiet", "HEAD", allowed=(0, 1))
    if head == 0:
        _, diff = await git_output("diff", *options, "HEAD", "--")
    else:
        _, staged = await git_output("diff", *options, "--cached", "--")
        _, unstaged = await git_output("diff", *options, "--")
        diff = staged + unstaged
    for name in untracked:
        if len(diff) >= _DIFF_LIMIT:
            break
        _, addition = await git_output("diff", "--no-index", *options, "--", "/dev/null", name, allowed=(0, 1))
        diff += addition
    return list(dict.fromkeys(files)), diff[:_DIFF_LIMIT].decode("utf-8", errors="ignore")


async def run_pi(registry, node, instruction, workspace, on_step):
    trace = StepTrace(1, "", [{"role": "user", "content": instruction}], [])
    started = time.perf_counter()
    try:
        workspace = (registry.root / workspace).resolve()
        if not workspace.is_dir():
            raise ValueError(f"Pi 工作目录不存在：{workspace}")
        settings = environment(registry.root)
        if settings.get("WORKFLOW_MOCK_LLM") == "1" or settings.get("WORKFLOW_MOCK_PI") == "1":
            result, stderr = await MockPiRunner().run(instruction, workspace, node)
        else:
            command = _command(settings.get("PI_CLI_CMD", "pi"))
            try:
                code, stdout, errors = await _capture(
                    [*command, "--print", "--no-session", *node.extra_args], workspace,
                    node.timeout_s, instruction.encode("utf-8"),
                )
            except _ProcessTimeout as exc:
                trace.model_output = {"answer": exc.stdout.decode("utf-8", errors="replace"), "exit_code": exc.code,
                                      "stderr": exc.stderr.decode("utf-8", errors="replace")}
                raise TimeoutError(f"Pi 执行超过 {node.timeout_s} 秒，进程已终止。") from exc
            stderr = errors.decode("utf-8", errors="replace")
            result = dict(answer=stdout.decode("utf-8", errors="replace"), exit_code=code)
        trace.model_output = {**result, "stderr": stderr}
        if result["exit_code"]:
            raise PiExitError(f"Pi 退出码 {result['exit_code']}：{stderr.strip()}")
        if "changed_files" not in result:
            result["changed_files"], result["git_diff"] = await _git_changes(workspace)
        result["duration_ms"] = round((time.perf_counter() - started) * 1000)
        trace.model_output.update(result)
        return result
    except GraphBubbleUp:
        raise
    except Exception as exc:
        trace.status, trace.error_type = "error", type(exc).__name__
        trace.error_message = str(exc) or trace.error_type
        raise
    finally:
        trace.execution_ms = round((time.perf_counter() - started) * 1000)
        on_step(trace)
