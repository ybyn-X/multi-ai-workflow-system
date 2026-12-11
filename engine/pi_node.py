"""Run a local Pi task in print mode and collect its review artifacts."""

import asyncio
import json
import os
import signal
import shutil
import time
from contextlib import nullcontext, suppress
from pathlib import Path
from tempfile import TemporaryDirectory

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


async def _capture(command, workspace, timeout, stdin=None, *, env=None, stdout_limit=None):
    if os.name == "nt":
        from ._windows_job import job_command, terminate_job
        group = job_command(command)
    else:
        group = nullcontext((command, None))

    async def read(stream, buffer, limit):
        while chunk := await stream.read(32768):
            if limit is None:
                buffer.extend(chunk)
            elif len(buffer) < limit:
                buffer.extend(chunk[:limit - len(buffer)])

    with group as (launch, job):
        process = await asyncio.create_subprocess_exec(
            *launch, cwd=workspace, env=env, start_new_session=os.name != "nt",
            stdin=asyncio.subprocess.PIPE if stdin is not None else asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = bytearray(), bytearray()

        async def write_input():
            if process.stdin is not None:
                try:
                    process.stdin.write(stdin)
                    await process.stdin.drain()
                except (BrokenPipeError, ConnectionResetError):
                    pass
                finally:
                    process.stdin.close()

        communication = asyncio.gather(write_input(), read(process.stdout, stdout, stdout_limit),
                                       read(process.stderr, stderr, stdout_limit), process.wait())
        try:
            await asyncio.wait_for(asyncio.shield(communication), timeout)
        except (TimeoutError, asyncio.CancelledError) as exc:
            if os.name == "nt":
                # Also stop a launcher cancelled before it joined the job.
                with suppress(ProcessLookupError):
                    process.kill()
                terminate_job(job)
            else:
                with suppress(ProcessLookupError):
                    os.killpg(process.pid, signal.SIGKILL)
            try:
                await asyncio.wait_for(communication, 1)
            except TimeoutError:
                pass
            if isinstance(exc, TimeoutError):
                raise _ProcessTimeout(timeout, process.returncode, bytes(stdout), bytes(stderr)) from None
            raise
        return process.returncode, bytes(stdout), bytes(stderr)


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


class _WorkspaceSnapshot:
    """Compare worktree contents using an isolated Git index and object store."""

    def __init__(self, workspace, temp, git, objects):
        self.workspace = workspace
        self.git_command = [git, "--no-optional-locks", "-c", f"core.hooksPath={temp / 'hooks'}"]
        self.env = {**os.environ, "GIT_INDEX_FILE": str(temp / "index"),
                    "GIT_OBJECT_DIRECTORY": str(temp / "objects")}
        info = temp / "objects/info"
        info.mkdir(parents=True)
        # Reuse existing blobs while keeping new snapshots out of the real repository.
        (info / "alternates").write_bytes(objects + b"\n")

    async def git(self, *args, env=None, stdin=None, limit=None):
        code, output, error = await _capture(
            [*self.git_command, *args], self.workspace, 60, stdin, env=env, stdout_limit=limit,
        )
        if code:
            raise RuntimeError(error.decode("utf-8", errors="replace").strip() or f"git 退出码 {code}")
        return output

    async def tree(self):
        # Enumerate with the real index so even force-added ignored files are
        # included. Rebuild the temporary index so removed untracked files vanish.
        files = await self.git("ls-files", "--cached", "--others", "--exclude-standard", "-z", "--", ".")
        await self.git("read-tree", "--empty", env=self.env)
        if files:
            await self.git("update-index", "--add", "--remove", "-z", "--stdin", env=self.env, stdin=files)
        return (await self.git("write-tree", env=self.env)).decode("ascii").strip()

    async def changes(self, before):
        after = await self.tree()
        if before == after:
            return [], ""
        args = ("diff-tree", "--no-commit-id", "--no-renames", "--relative", "-r",
                "--no-ext-diff", "--no-textconv")
        paths = await self.git(*args, "--name-only", "-z", before, after, "--", ".", env=self.env)
        diff = await self.git(*args, "-p", before, after, "--", ".", env=self.env, limit=_DIFF_LIMIT)
        return [os.fsdecode(name) for name in paths.split(b"\0") if name], diff.decode("utf-8", errors="ignore")


async def _real_pi(settings, node, workspace, instruction, trace):
    command = _command(settings.get("PI_CLI_CMD", "pi"))
    with TemporaryDirectory(prefix="flowplane-pi-") as temp:
        snapshot = None
        if git := shutil.which("git"):
            code, repo, _ = await _capture(
                [git, "rev-parse", "--is-inside-work-tree", "--path-format=absolute", "--git-path", "objects"],
                workspace, 15,
            )
            inside, _, objects = repo.partition(b"\n")
            if code == 0 and inside.rstrip(b"\r") == b"true":
                snapshot = _WorkspaceSnapshot(workspace, Path(temp), git, objects.rstrip(b"\r\n"))
                before = await snapshot.tree()
        try:
            code, stdout, errors = await _capture(
                [*command, "--print", "--no-session", *node.extra_args], workspace,
                node.timeout_s, instruction.encode("utf-8"),
            )
        except _ProcessTimeout as exc:
            trace.model_output = {"answer": exc.stdout.decode("utf-8", errors="replace"), "exit_code": exc.code,
                                  "stderr": exc.stderr.decode("utf-8", errors="replace")}
            raise TimeoutError(f"Pi 执行超过 {node.timeout_s} 秒，进程已终止。") from exc
        result = dict(answer=stdout.decode("utf-8", errors="replace"), exit_code=code)
        stderr = errors.decode("utf-8", errors="replace")
        trace.model_output = {**result, "stderr": stderr}
        if code:
            raise PiExitError(f"Pi 退出码 {code}：{stderr.strip()}")
        result["changed_files"], result["git_diff"] = await snapshot.changes(before) if snapshot else ([], "")
        return result, stderr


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
            result, stderr = await _real_pi(settings, node, workspace, instruction, trace)
        trace.model_output = {**result, "stderr": stderr}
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
