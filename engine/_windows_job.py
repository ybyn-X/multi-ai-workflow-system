"""Start a Windows child inside a Job Object before it can spawn descendants."""

import ctypes
import subprocess
import sys
from contextlib import contextmanager
from ctypes import wintypes
from pathlib import Path
from uuid import uuid4


kernel = ctypes.WinDLL("kernel32", use_last_error=True)


def _bind(name, result, *args):
    function = getattr(kernel, name)
    function.restype = result
    function.argtypes = args

    def checked(*values):
        value = function(*values)
        if not value:
            raise ctypes.WinError(ctypes.get_last_error())
        return value

    return checked


_create = _bind("CreateJobObjectW", wintypes.HANDLE, wintypes.LPVOID, wintypes.LPCWSTR)
_open = _bind("OpenJobObjectW", wintypes.HANDLE, wintypes.DWORD, wintypes.BOOL, wintypes.LPCWSTR)
_assign = _bind("AssignProcessToJobObject", wintypes.BOOL, wintypes.HANDLE, wintypes.HANDLE)
_terminate = _bind("TerminateJobObject", wintypes.BOOL, wintypes.HANDLE, wintypes.UINT)
_close = _bind("CloseHandle", wintypes.BOOL, wintypes.HANDLE)


@contextmanager
def job_command(command):
    name = f"flowplane-{uuid4()}"
    handle = _create(None, name)
    try:
        # Use the base interpreter directly, avoiding a Windows venv redirector.
        yield [sys._base_executable, "-I", "-S", str(Path(__file__).resolve()), name, *command], handle
    finally:
        try:
            _terminate(handle, 1)
        finally:
            _close(handle)


def terminate_job(handle):
    _terminate(handle, 1)


if __name__ == "__main__":
    job = _open(1, False, sys.argv[1])  # JOB_OBJECT_ASSIGN_PROCESS
    try:
        _assign(job, -1)  # GetCurrentProcess() pseudo-handle
    finally:
        _close(job)
    sys.exit(subprocess.call(sys.argv[2:]))
