"""Reap daemonized disposable PostgreSQL processes even under a non-reaping PID 1."""
import ctypes
import os
import sys

if ctypes.CDLL(None).prctl(36, 1, 0, 0, 0):
    raise RuntimeError('PR_SET_CHILD_SUBREAPER failed')
child = os.fork()
if child == 0:
    os.execvp(sys.argv[1], sys.argv[1:])
while True:
    try:
        pid, status = os.wait()
    except ChildProcessError:
        break
    if pid == child:
        result = os.waitstatus_to_exitcode(status)
sys.exit(result)
