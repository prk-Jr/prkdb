"""Fail-closed controls for the finite Durable append diagnostic."""
import copy
import argparse
from contextlib import ExitStack, contextmanager
import io
import subprocess
from types import SimpleNamespace
import json
import os
from pathlib import Path
import struct
import tempfile
import unittest
from unittest.mock import patch

try:
    import stream_durable_diagnostic as d
except ImportError:
    d = None
import wal_stall_diagnostic as s
from test_wal_descriptor_diagnostic import traces, sample


# Actual run38374274969 evlist prefixes. Remove only old out-of-scope block/read
# selectors when selecting this task's supported inventory; never alter attributes.
ARCHIVED_SCHEDULER_ATTRIBUTES = "sched:sched_switch: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x117 (sched:sched_switch), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|CPU|PERIOD|RAW|IDENTIFIER, read_format: ID|LOST, disabled: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\nsched:sched_wakeup: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x119 (sched:sched_wakeup), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|CPU|PERIOD|RAW|IDENTIFIER, read_format: ID|LOST, disabled: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\nsched:sched_process_exec: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x110 (sched:sched_process_exec), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|CPU|PERIOD|RAW|IDENTIFIER, read_format: ID|LOST, disabled: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\nsched:sched_process_fork: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x111 (sched:sched_process_fork), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|CPU|PERIOD|RAW|IDENTIFIER, read_format: ID|LOST, disabled: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\nsched:sched_process_exit: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x114 (sched:sched_process_exit), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|CPU|PERIOD|RAW|IDENTIFIER, read_format: ID|LOST, disabled: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\ntask:task_rename: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x6b (task:task_rename), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|CPU|PERIOD|RAW|IDENTIFIER, read_format: ID|LOST, disabled: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\ndummy:u: type: 1 (PERF_TYPE_SOFTWARE), size: 136, config: 0x9 (PERF_COUNT_SW_DUMMY), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|CPU|IDENTIFIER, read_format: ID|LOST, exclude_kernel: 1, exclude_hv: 1, mmap: 1, comm: 1, task: 1, sample_id_all: 1, exclude_guest: 1, mmap2: 1, comm_exec: 1, use_clockid: 1, ksymbol: 1, bpf_event: 1, build_id: 1, clockid: 1\n# Tip: use 'perf evlist --trace-fields' to show fields for tracepoint events"
ARCHIVED_SYSCALL_ATTRIBUTES = "syscalls:sys_enter_futex: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x1bd (syscalls:sys_enter_futex), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|ID|CPU|PERIOD|RAW, read_format: ID|LOST, disabled: 1, inherit: 1, mmap: 1, comm: 1, enable_on_exec: 1, task: 1, sample_id_all: 1, mmap2: 1, comm_exec: 1, use_clockid: 1, ksymbol: 1, bpf_event: 1, build_id: 1, clockid: 1\nsyscalls:sys_exit_futex: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x1bc (syscalls:sys_exit_futex), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|ID|CPU|PERIOD|RAW, read_format: ID|LOST, disabled: 1, inherit: 1, enable_on_exec: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\nsyscalls:sys_enter_read: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x30c (syscalls:sys_enter_read), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|ID|CPU|PERIOD|RAW, read_format: ID|LOST, disabled: 1, inherit: 1, enable_on_exec: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\nsyscalls:sys_exit_read: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x30b (syscalls:sys_exit_read), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|ID|CPU|PERIOD|RAW, read_format: ID|LOST, disabled: 1, inherit: 1, enable_on_exec: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\nsyscalls:sys_enter_pread64: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x308 (syscalls:sys_enter_pread64), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|ID|CPU|PERIOD|RAW, read_format: ID|LOST, disabled: 1, inherit: 1, enable_on_exec: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\nsyscalls:sys_exit_pread64: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x307 (syscalls:sys_exit_pread64), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|ID|CPU|PERIOD|RAW, read_format: ID|LOST, disabled: 1, inherit: 1, enable_on_exec: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\nsyscalls:sys_enter_write: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x30a (syscalls:sys_enter_write), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|ID|CPU|PERIOD|RAW, read_format: ID|LOST, disabled: 1, inherit: 1, enable_on_exec: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\nsyscalls:sys_exit_write: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x309 (syscalls:sys_exit_write), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|ID|CPU|PERIOD|RAW, read_format: ID|LOST, disabled: 1, inherit: 1, enable_on_exec: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\nsyscalls:sys_enter_pwrite64: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x306 (syscalls:sys_enter_pwrite64), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|ID|CPU|PERIOD|RAW, read_format: ID|LOST, disabled: 1, inherit: 1, enable_on_exec: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\nsyscalls:sys_exit_pwrite64: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x305 (syscalls:sys_exit_pwrite64), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|ID|CPU|PERIOD|RAW, read_format: ID|LOST, disabled: 1, inherit: 1, enable_on_exec: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\nsyscalls:sys_enter_fsync: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x3be (syscalls:sys_enter_fsync), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|ID|CPU|PERIOD|RAW, read_format: ID|LOST, disabled: 1, inherit: 1, enable_on_exec: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\nsyscalls:sys_exit_fsync: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x3bd (syscalls:sys_exit_fsync), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|ID|CPU|PERIOD|RAW, read_format: ID|LOST, disabled: 1, inherit: 1, enable_on_exec: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\nsyscalls:sys_enter_fdatasync: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x3bc (syscalls:sys_enter_fdatasync), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|ID|CPU|PERIOD|RAW, read_format: ID|LOST, disabled: 1, inherit: 1, enable_on_exec: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\nsyscalls:sys_exit_fdatasync: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x3bb (syscalls:sys_exit_fdatasync), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|ID|CPU|PERIOD|RAW, read_format: ID|LOST, disabled: 1, inherit: 1, enable_on_exec: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\n# Tip: use 'perf evlist --trace-fields' to show fields for tracepoint events\n"


# Exact artifacts from the consumed 2026-10-15 qualification: no report was
# produced. The callchain fixture is one verbatim native sample block.
ARCHIVED_CONFIGURED_CPU_ATTRIBUTES = "cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: type: 1 (PERF_TYPE_SOFTWARE), size: 136, config: 0 (PERF_COUNT_SW_CPU_CLOCK), { sample_period, sample_freq }: 99, sample_type: IP|TID|TIME|ADDR|CALLCHAIN|CPU|PERIOD|REGS_USER|STACK_USER|IDENTIFIER|DATA_SRC, read_format: ID|LOST, disabled: 1, inherit: 1, exclude_kernel: 1, exclude_hv: 1, mmap: 1, comm: 1, freq: 1, enable_on_exec: 1, task: 1, mmap_data: 1, sample_id_all: 1, exclude_callchain_user: 1, mmap2: 1, comm_exec: 1, use_clockid: 1, context_switch: 1, ksymbol: 1, bpf_event: 1, build_id: 1, sample_regs_user: 0xff0fff, sample_stack_user: 8192, clockid: 1\nsched:sched_process_exec: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x110 (sched:sched_process_exec), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|CPU|PERIOD|RAW|IDENTIFIER, read_format: ID|LOST, disabled: 1, inherit: 1, enable_on_exec: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\nsched:sched_process_fork: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x111 (sched:sched_process_fork), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|CPU|PERIOD|RAW|IDENTIFIER, read_format: ID|LOST, disabled: 1, inherit: 1, enable_on_exec: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\nsched:sched_process_exit: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x114 (sched:sched_process_exit), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|CPU|PERIOD|RAW|IDENTIFIER, read_format: ID|LOST, disabled: 1, inherit: 1, enable_on_exec: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\ntask:task_rename: type: 2 (PERF_TYPE_TRACEPOINT), size: 136, config: 0x6b (task:task_rename), { sample_period, sample_freq }: 1, sample_type: IP|TID|TIME|CPU|PERIOD|RAW|IDENTIFIER, read_format: ID|LOST, disabled: 1, inherit: 1, enable_on_exec: 1, sample_id_all: 1, use_clockid: 1, clockid: 1\n# Tip: use 'perf evlist --trace-fields' to show fields for tracepoint events\n"
ARCHIVED_CONFIGURED_CPU_SCRIPT = '       perf-exec       0/0       [000]     0.000000000: PERF_RECORD_COMM: perf-exec:23204/23204\n       perf-exec   23204/23204   [000]  1016.974668264:                                     task:task_rename: oldcomm=perf-exec newcomm=python3 oom_score_adj=500\n         python3   23204/23204   [000]  1016.974670918: PERF_RECORD_COMM exec: python3:23204/23204\n         python3   23204/23204   [000]  1016.974787507:                             sched:sched_process_exec: filename=/usr/bin/python3 pid=23204 old_pid=23204\n         python3   23204/23204   [000]  1016.984778107: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n         python3   23204/23204   [000]  1017.004978970: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n         python3   23204/23204   [000]  1017.025179492: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n         python3   23204/23204   [000]  1017.035276112: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n         python3   23204/23204   [000]  1017.038693608:                                     task:task_rename: oldcomm=python3 newcomm=wal-diag-smoke oom_score_adj=500\n  wal-diag-smoke   23204/23204   [000]  1017.038695442: PERF_RECORD_COMM exec: wal-diag-smoke:23204/23204\n  wal-diag-smoke   23204/23204   [000]  1017.038781843:                             sched:sched_process_exec: filename=/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke pid=23204 old_pid=23204\n  wal-diag-smoke   23204/23204   [000]  1017.045382128: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.075685331: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.085785797: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.091384871:                                     task:task_rename: oldcomm=wal-diag-smoke newcomm=wal-diag-smoke oom_score_adj=500\n  wal-diag-smoke   23204/23204   [000]  1017.091387015: PERF_RECORD_COMM: wal-diag-smoke:23204/23204\n  wal-diag-smoke   23204/23204   [000]  1017.091676657: PERF_RECORD_FORK(23204:23206):(23204:23204)\n  wal-diag-smoke   23204/23204   [000]  1017.091678850:                             sched:sched_process_fork: comm=wal-diag-smoke pid=23204 child_comm=wal-diag-smoke child_pid=23206\n  wal-diag-smoke   23204/23206   [002]  1017.091801431:                                     task:task_rename: oldcomm=wal-diag-smoke newcomm=tokio-smoke oom_score_adj=500\n     tokio-smoke   23204/23206   [002]  1017.091803384: PERF_RECORD_COMM: tokio-smoke:23204/23206\n  wal-diag-smoke   23204/23204   [000]  1017.096763012: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.106862457: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.116961561: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.127111049: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.137163606: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.147264773: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.157366101: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.167479282: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.177580259: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.187681507: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.197786702: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.207883882: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.217984649: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.228111255: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.238186464: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.248287251: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.258388428: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.268489726: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.278590303: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.288691231: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.298798119: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.308893856: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.318994964: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.329110749: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.339196388: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.349297305: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.359398593: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.369499851: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.379600548: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.389701646: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.399811589: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.409903850: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.420007182: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.430111145: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n  wal-diag-smoke   23204/23204   [000]  1017.440206332: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n     tokio-smoke   23204/23206   [002]  1017.442908172:                                     task:task_rename: oldcomm=tokio-smoke newcomm=prkdb-wal-smoke oom_score_adj=500\n prkdb-wal-smoke   23204/23206   [002]  1017.442910747: PERF_RECORD_COMM: prkdb-wal-smoke:23204/23206\n prkdb-wal-smoke   23204/23206   [002]  1017.443369194:                             sched:sched_process_exit: comm=prkdb-wal-smoke pid=23206 prio=120 group_dead=false\n prkdb-wal-smoke   23204/23206   [002]  1017.443374544: PERF_RECORD_EXIT(23204:23206):(23201:23201)\n  wal-diag-smoke   23204/23204   [000]  1017.449911159:                             sched:sched_process_exit: comm=wal-diag-smoke pid=23204 prio=120 group_dead=true\n  wal-diag-smoke   23204/23204   [000]  1017.449916098: PERF_RECORD_EXIT(23204:23204):(23201:23201)\n'
ARCHIVED_CONFIGURED_CPU_CHAIN = 'wal-diag-smoke   23204/23204   [000]  1017.045382128: cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u: \n\t          57258a [unknown] (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          574ae5 _PyDict_GetItem_KnownHash (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          59c2be [unknown] (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          59a5bf [unknown] (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          59eece [unknown] (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          58216e [unknown] (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          54b12b PyObject_Call (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          5db2ed _PyEval_EvalFrameDefault (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          54a801 _PyObject_Call_Prepend (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          59ed22 [unknown] (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          599b96 [unknown] (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          54907d _PyObject_MakeTpCall (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          5d27fa [unknown] (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          581fec [unknown] (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          5499b4 PyObject_Vectorcall (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          5d710e _PyEval_EvalFrameDefault (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          5d55ea PyEval_EvalCode (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          5d33db [unknown] (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          5da593 _PyEval_EvalFrameDefault (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          549d86 [unknown] (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          54b602 PyObject_CallMethodObjArgs (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          5fdab4 PyImport_ImportModuleLevelObject (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          5dc49d _PyEval_EvalFrameDefault (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          5d55ea PyEval_EvalCode (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          5d33db [unknown] (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          5da593 _PyEval_EvalFrameDefault (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          549d86 [unknown] (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          54b602 PyObject_CallMethodObjArgs (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          5fdab4 PyImport_ImportModuleLevelObject (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          5dc49d _PyEval_EvalFrameDefault (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          5d55ea PyEval_EvalCode (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          5d33db [unknown] (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          5da593 _PyEval_EvalFrameDefault (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          549d86 [unknown] (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          54b602 PyObject_CallMethodObjArgs (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          5fdab4 PyImport_ImportModuleLevelObject (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          5d3723 [unknown] (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          581fec [unknown] (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          548905 PyObject_CallFunction (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          5fe937 PyImport_Import (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          6a8b83 PyImport_ImportModule (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          6b0fa1 [unknown] (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          6b0a33 [unknown] (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          6b00bd Py_InitializeFromConfig (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          6bc8a4 [unknown] (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          6bc7d4 [unknown] (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\t          6bc7bc Py_BytesMain (/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke)\n\n'


class DurableDiagnosticTests(unittest.TestCase):
    def setUp(self):
        self.assertIsNotNone(d, 'finite Durable runner has not been implemented')

    def native(self):
        rows = ['# wal_write_path', s.CONFIG_HEADER, s.WRITE_HEADER, s.STREAM_HEADER]
        for _ in range(3):
            for cell in d.CELLS:
                rows.append(f'| {cell} | 1 | 1 KiB | 1000 | 1.0 | 10 | 20 | 30 | 1000 | 1.39 1.61 1.45 |')
        return '\n'.join(rows)

    def test_actual_configured_cpu_name_retains_attributes_and_rejects_mutations(self):
        d.validate_category_attributes('cpu',ARCHIVED_CONFIGURED_CPU_ATTRIBUTES)
        for old,new in (('freq=99','freq=98'),('call-graph=dwarf','call-graph=fp'),('8192/u','4096/u'),
                        ('}: 99','}: 98'),('freq: 1','freq: 0'),('sample_stack_user: 8192','sample_stack_user: 4096'),
                        ('exclude_kernel: 1','exclude_kernel: 0'),('PERIOD|RAW','PERIOD|RAW|STACK_USER')):
            with self.subTest(field=old),self.assertRaises(s.DiagnosticError):
                d.validate_category_attributes('cpu',ARCHIVED_CONFIGURED_CPU_ATTRIBUTES.replace(old,new))
        with self.assertRaises(s.DiagnosticError):
            d.validate_category_attributes('cpu',ARCHIVED_CONFIGURED_CPU_ATTRIBUTES+
                ARCHIVED_CONFIGURED_CPU_ATTRIBUTES.splitlines()[0].replace('cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u','cpu-clock:u'))

    def test_actual_configured_cpu_script_preserves_label_lifetimes_and_sample_count(self):
        binary='/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke'
        summary=d.analyze_category('cpu',ARCHIVED_CONFIGURED_CPU_SCRIPT,binary,23204)
        self.assertEqual(summary['cpu_sample_count'],38)
        self.assertEqual(summary['thread_ids'],[23204,23206])
        self.assertEqual(summary['window_ns'],[1017038781843,1017449911159])
        self.assertEqual(summary['thread_names']['23206'],['wal-diag-smoke','tokio-smoke','prkdb-wal-smoke'])
        self.assertTrue(all(row['event']=='cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u' for row in summary['samples']))
        with self.assertRaises(s.DiagnosticError):
            d.analyze_category('cpu',ARCHIVED_CONFIGURED_CPU_SCRIPT.replace('freq=99','freq=98'),binary,23204)

    def test_actual_configured_cpu_callchain_block_is_readable_without_a_report(self):
        self.assertTrue(hasattr(d,'cpu_callchain_quality'),'missing report-independent callchain validator')
        result=d.cpu_callchain_quality(ARCHIVED_CONFIGURED_CPU_CHAIN)
        self.assertEqual(result['callchain_sample_count'],1)
        self.assertTrue(result['userspace_callchains_readable'])
        self.assertEqual(result['cpu_event_name'],'cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u')
        with self.assertRaises(s.DiagnosticError):
            d.cpu_callchain_quality(ARCHIVED_CONFIGURED_CPU_CHAIN.replace('freq=99','freq=98'))

    def test_cpu_report_exact_label_selection_uses_explicit_parser_fixtures(self):
        # These small synthetic parser fixtures do not represent an executed
        # native-context report; no such report exists in the failed run.
        for label in ('cpu-clock:u','cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u'):
            chains=sample('1.100000000',label,'7fff measured_hook (app)')
            quality=d.cpu_quality(f"# Samples: 1 of event '{label}'\n 100.00% app [.] measured_hook",chains)
            self.assertEqual(quality['callchain_sample_count'],1)
            for wrong in (label+'extra',label.replace('cpu-clock','task-clock')):
                with self.assertRaises(s.DiagnosticError):
                    d.cpu_quality(f"# Samples: 1 of event '{wrong}'\n 100.00% app [.] measured_hook",chains)

    def test_mixed_cpu_renderer_preserves_tracepoint_bodies_by_event_type(self):
        commands=d.render_commands('cpu','/tmp/capture')
        script=commands['script']
        fields=[script[i+1] for i,w in enumerate(script[:-1]) if w=='-F']
        self.assertEqual(fields,['sw:comm,pid,tid,cpu,time,event','trace:comm,pid,tid,cpu,time,event,trace'])
        self.assertIn('--show-task-events',script);self.assertIn('--hide-call-graph',script)
        for command in (commands['callchains'],d.cpu_window_commands('/tmp/capture',22569,[878356198624,878767589583])['callchains']):
            typed=[command[i+1] for i,w in enumerate(command[:-1]) if w=='-F']
            self.assertEqual(typed,['sw:comm,pid,tid,cpu,time,event,ip,sym,dso','trace:comm,pid,tid,cpu,time,event,trace'])
            self.assertNotIn('--hide-call-graph',command)
        # Exact retained native exec prefix from failed run38569346117; its raw
        # event retained the filename/PID which render-script omitted.
        body='filename=/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke pid=22569 old_pid=22569'
        header='  wal-diag-smoke   22569/22569   [000]   878.356198624: sched:sched_process_exec: '
        row=d.legacy.parse_records(header+body,True)[0]
        self.assertEqual(row['fields']['filename'],'/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke')
        self.assertEqual(row['fields']['pid'],'22569')
        missing=d.legacy.parse_records(header,True)[0]
        self.assertEqual(missing['fields'],{})

    def test_archived_cpu_mixed_trace_has_complete_native_lifetimes(self):
        # Retained run38569346117 nanosecond prefixes plus trace payloads decoded
        # from its raw-events export. This is an offline parser fixture, not a
        # new perf recording or live qualification of the repaired command.
        binary='/home/runner/work/_temp/stream-durable-evidence/run/wal-diag-smoke'
        rows=[
            'wal-diag-smoke 22569/22569 [000] 878.356110820: PERF_RECORD_COMM exec: wal-diag-smoke:22569/22569',
            f'wal-diag-smoke 22569/22569 [000] 878.356198624: sched:sched_process_exec: filename={binary} pid=22569 old_pid=22569',
            'wal-diag-smoke 22569/22569 [000] 878.363512303: cpu-clock:u: ',
            'wal-diag-smoke 22569/22569 [000] 878.408963813: task:task_rename: oldcomm=wal-diag-smoke newcomm=wal-diag-smoke oom_score_adj=500',
            'wal-diag-smoke 22569/22569 [000] 878.408972880: PERF_RECORD_COMM: wal-diag-smoke:22569/22569',
            'wal-diag-smoke 22569/22569 [000] 878.409300793: PERF_RECORD_FORK(22569:22571):(22569:22569)',
            'wal-diag-smoke 22569/22569 [000] 878.409302897: sched:sched_process_fork: comm=wal-diag-smoke pid=22569 child_comm=wal-diag-smoke child_pid=22571',
            'wal-diag-smoke 22569/22571 [002] 878.409437233: task:task_rename: oldcomm=wal-diag-smoke newcomm=tokio-smoke oom_score_adj=500',
            'tokio-smoke 22569/22571 [002] 878.409444206: PERF_RECORD_COMM: tokio-smoke:22569/22571',
            'tokio-smoke 22569/22571 [002] 878.760492964: task:task_rename: oldcomm=tokio-smoke newcomm=prkdb-wal-smoke oom_score_adj=500',
            'prkdb-wal-smoke 22569/22571 [002] 878.760501920: PERF_RECORD_COMM: prkdb-wal-smoke:22569/22571',
            'prkdb-wal-smoke 22569/22571 [002] 878.760874276: sched:sched_process_exit: comm=prkdb-wal-smoke pid=22571 prio=120 group_dead=false',
            'prkdb-wal-smoke 22569/22571 [002] 878.760882792: PERF_RECORD_EXIT(22569:22571):(22566:22566)',
            'wal-diag-smoke 22569/22569 [000] 878.767589583: sched:sched_process_exit: comm=wal-diag-smoke pid=22569 prio=120 group_dead=true',
            'wal-diag-smoke 22569/22569 [000] 878.767600463: PERF_RECORD_EXIT(22569:22569):(22566:22566)',
        ]
        result=d.analyze_category('cpu','\n'.join(rows),binary,22569)
        self.assertEqual(result['cpu_sample_count'],1)
        self.assertEqual(result['thread_ids'],[22569,22571])
        self.assertEqual(result['thread_names']['22571'],['wal-diag-smoke','tokio-smoke','prkdb-wal-smoke'])
        empty=[line.split(': sched:sched_process_exec:')[0]+': sched:sched_process_exec: ' if ': sched:sched_process_exec:' in line else line for line in rows]
        with self.assertRaisesRegex(s.DiagnosticError,'native exec'):d.analyze_category('cpu','\n'.join(empty),binary,22569)

    def test_mixed_cpu_callchain_quality_uses_software_samples_only(self):
        chains=sample('878.356198624','sched:sched_process_exec','filename=/tmp/wal-diag-smoke pid=22569 old_pid=22569',pid=22569,tid=22569)
        chains+=sample('878.363512303','cpu-clock:u','7fff measured_hook (app)',pid=22569,tid=22569)
        chains+=sample('878.767589583','sched:sched_process_exit','comm=wal-diag-smoke pid=22569 prio=120 group_dead=true',pid=22569,tid=22569)
        quality=d.cpu_quality("# Samples: 1 of event 'cpu-clock:u'\n 100.00% app [.] measured_hook",chains)
        self.assertEqual(quality['callchain_sample_count'],1)

    def test_retained_linux_syscall_exit_hex_returns_are_signed_and_complete(self):
        # Qualified Linux perf-script output retained in actions-38374274969:
        # sys_exit_write: 0x20; sys_exit_futex/fdatasync: 0x0.
        common,_,_=traces()
        calls=sample('1.100000000','syscalls:sys_enter_write','fd: 0x00000003, buf: 0x1, count: 0x20')
        calls+=sample('1.110000000','syscalls:sys_exit_write','0x20')
        calls+=sample('1.120000000','syscalls:sys_enter_futex','uaddr: 0x1, op: 0x80, val: 0x0')
        calls+=sample('1.130000000','syscalls:sys_exit_futex','0xfffffffffffffff5')
        result=d.analyze_category('syscalls',common+calls,'/tmp/wal-diag-base',10)
        self.assertEqual([p['return_value'] for p in result['pairs']],[32,-11])
        self.assertEqual(d.syscall_return('0x0'),0)
        self.assertEqual(d.syscall_return('ret: -5'),-5)
        self.assertEqual(d.syscall_return('ret=0xfffffffffffffff5'),-11)
        for invalid in ('','unknown: 0','0x10000000000000000','-9223372036854775809','0x0 trailing'):
            with self.subTest(body=invalid),self.assertRaises(s.DiagnosticError):d.syscall_return(invalid)

    def test_bounded_root_containment_records_cleanup_timeout(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            (root/'root-group.json').write_text(json.dumps(dict(supervisor_pid=111,child_pid=1234567,pgid=1234567)))
            with patch.object(d.subprocess,'run',side_effect=subprocess.TimeoutExpired(['sudo','kill'],0.1)) as command:
                with self.assertRaises(s.DiagnosticError):d.contain_owned_root(root,d.Deadline())
            proof=json.loads((root/'root-containment.json').read_text())
            self.assertFalse(proof['qualified_cleanup']);self.assertTrue(proof['uncontained'])
            self.assertIn('timeout',proof['error'].lower())
            self.assertGreater(command.call_args.kwargs['timeout'],0)
            self.assertLessEqual(command.call_args.kwargs['timeout'],5)

    def test_root_containment_never_calls_with_expired_budget(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            (root/'root-group.json').write_text(json.dumps(dict(supervisor_pid=111,child_pid=1234567,pgid=1234567)))
            with patch.object(d.subprocess,'run') as command:
                with self.assertRaises(s.DiagnosticError):d.contain_owned_root(root,d.Deadline(1))
                command.assert_not_called()
            self.assertTrue((root/'root-containment.json').exists())

    def test_actual_privileged_executor_uses_bounded_local_containment(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);call=root/'call';call.mkdir()
            process=SimpleNamespace(pid=1234567,wait=None)
            waits=[subprocess.TimeoutExpired(['fixture'],0.1),-9]
            process.wait=lambda **kwargs: (_ for _ in ()).throw(waits.pop(0)) if isinstance(waits[0],Exception) else waits.pop(0)
            with patch.object(d.subprocess,'Popen',return_value=process),patch.object(d.legacy,'kill_group'),\
                 patch.object(d,'contain_owned_root',side_effect=s.DiagnosticError('cleanup deadline expired')) as bounded,\
                 patch.object(d.legacy,'contain_root',side_effect=AssertionError('unbounded donor cleanup forbidden')):
                with self.assertRaises(s.DiagnosticError):d.execute(['fixture'],{},call,root,d.Deadline(),True)
                bounded.assert_called_once()
            proof=json.loads((call/'exit.json').read_text())
            self.assertFalse(proof['outer_cleanup_complete']);self.assertIn('cleanup deadline expired',proof['cleanup_errors'])

    def test_measured_operation_totals_match_rounded_native_b1_rates(self):
        rows=d.parse_native(self.native())
        observed=[]
        for repetition,count in enumerate((3000,3001,3002)):
            rows[2*repetition]['ops_s']=round(count/3)
            rows[2*repetition]['records_s']=round(count/3)
            observed.append(dict(operations=[None]*count))
        d.validate_counter_rows(rows,observed)
        rows[2]['records_s']+=1
        with self.assertRaises(s.DiagnosticError):d.validate_counter_rows(rows,observed)
        rows[2]['records_s']-=1;rows[4]['ops_s']+=1
        with self.assertRaises(s.DiagnosticError):d.validate_counter_rows(rows,observed)

    def test_retained_linux_rows_have_six_metrics_and_three_load_values(self):
        # bounded-header-seek-2026-10-14/linux-head.md lines 141-142.
        b1='| stream_append/durable/1w/1k/b1 | 1 | 1 KiB | 3336 | 3.4 | 266.8 | 711.5 | 3730.4 | 3336 | 1.39 1.61 1.45 |'
        b100='| stream_append/durable/1w/1k/b100 | 1 | 1 KiB | 1873 | 191.8 | 499.9 | 955.8 | 4057.0 | 187267 | 1.36 1.60 1.45 |'
        text='\n'.join(['# wal_write_path',s.CONFIG_HEADER,s.WRITE_HEADER,s.STREAM_HEADER]+[b1,b100]*3)
        rows=d.parse_native(text)
        self.assertEqual(rows[0]['load1'],'1.39 1.61 1.45')
        self.assertEqual(rows[0]['load_averages'],[1.39,1.61,1.45])
        self.assertEqual(rows[1]['records_s'],187267)
        for malformed in ('0.1','1.39 1.61','1.39 1.61 1.45 2.0','1.39 nan 1.45','1.39 -1 1.45','n/a'):
            with self.subTest(load=malformed),self.assertRaises(s.DiagnosticError):
                d.parse_native(text.replace('1.39 1.61 1.45',malformed))

    def test_fixed_single_cycle(self):
        schedule = d.sequence()
        self.assertEqual(''.join(r['side'] for r in schedule[:8]), 'AABBABBA')
        self.assertEqual([(r['phase'], r['side']) for r in schedule[8:]],
                         [('marked','A'),('marked','B'),('syscalls','A'),('syscalls','B'),
                          ('scheduler','B'),('scheduler','A'),('cpu','A'),('cpu','B')])
        self.assertEqual(len(schedule), 16)
        self.assertTrue(all(not r['timing_eligible'] for r in schedule))

    def test_six_ordered_rows_b1_b100_each_repetition(self):
        rows = d.parse_native(self.native())
        self.assertEqual([r['cell'] for r in rows], list(d.CELLS) * 3)
        self.assertEqual([r['repetition'] for r in rows], [0,0,1,1,2,2])
        for bad in (self.native().replace('/b100', '/b1'), self.native()+'\n'+self.native(),
                    self.native().replace('3000 ms','3001 ms'), self.native().replace(' | 1 | 1 KiB',' | 2 | 1 KiB')):
            with self.subTest(bad=bad), self.assertRaises(s.DiagnosticError):
                d.parse_native(bad)

    def test_deadline_is_nonresetting_and_bounds_every_command(self):
        with patch.object(d.time, 'monotonic_ns', return_value=100):
            budget = d.Deadline(1000)
            self.assertAlmostEqual(budget.remaining(), 900 / 1e9)
            self.assertAlmostEqual(budget.timeout(), 900 / 1e9)
        with patch.object(d.time, 'monotonic_ns', return_value=1001):
            with self.assertRaises(s.DiagnosticError):
                budget.timeout()

    def test_runtime_pruned_before_any_observer_traversal(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp); (root/'runtime'/'deep').mkdir(parents=True)
            (root/'runtime'/'deep'/'wal').write_bytes(b'engine')
            (root/'events.bin').write_bytes(b'observer')
            seen=list(d.observer_files(root))
            self.assertEqual([p.name for p in seen], ['events.bin'])
            self.assertIsNone(d.budget_breach(root, root))
            with patch.object(d, 'OBSERVER_LIMIT', 7):
                self.assertIsNotNone(d.budget_breach(root, root))

    def test_independent_recorders_with_common_tracking(self):
        for category in ('cpu','syscalls','scheduler'):
            cmd=d.profile_command(category, '/tmp/wal-diag-A', '/tmp/run', '/tmp/proof', 'a'*64)
            self.assertEqual(cmd.count('record'), 1)
            self.assertIn('-c',cmd);self.assertEqual(cmd[cmd.index('-c')+1],'1')
            self.assertNotIn('-F',cmd)
            for flag in ('--clockid','--sample-cpu','--timestamp','--switch-events'):
                self.assertIn(flag, cmd)
            for event in (*d.LIFECYCLE,d.RENAME):
                self.assertIn(event+'/call-graph=no/', cmd)
            self.assertNotIn('block:block_rq_issue', cmd)
            if category=='cpu':
                self.assertIn('cpu-clock/freq=99,call-graph=dwarf,stack-size=8192/u',cmd)
                self.assertIn('--strict-freq',cmd)
                self.assertNotIn('--call-graph',cmd)
                self.assertNotIn('syscalls:sys_enter_write',cmd)
            if category=='syscalls':
                self.assertNotIn('--call-graph',cmd)
                self.assertIn('syscalls:sys_exit_futex/call-graph=no/',cmd)
            if category=='scheduler':
                self.assertIn('-a',cmd)
                self.assertIn('sched:sched_switch/call-graph=no/',cmd)

    def test_cpu_frequency_limit_is_explicit_and_never_tuned(self):
        self.assertTrue(hasattr(d,'cpu_frequency_limit'),'missing strict per-event frequency precheck')
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'perf_event_max_sample_rate'
            for value in ('99\n','100000\n'):
                path.write_text(value)
                proof=d.cpu_frequency_limit(path)
                self.assertEqual(proof['requested_hz'],99)
                self.assertEqual(proof['kernel_max_sample_rate'],int(value))
                self.assertEqual(path.read_text(),value)
            for value in ('98','0','-1','unavailable','99 trailing',''):
                path.write_text(value)
                with self.subTest(value=value),self.assertRaises(s.DiagnosticError):d.cpu_frequency_limit(path)
            path.unlink()
            with self.assertRaises(OSError):d.cpu_frequency_limit(path)

    def attributes(self,category):
        events=([('cpu-clock:u',1)] if category=='cpu' else
                [(f'syscalls:sys_{phase}_{name}',2) for name in d.SYSCALLS for phase in ('enter','exit')]
                if category=='syscalls' else [('sched:sched_switch',2),('sched:sched_wakeup',2)])
        events += [(name,2) for name in (*d.LIFECYCLE,d.RENAME)]
        lines=[]
        for index,(name,kind) in enumerate(events):
            cpu=kind==1
            fields='TID|TIME|CPU'+('|IP|CALLCHAIN|REGS_USER|STACK_USER' if cpu else '|RAW')
            line=(f'{name}: type: {kind}, config: 0, {{ sample_period, sample_freq }}: {99 if cpu else 1}, '
                  f'sample_type: {fields}, sample_id_all: 1, use_clockid: 1, clockid: 1')
            if category!='scheduler':line+=', inherit: 1'
            if cpu:line+=', freq: 1, exclude_kernel: 1, sample_regs_user: 0xff0fff, sample_stack_user: 8192'
            if index==0:line+=', comm: 1, comm_exec: 1, task: 1'
            lines.append(line)
        return lines

    def test_system_attachment_does_not_require_scheduler_inherit_zero(self):
        # evsel.c1137 uses !opts.no_inherit, independently of system attachment.
        lines=[line+', inherit: 1' for line in self.attributes('scheduler')]
        d.validate_category_attributes('scheduler','\n'.join(lines))
        for bad in ('2','3'):
            broken=list(lines);broken[0]=broken[0].replace('inherit: 1','inherit: '+bad)
            with self.assertRaises(s.DiagnosticError):d.validate_category_attributes('scheduler','\n'.join(broken))

    def test_actual_saved_scheduler_dummy_tracks_native_identity(self):
        d.validate_category_attributes('scheduler',ARCHIVED_SCHEDULER_ATTRIBUTES)
        # Exact saved dummy:u is software config9, has no RAW payload, and
        # carries timed tracking. Its global CPU map is qualified separately.
        for original,replacement in (('config: 0x9','config: 0x0'),('dummy:u: type: 1','dummy:u: type: 2'),
                                     ('comm_exec: 1','comm_exec: 0'),('exclude_kernel: 1','exclude_kernel: 0')):
            with self.subTest(field=original),self.assertRaises(s.DiagnosticError):
                d.validate_category_attributes('scheduler',ARCHIVED_SCHEDULER_ATTRIBUTES.replace(original,replacement))
        lines=ARCHIVED_SCHEDULER_ATTRIBUTES.splitlines()
        dummy=next(line for line in lines if line.startswith('dummy:u:'))
        for category in ('cpu','syscalls'):
            with self.assertRaises(s.DiagnosticError):
                d.validate_category_attributes(category,'\n'.join(self.attributes(category)+[dummy]))

    def test_actual_saved_syscall_attributes_preserve_inherited_raw_capture(self):
        supported={f'syscalls:sys_{phase}_{name}' for name in d.SYSCALLS for phase in ('enter','exit')}
        lines=[line for line in ARCHIVED_SYSCALL_ATTRIBUTES.splitlines() if line.split(': type:')[0] in supported]
        self.assertEqual(len(lines),10)
        # Older syscall recorder had no lifecycle selectors; use their exact
        # saved scheduler attributes with inherited per-process attachment.
        lines += [line+', inherit: 1' for line in ARCHIVED_SCHEDULER_ATTRIBUTES.splitlines()
                  if line.split(': type:')[0] in {*d.LIFECYCLE,d.RENAME}]
        d.validate_category_attributes('syscalls','\n'.join(lines))

    def test_category_attributes_require_every_event_and_exact_sampling(self):
        self.assertTrue(hasattr(d,'validate_category_attributes'),'missing category sampling qualification')
        for category in ('cpu','syscalls','scheduler'):
            lines=self.attributes(category)
            d.validate_category_attributes(category,'\n'.join(lines))
            for index,line in enumerate(lines):
                mutations=[line.replace('clockid: 1','clockid: 0'),line.replace('TID|TIME|CPU','TID|TIME'),
                           line.replace('sample_id_all: 1','sample_id_all: 0'),line.replace('type: 2','type: 1')]
                if category!='scheduler':mutations.append(line.replace('inherit: 1','inherit: 0'))
                if line.startswith('cpu-clock:u:'):
                    mutations += [line.replace('freq: 1','freq: 0'),line.replace('}: 99','}: 98'),
                                  line.replace('8192','4096'),line.replace('exclude_kernel: 1','exclude_kernel: 0'),
                                  line.replace('|STACK_USER',''),line.replace('sample_regs_user: 0xff0fff','sample_regs_user: 0')]
                else:
                    mutations += [line.replace('}: 1','}: 2'),line+', freq: 1',line+' , sample_stack_user: 8192',
                                  line.replace('|RAW',''),line.replace('|RAW','|RAW|CALLCHAIN')]
                for bad in mutations:
                    if bad==line:continue
                    broken=list(lines);broken[index]=bad
                    with self.subTest(category=category,event=index,bad=bad),self.assertRaises(s.DiagnosticError):
                        d.validate_category_attributes(category,'\n'.join(broken))
                with self.subTest(category=category,missing=index),self.assertRaises(s.DiagnosticError):
                    d.validate_category_attributes(category,'\n'.join(lines[:index]+lines[index+1:]))
            for broken in (lines+lines[:1],lines+['unrequested: type: 2'],[line.replace('comm_exec: 1','comm_exec: 0') for line in lines]):
                with self.subTest(category=category,inventory=broken),self.assertRaises(s.DiagnosticError):
                    d.validate_category_attributes(category,'\n'.join(broken))

    def test_render_rejects_archived_frequency_sampled_lifecycle_before_native_analysis(self):
        # run38569346117 had good tracking attrs but all four lifecycle tracepoints
        # inherited global freq99 + DWARF8192. A complete smoke is insufficient.
        lines=self.attributes('cpu')
        lines=[line if i==0 else line.replace('}: 1','}: 99')+', freq: 1, sample_stack_user: 8192'
               for i,line in enumerate(lines)]
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            def execute(command,env,child,*args):
                (child/'stdout.txt').write_text('\n'.join(lines));(child/'stderr.txt').write_text('')
            (root/'stderr.txt').write_text('')
            with patch.object(d,'render_commands',return_value={'attributes':['fixture']}),patch.object(d,'execute',side_effect=execute),\
                 patch.object(d.legacy,'validate_native_evidence',side_effect=AssertionError('bad attributes reached native analysis')):
                with self.assertRaises(s.DiagnosticError):
                    d.render_category('cpu',root,root,'/tmp/proof',d.Deadline(),{})

    def test_categories_do_not_require_other_category_evidence(self):
        common,calls,cpu=traces()
        cpu_summary=d.analyze_category('cpu',common+cpu,'/tmp/wal-diag-base',10)
        self.assertEqual(cpu_summary['cpu_sample_count'],1)
        syscall_summary=d.analyze_category('syscalls',common+calls.replace('_read', '_write'),'/tmp/wal-diag-base',10)
        self.assertEqual(syscall_summary['pairs'][0]['name'],'write')
        scheduler=d.analyze_category('scheduler',common,'/tmp/wal-diag-base',10)
        self.assertIn(11,scheduler['thread_ids'])
        self.assertTrue(scheduler['name_coverage_complete'])

    def test_lifecycle_loss_missing_identity_fail_each_category(self):
        common,calls,cpu=traces()
        for category,body in [('cpu',cpu),('syscalls',calls),('scheduler','')]:
            for broken in (common.replace('PERF_RECORD_EXIT','BAD_EXIT')+body,
                           common.replace('filename=/tmp/wal-diag-base','filename=/wrong')+body,
                           common+body+'\nPERF_RECORD_LOST\n'):
                with self.subTest(category=category), self.assertRaises(s.DiagnosticError):
                    d.analyze_category(category,broken,'/tmp/wal-diag-base',10)

    def test_syscall_pairs_cross_markers_retained_and_status_required(self):
        common,_,_=traces()
        calls=sample('1.100000000','syscalls:sys_enter_write','fd: 3, count: 4')
        calls+=sample('1.200000000','syscalls:sys_exit_write','ret: -5')
        summary=d.analyze_category('syscalls',common+calls,'/tmp/wal-diag-base',10)
        self.assertEqual(summary['pairs'][0]['return'],-5)
        self.assertTrue(d.select_intervals(summary['pairs'],[1150000000,1250000000])[0]['crosses_marker'])
        for broken in (calls.splitlines()[0]+'\n', calls.replace('ret: -5','unknown: 0')):
            with self.assertRaises(s.DiagnosticError):
                d.analyze_category('syscalls',common+broken,'/tmp/wal-diag-base',10)

    def test_unsampled_unknown_thread_is_incomplete_not_zero(self):
        common,_,_=traces('unknown-native')
        with self.assertRaises(s.DiagnosticError):
            d.analyze_category('scheduler',common,'/tmp/wal-diag-base',10)

    def test_environment_has_fixed_envelope_and_marked_only_switch(self):
        env=d.environment('/tmp/runtime', {'phase':'original','side':'A'}, '/tmp/obs')
        self.assertEqual(env['SPIKE_FILTER'],d.CELLS[0])
        self.assertNotIn('PRKDB_STREAM_DURABLE_DIAGNOSTIC_DIR',env)
        marked=d.environment('/tmp/runtime', {'phase':'cpu','side':'B'}, '/tmp/obs')
        self.assertEqual(marked['PRKDB_STREAM_DURABLE_DIAGNOSTIC_SOURCE'],d.SOURCES['B'])
        self.assertEqual(marked['SPIKE_REPS'],'3')

    def metadata(self):
        return dict(schema_version=1, record_bytes=88, byte_order='little',clock='CLOCK_MONOTONIC',
                    clock_witness=dict(before_ns=1,anchor_ns=2,after_ns=3,uncertainty_ns=2),
                    source=d.SOURCES['A'],cell=d.CELLS[0],repetition=0,pid=10,
                    config=dict(writers=1,value_bytes=1024,batch=1,sync_mode='Durable',segment_bytes=268435456,
                                sync_interval_ms=10,warmup_ms=1000,measure_ms=3000),
                    phase_totals=dict(warmup=0,measurement=1),paths=['/tmp/log'],failed=False,complete=True,
                    failure=None,record_count=6,buffer_limit_bytes=268435456)

    def events(self):
        return [dict(kind=1,phase=1,operation_id=0,start_ns=100,append_start_ns=0,end_ns=100,tid=10,arg=0,amount=0,outcome=0,path_id=0),
                dict(kind=4,phase=1,operation_id=1,start_ns=120,append_start_ns=0,end_ns=130,tid=11,arg=0,amount=1024,outcome=0,path_id=1),
                dict(kind=5,phase=1,operation_id=1,start_ns=131,append_start_ns=0,end_ns=145,tid=11,arg=0,amount=0,outcome=0,path_id=1),
                dict(kind=3,phase=1,operation_id=1,start_ns=110,append_start_ns=115,end_ns=150,tid=10,arg=0,amount=1,outcome=0,path_id=0),
                dict(kind=7,phase=1,operation_id=1,start_ns=150,append_start_ns=0,end_ns=150,tid=12,arg=0,amount=0,outcome=0,path_id=0),
                dict(kind=2,phase=1,operation_id=0,start_ns=151,append_start_ns=0,end_ns=151,tid=10,arg=0,amount=1,outcome=0,path_id=0)]

    def test_marker_and_vfs_correspondence_is_interval_arithmetic(self):
        result=d.validate_observations(self.metadata(),self.events(),d.SOURCES['A'],0,10)
        self.assertEqual(result['operations'][0]['sync_ns'],14)
        self.assertEqual(result['operations'][0]['mixed_residual_ns'],11)
        self.assertEqual(result['operations'][0]['preparation_ns'],5)
        bad=self.events();bad.insert(2,copy.copy(bad[2]))
        result=d.validate_observations(dict(self.metadata(),record_count=7),bad,d.SOURCES['A'],0,10)
        self.assertFalse(result['operations'][0]['attribution_complete'])

    def multi_operation_events(self,count):
        template=self.events();events=[dict(template[0])]
        for operation_id in range(1,count+1):
            for original in template[1:-1]:
                event=dict(original,operation_id=operation_id)
                for field in ('start_ns','append_start_ns','end_ns'):
                    if event[field]:event[field]+=(operation_id-1)*100
                events.append(event)
        events.append(dict(template[-1],start_ns=151+(count-1)*100,end_ns=151+(count-1)*100,amount=count))
        metadata=dict(self.metadata(),record_count=len(events),phase_totals=dict(warmup=0,measurement=count))
        return metadata,events

    def test_large_observer_validation_bounds_event_accesses_linearly(self):
        reads=[0]
        class CountedEvent(dict):
            def __getitem__(self,key):
                reads[0]+=1
                return super().__getitem__(key)
        for count in (64,512):
            with self.subTest(count=count):
                metadata,events=self.multi_operation_events(count)
                events=[CountedEvent(event) for event in events];reads[0]=0
                result=d.validate_observations(metadata,events,d.SOURCES['A'],0,10)
                accesses=reads[0]
                self.assertEqual(len(result['operations']),count)
                self.assertEqual(result['window_ns'],[100,151+(count-1)*100])
                self.assertEqual(result['unmatched_vfs'],[])
                for operation_id,op in enumerate(result['operations'],1):
                    self.assertEqual((op['operation_id'],op['preparation_ns'],op['sync_ns'],op['write_ns'],op['mixed_residual_ns']),
                                     (operation_id,5,14,10,11))
                    self.assertTrue(op['attribution_complete'])
                # Deterministic event-access accounting, independent of wall-clock load.
                self.assertLessEqual(accesses,64*len(events),f'{count} operations repeatedly rescan the full event prefix')

    def test_observer_index_preserves_operation_vfs_and_unmatched_order(self):
        metadata,events=self.multi_operation_events(2)
        begin,write1,sync1,op1,return1,write2,sync2,op2,return2,end=events
        orphan1=dict(write1,operation_id=901)
        orphan2=dict(sync2,operation_id=902)
        warmup_vfs=dict(write1,phase=0,operation_id=903)
        orphan_return=dict(return1,operation_id=904)
        # Records are associated by operation ID; timestamp order is validated
        # separately without changing the caller's operation or VFS ordering.
        events=[begin,op2,sync2,orphan2,return1,op1,sync1,orphan1,write2,return2,write1,
                warmup_vfs,orphan_return,end]
        metadata['record_count']=len(events)
        result=d.validate_observations(metadata,events,d.SOURCES['A'],0,10)
        self.assertEqual([o['operation_id'] for o in result['operations']],[2,1])
        self.assertEqual([o['vfs'] for o in result['operations']],[[sync2,write2],[sync1,write1]])
        self.assertEqual(result['unmatched_vfs'],[orphan2,orphan1])
        for op in result['operations']:
            self.assertFalse(op['attribution_complete']);self.assertIsNone(op['mixed_residual_ns'])
            self.assertEqual((op['sync_ns'],op['write_ns']),(14,10))

    def test_observer_index_retains_duplicate_and_missing_return_rejection(self):
        for mutation in ('missing','duplicate','timestamp','duplicate-operation'):
            metadata,events=self.multi_operation_events(2)
            if mutation=='missing':events.pop(-2)
            elif mutation=='duplicate':events.insert(-1,dict(events[-2]))
            elif mutation=='timestamp':events[-2]['start_ns']-=1;events[-2]['end_ns']-=1
            else:events[-3]['operation_id']=1
            metadata['record_count']=len(events)
            with self.subTest(mutation=mutation),self.assertRaises(s.DiagnosticError):
                d.validate_observations(metadata,events,d.SOURCES['A'],0,10)

    def test_incomplete_marker_identity_clock_or_breach_fails(self):
        for field,value in [('failed',True),('complete',False),('clock','wall'),('source','wrong'),('pid',11),('record_count',7)]:
            with self.subTest(field=field), self.assertRaises(s.DiagnosticError):
                d.validate_observations(dict(self.metadata(),**{field:value}),self.events(),d.SOURCES['A'],0,10)
        bad=self.events();bad[3]['append_start_ns']=151
        with self.assertRaises(s.DiagnosticError):
            d.validate_observations(self.metadata(),bad,d.SOURCES['A'],0,10)

    def test_binary_prefix_decoder_rejects_truncation(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'events.bin'; fields=d.EVENT_FIELDS
            p.write_bytes(b''.join(struct.pack('<9QqQ',*(e[k] for k in fields)) for e in self.events()))
            self.assertEqual(d.read_events(p),self.events())
            p.write_bytes(p.read_bytes()[:-1])
            with self.assertRaises(s.DiagnosticError): d.read_events(p)

    def test_return_tid_witness_required(self):
        bad=self.events();bad[4]['end_ns']=149
        with self.assertRaises(s.DiagnosticError):
            d.validate_observations(self.metadata(),bad,d.SOURCES['A'],0,10)

    def test_cpu_requires_native_readable_chain_and_unresolved_weight(self):
        quality=d.cpu_quality("# Samples: 1 of event 'cpu-clock:u'\n"+' 50.00% app [.] hook\n 50.00% [unknown] [.] 0xffff', sample('1.200000000','cpu-clock:u','7fff hook (app)'))
        self.assertEqual(quality['unresolved_weight_pct'],50)
        with self.assertRaises(s.DiagnosticError):
            d.cpu_quality("# Samples: 1 of event 'cpu-clock:u'\n"+' 100.00% app [.] hook', sample('1.200000000','cpu-clock:u','7fff [unknown] (app)'))

    def test_marked_observations_must_fit_qualified_native_lifetimes(self):
        rep=d.validate_observations(self.metadata(),self.events(),d.SOURCES['A'],0,10)
        trace=dict(category='cpu',window_ns=[90,160],thread_lifetimes_ns={'10':[90,160],'11':[90,160]},samples=[])
        with self.assertRaises(s.DiagnosticError): d.annotate_trace(trace,[rep])

    def test_sync_syscall_linkage_is_unique_and_not_guessed(self):
        rep=d.validate_observations(self.metadata(),self.events(),d.SOURCES['A'],0,10)
        trace=dict(category='syscalls',window_ns=[90,160],thread_lifetimes_ns={str(t):[90,160] for t in (10,11,12)},
                   pairs=[dict(name='pwrite64',tid=11,begin_ns=121,end_ns=129,return_value=1024,enter_detail='fd: 3, count: 1024, pos: 0'),
                          dict(name='fdatasync',tid=11,begin_ns=132,end_ns=144,return_value=0,enter_detail='fd: 3')])
        result=d.annotate_trace(trace,[rep])
        self.assertTrue(result['repetitions'][0]['operations'][0]['syscall_correspondence_complete'])
        trace['pairs'].append(copy.copy(trace['pairs'][1]))
        result=d.annotate_trace(trace,[rep])
        self.assertFalse(result['repetitions'][0]['operations'][0]['syscall_correspondence_complete'])

    def test_manifest_verification_rejects_changed_member(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);p=root/'binary';p.write_bytes(b'original');sha=s.digest(p)
            files={name:sha for name in d.OVERLAY_FILES}
            overlay=root/'overlay'
            for name in d.OVERLAY_FILES:
                f=overlay/name;f.parent.mkdir(parents=True,exist_ok=True);f.write_bytes(b'original')
            manifest=dict(schema_version=1,sources={side:dict(source_sha=source_sha,source_file_hashes={}) for side,source_sha in d.SOURCES.items()},
                          members={str(p):sha},overlay_root=str(overlay),overlay_files=files,binaries={},builds={})
            for variant in ('original','marked'):
                for side in d.SOURCES:
                    key=variant+'-'+side.lower()
                    manifest['binaries'][key]=dict(path=str(p),sha256=sha,runtime_libraries={str(p):sha})
                    manifest['builds'][key]=dict(source_file_hashes={} if variant=='original' else dict(files),
                       executable_sha256=sha,command=d.BUILD_COMMAND,feature_args=[],rustc_vv='release: 1.98.1\nhost: x86_64-unknown-linux-gnu',
                       environment={'CARGO_INCREMENTAL':'0','RUSTFLAGS':None})
            with self.assertRaises(s.DiagnosticError):d.verify_manifest(manifest)
            for change in ('source','overlay','hash','build'):
                broken=copy.deepcopy(manifest)
                if change=='source':broken['sources']['A']['source_sha']='0'*40
                if change=='overlay':broken['overlay_files'][d.OVERLAY_FILES[0]]='0'*64
                if change=='hash':broken['binaries']['original-a']['sha256']='0'*64
                if change=='build':broken['builds']['original-a']['source_file_hashes']={'production.rs':'0'*64}
                with self.subTest(change=change),self.assertRaises(s.DiagnosticError):d.verify_manifest(broken)
            p.write_bytes(b'changed')
            with self.assertRaises(s.DiagnosticError):d.verify_manifest(manifest)

    def test_command_failure_retains_exit_and_owned_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);call=root/'call';call.mkdir()
            deadline=d.Deadline()
            with self.assertRaises(s.DiagnosticError):
                d.execute([os.sys.executable,'-c','raise SystemExit(7)'],{'PATH':os.environ.get('PATH','')},call,root,deadline)
            result=json.loads((call/'exit.json').read_text())
            self.assertEqual(result['exit_code'],7)
            self.assertTrue(result['outer_cleanup_complete'])
            self.assertTrue((call/'stdout.txt').exists())

    def test_timeout_contains_native_group_preserves_prefix(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);call=root/'call';call.mkdir()
            deadline=d.Deadline(d.time.monotonic_ns()+100_000_000)
            with self.assertRaises(s.DiagnosticError):
                d.execute([os.sys.executable,'-c','print("prefix",flush=True); import threading; threading.Event().wait()'],
                          {'PATH':os.environ.get('PATH','')},call,root,deadline)
            result=json.loads((call/'exit.json').read_text())
            self.assertTrue(result['outer_cleanup_complete'])
            self.assertIn('prefix',(call/'stdout.txt').read_text())

    def test_run_missing_manifest_keeps_failure_and_inventory(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);output=root/'output'
            with patch.object(d.sys,'platform','darwin'):
                with self.assertRaises(s.DiagnosticError):d.run(root/'missing',output)
            result=json.loads((output/'result.json').read_text())
            self.assertFalse(result['complete']);self.assertEqual(result['benchmark_invocations'],0)
            self.assertEqual(result['verdict'],'inconclusive')
            self.assertTrue((output/'inventory.json').exists())
            with self.assertRaises(s.DiagnosticError):d.run(root/'missing',output)

    def test_operation_deadline_preserves_finalization_reserve(self):
        with patch.object(d.time,'monotonic_ns',return_value=1_000_000_000):
            operation,final=d.run_deadlines()
        self.assertEqual(final.end_ns-operation.end_ns,60*10**9)
        self.assertEqual(operation.end_ns,1_000_000_000+1140*10**9)

    def test_over_cap_inventory_hashes_final_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            with patch.object(d,'RENDER_TOTAL',1),self.assertRaisesRegex(s.DiagnosticError,'rendered aggregate cap'):
                d.finalize_metadata(root,[],dict(complete=True),d.Deadline())
            self.assertFalse(json.loads((root/'result.json').read_text())['complete'])
            files=json.loads((root/'inventory.json').read_text())['files']
            self.assertEqual({r['path'] for r in files},{'result.json','runs.json'})
            for row in files:
                self.assertEqual(row['sha256'],d.digest(root/row['path']))
                self.assertEqual(row['bytes'],(root/row['path']).stat().st_size)

    def test_no_stale_inventory_on_failure_to_finalize(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            def fail(output,deadline):
                (root/'inventory.json').write_bytes(b'partial')
                raise OSError('cannot inventory')
            with patch.object(d,'inventory',side_effect=fail),self.assertRaises(s.DiagnosticError):
                d.finalize_metadata(root,[],dict(complete=True),d.Deadline())
            self.assertFalse((root/'inventory.json').exists())
            self.assertFalse(json.loads((root/'result.json').read_text())['complete'])

    def test_framed_replay_retains_only_one_envelope(self):
        from test_perf_trace_integration import RunnerTests
        import gzip
        saved={}
        original=d.render_category
        def inspect(category,directory,*args):
            summary=original(category,directory,*args)
            saved.update({p.relative_to(directory).as_posix():p.read_bytes() for p in directory.rglob('*') if p.is_file()})
            return summary
        with patch.object(d,'render_category',side_effect=inspect):
            _,decoded=RunnerTests().replay()
        self.assertNotIn('render-decode/stdout.txt',list(saved))
        self.assertEqual(json.loads(gzip.decompress(saved['decode-proof.json.gz'])),decoded)

    def test_last_budget_traversal_exhausting_deadline_preserves_stdout(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            source=root/'stdout.txt'
            source.write_bytes(b'{}')
            deadline=d.Deadline()
            def traverse(directory,output):
                if (root/'trace-quality.json').exists():deadline.end_ns=0
            with patch.object(d,'budget_breach',side_effect=traverse),self.assertRaisesRegex(s.DiagnosticError,'deadline'):
                d.save_trace(root,root,source,{},'canonical',{},deadline)
            self.assertEqual(list(root.iterdir()),[source])

    def test_exclusive_compressed_payload(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            source=root/'stdout.txt'
            source.write_bytes(b'{}')
            payload=root/'decode-proof.json.gz'
            payload.write_bytes(b'old evidence')
            with self.assertRaises(FileExistsError):
                d.save_trace(root,root,source,{},'canonical',{},d.Deadline())
            self.assertEqual(payload.read_bytes(),b'old evidence')
            self.assertEqual(source.read_bytes(),b'{}')

    def test_single_exact_decode_proof(self):
        import gzip
        import perf_trace_integration as trace
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            source=root/'stdout.txt'
            decoded={'records':['example']*40000}
            data=''.join(trace.json_chunks(decoded)).encode()
            source.write_bytes(data)
            d.save_trace(root,root,source,decoded,'canonical',{},d.Deadline())
            self.assertFalse(source.exists())
            receipt=json.loads((root/'decode-proof.json').read_text())
            payload=root/'decode-proof.json.gz'
            self.assertEqual(gzip.decompress(payload.read_bytes()),data)
            self.assertEqual(receipt['sha256'],d.hashlib.sha256(data).hexdigest())
            self.assertEqual(receipt['bytes'],len(data))
            self.assertEqual(receipt['gzip_sha256'],d.digest(payload))
            self.assertEqual(receipt['gzip_bytes'],payload.stat().st_size)
            self.assertLess(sum(p.stat().st_size for p in root.iterdir()),len(data))

    def test_reject_bad_proof_or_expansion(self):
        import gzip
        with tempfile.TemporaryDirectory() as tmp:
            payload=Path(tmp)/'proof'
            data=b'a'*2048
            good=gzip.compress(data)
            for bad in (good[:-1],good+b'junk',good+good,gzip.compress(b'b'*2048),gzip.compress(data*128)):
                payload.write_bytes(bad)
                with self.assertRaises(s.DiagnosticError):
                    d.verify_gzip(payload,len(data),d.hashlib.sha256(data).hexdigest(),d.Deadline())

    def test_changed_or_over_budget_trace_keeps_original(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            source=root/'stdout.txt'
            source.write_bytes(b'{}')
            for decoded,limit in (({'changed':1},d.RENDER_TOTAL),({},3)):
                with patch.object(d,'RENDER_TOTAL',limit),self.assertRaises(s.DiagnosticError):
                    d.save_trace(root,root,source,decoded,'canonical',{},d.Deadline())
                self.assertEqual(list(root.iterdir()),[source])
                self.assertEqual(source.read_bytes(),b'{}')

    def test_final_inventory_size_is_checked_after_all_metadata_writes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);result=dict(complete=True,verdict='pending review');runs=[]
            def oversize_inventory(output,deadline=None):
                (output/'inventory.json').write_bytes(b'x'*1024)
            with patch.object(d,'inventory',side_effect=oversize_inventory),patch.object(d,'RENDER_FILE',1000):
                with self.assertRaises(s.DiagnosticError):d.finalize_metadata(root,runs,result,d.Deadline())
            saved=json.loads((root/'result.json').read_text())
            self.assertFalse(saved['complete'])
            self.assertEqual(saved['verdict'],'inconclusive')

    def test_ownership_success_returns_both_witnesses_to_owner(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);directory=root/'finalization';directory.mkdir()
            owner=f'{os.getuid()}:{os.getgid()}'
            with patch.object(d.os,'geteuid',return_value=0),patch.object(d.legacy,'resource_proof',return_value=dict(nofile=1024)), \
                 patch.object(d,'ownership_targets',return_value=[os.sys.executable,'-c','pass']),patch.object(d.os,'chown') as chown:
                self.assertEqual(d.ownership_supervisor(root,directory,owner,d.Deadline(d.time.monotonic_ns()+10**10),'c'*32),0)
            self.assertEqual(json.loads((directory/'root-wait.json').read_text())['status'],0)
            self.assertEqual([c.args[0].name for c in chown.call_args_list],['root-after.json','root-group.json','root-wait.json'])

    def test_ownership_cleanup_is_contained_and_preserves_real_exit(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            with patch.object(d,'ownership_command',return_value=[os.sys.executable,'-c','raise SystemExit(7)']):
                with self.assertRaises(s.DiagnosticError):d.ownership_cleanup(root,d.Deadline())
            proof=json.loads((root/'ownership.json').read_text())
            self.assertEqual(proof['exit_code'],7)
            self.assertTrue(proof['outer_cleanup_complete'])
            self.assertTrue((root/'finalization'/'exit.json').exists())

    def test_empty_source_graph_and_text_binaries_cannot_reach_smoke(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);binary=root/'binary';binary.write_bytes(b'not ELF');overlay=root/'overlay'
            files={}
            for name in d.OVERLAY_FILES:
                p=overlay/name;p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(b'overlay');files[name]=s.digest(p)
            manifest=dict(schema_version=1,overlay_root=str(overlay),overlay_files=files,members={str(binary):s.digest(binary)},
                          sources={side:dict(source_sha=sha,source_file_hashes={}) for side,sha in d.SOURCES.items()},binaries={},builds={})
            for variant in ('original','marked'):
                for side in d.SOURCES:
                    key=variant+'-'+side.lower()
                    manifest['binaries'][key]=dict(path=str(binary),sha256=s.digest(binary),runtime_libraries={})
                    manifest['builds'][key]=dict(source_file_hashes={} if variant=='original' else dict(files),
                       executable_sha256=s.digest(binary),command=d.BUILD_COMMAND,feature_args=[],rustc_vv='release: 1.98.1\nhost: x86_64-unknown-linux-gnu',
                       environment={'CARGO_INCREMENTAL':'0','RUSTFLAGS':None})
            p=root/'manifest.json';p.write_text(json.dumps(manifest))
            with patch.object(d.sys,'platform','darwin'),patch.object(d,'qualify_recorders') as qualify:
                with self.assertRaises(s.DiagnosticError):d.run(p,root/'output')
                qualify.assert_not_called()

    def test_measured_cpu_renders_exact_b1_windows_not_whole_process(self):
        commands=d.cpu_window_commands('/tmp/capture',10,[1_150_000_000,1_300_000_000])
        for command in commands.values():
            self.assertEqual(command[command.index('--time')+1],'1.150000000,1.300000000')
            self.assertEqual(command[command.index('--pid')+1],'10')
        no_samples=d.measured_cpu_quality("# Samples: 1 of event 'cpu-clock:u'\n"+' 100.00% app [.] outside_b1',sample('1.200000000','cpu-clock:u','7fff outside_b1 (app)'),0)
        self.assertFalse(no_samples['attribution_complete'])
        self.assertEqual(no_samples['verdict'],'inconclusive')
        missing_chain=d.measured_cpu_quality("# Samples: 1 of event 'cpu-clock:u'\n"+' 100.00% app [.] measured_hook',sample('1.200000000','cpu-clock:u','7fff [unknown] (app)'),1)
        self.assertFalse(missing_chain['attribution_complete'])

    def test_cpu_annotation_requires_per_repetition_measured_symbol_evidence(self):
        rep=d.validate_observations(self.metadata(),self.events(),d.SOURCES['A'],0,10)
        summary=dict(category='cpu',window_ns=[90,160],thread_lifetimes_ns={str(t):[90,160] for t in (10,11,12)},
                     samples=[dict(stamp=125,event='cpu-clock:u')],measured_cpu=[])
        with self.assertRaises(s.DiagnosticError):d.annotate_trace(summary,[rep])
        quality=d.measured_cpu_quality("# Samples: 1 of event 'cpu-clock:u'\n"+' 100.00% app [.] measured_hook',sample('1.200000000','cpu-clock:u','7fff measured_hook (app)'),1)
        summary['measured_cpu']=[dict(window_ns=rep['window_ns'],sample_count=1,**quality)]
        result=d.annotate_trace(summary,[rep])
        self.assertEqual(result['repetitions'][0]['symbol_rows'][0]['row'],' 100.00% app [.] measured_hook')
        self.assertTrue(result['repetitions'][0]['attribution_complete'])

    def test_failed_run_restores_donor_helper_functions(self):
        before_budget,before_supervise=d.legacy.budget_breach,d.legacy.supervise
        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(d.sys,'platform','darwin'):
                with self.assertRaises(s.DiagnosticError):d.run(Path(tmp)/'missing',Path(tmp)/'output')
        self.assertIs(d.legacy.budget_breach,before_budget)
        self.assertIs(d.legacy.supervise,before_supervise)

    def test_failed_supervisor_restores_donor_helper_functions(self):
        before_budget,before_supervise=d.legacy.budget_breach,d.legacy.supervise
        with patch.object(d.legacy,'qualified_supervisor',side_effect=s.DiagnosticError('expected fixture failure')):
            with self.assertRaises(s.DiagnosticError):d.qualified_supervisor('proof','directory','output',['true'],d.Deadline())
        self.assertIs(d.legacy.budget_breach,before_budget)
        self.assertIs(d.legacy.supervise,before_supervise)

    def test_host_snapshots_include_competition_governor_device_and_runner(self):
        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(d,'base_host_snapshot',return_value={'affinity':[0,1,2,3]}):
                snapshot=d.host_snapshot(tmp)
            self.assertIn('competing_processes',snapshot)
            self.assertIn('governors',snapshot)
            self.assertEqual(snapshot['temporary_device'],os.stat(tmp).st_dev)
            self.assertIn('runner_identity',snapshot)

    def test_snapshot_rejects_wrong_pinned_source_without_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            output=Path(tmp)/'source.json'
            with patch.object(d,'git',return_value='0'*40):
                with self.assertRaises(s.DiagnosticError):d.snapshot_source(tmp,'A',output)
            self.assertFalse(output.exists())

    def test_budget_retains_raw_and_render_postexit_overshoot(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);p=root/'cpu.data'
            p.write_bytes(b'12345')
            with patch.dict(d.RAW_LIMITS,{'cpu.data':4}):self.assertIsNotNone(d.budget_breach(root,root))
            p.unlink();p=root/'stderr.txt';p.write_bytes(b'12345')
            with patch.object(d,'RENDER_FILE',4):self.assertIsNotNone(d.budget_breach(root,root))

    def test_marked_controls_report_observer_perturbation(self):
        runs=[]
        for planned in d.sequence()[:10]:
            rows=d.parse_native(self.native())
            if planned['phase']=='marked':
                for row in rows:row['ops_s']*=0.5;row['p99_us']*=2
            runs.append(dict(planned,rows=rows,exit_code=0))
        summary=d.summarize_controls(runs)
        self.assertEqual(summary['observer_controls'][d.CELLS[0]]['A']['ops_s_ratio'],0.5)
        self.assertEqual(summary['observer_controls'][d.CELLS[0]]['B']['mean_repetition_p99_ratio'],2)

    def provenance_fixture(self,root):
        sources={};snapshots={};roots={};overlay=root/'overlay';evidence=root/'evidence';evidence.mkdir()
        for name in d.OVERLAY_FILES:
            p=overlay/name;p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(b'identical overlay '+name.encode())
        library=root/'libfixture.so';library.write_bytes(b'runtime library')
        for side in ('A','B'):
            tree=root/side;tree.mkdir();roots[side]=tree
            subprocess.run(['git','init','--initial-branch','fixture',str(tree)],check=True,capture_output=True)
            for name,content in {d.OVERLAY_FILES[0]:b'original bench','production.rs':side.encode(),'Cargo.toml':b'fixture','Cargo.lock':b'fixture lock'}.items():
                p=tree/name;p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(content)
            subprocess.run(['git','-C',str(tree),'add','.'],check=True,capture_output=True)
            subprocess.run(['git','-C',str(tree),'-c','user.name=Fixture','-c','user.email=fixture@example.invalid',
                            '-c','commit.gpgsign=false','commit','-m','test: immutable source fixture'],check=True,capture_output=True)
            sources[side]=d.git(tree,'rev-parse','HEAD')
        with patch.dict(d.SOURCES,sources,clear=True):
            for side in sources:
                path=evidence/f'source-{side.lower()}.json';d.snapshot_source(roots[side],side,path)
                snapshots[side]=json.loads(path.read_text())
        args=dict(evidence=str(evidence),overlay=str(overlay),source_a=str(evidence/'source-a.json'),source_b=str(evidence/'source-b.json'),
                  output=str(evidence/'manifest.json'))
        elf=b'\x7fELF\x02\x01\x01'+b'\0'*11+b'\x3e\x00'+b'fixture'
        for variant in ('original','marked'):
            for side in sources:
                key=variant+'-'+side.lower();binary=evidence/key;binary.write_bytes(elf+key.encode());args[key.replace('-','_')]=str(binary)
                expected=dict(snapshots[side]['source_file_hashes'])
                if variant=='marked':expected.update({name:s.digest(overlay/name) for name in d.OVERLAY_FILES})
                artifact=dict(reason='compiler-artifact',fresh=False,executable=str(roots[side]/'target'/key),
                              target=dict(name='wal_write_path',kind=['bench'],crate_types=['bin'],test=False,src_path=str(roots[side]/d.OVERLAY_FILES[0])),
                              profile=dict(opt_level='3',debuginfo=0,debug_assertions=False,overflow_checks=False,test=True),features=[])
                (evidence/f'build-{key}.jsonl').write_text(json.dumps(artifact)+'\n'+json.dumps(dict(reason='build-finished',success=True))+'\n')
                (evidence/f'build-{key}.stderr').write_text('');(evidence/f'build-{key}.exit').write_text('0\n')
                proof=dict(command=d.BUILD_COMMAND,feature_args=[],rustc_vv='release: 1.98.1\nhost: x86_64-unknown-linux-gnu',cargo_v='cargo 1.98.1',
                           environment=dict(CARGO_INCREMENTAL='0',RUSTFLAGS=None,CARGO_TARGET_DIR=str(roots[side]/'target')),
                           source_root=str(roots[side]),source_file_hashes=expected,cargo_executable=artifact['executable'],executable_sha256=s.digest(binary),
                           clean_command=None if variant=='original' else ['cargo','clean','-p','prkdb','--release','--target-dir',str(roots[side]/'target')])
                if variant=='marked':
                    for suffix,contents in [('stdout',''),('stderr','Removed package fixture\n'),('exit','0\n')]:
                        (evidence/f'build-{key}.clean.{suffix}').write_text(contents)
                (evidence/f'build-{key}.proof.json').write_text(json.dumps(proof))
        for side in sources:
            for name in d.OVERLAY_FILES:
                p=roots[side]/name;p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes((overlay/name).read_bytes())
        return sources,argparse.Namespace(**args),library

    def test_ownership_prunes_runtime_before_recursive_chown(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);(root/'runtime').mkdir();(root/'finalization').mkdir();(root/'cpu.data').write_bytes(b'raw')
            (root/'finalization/root-before.json').touch()
            argv=d.ownership_targets(root,'1000:1000')
            self.assertNotIn(str(root/'runtime'),argv)
            self.assertIn(str(root/'cpu.data'),argv)
            self.assertIn(str(root/'finalization/root-before.json'),argv)
            self.assertNotIn(str(root/'finalization'),argv)

    def test_interval_analysis_obeys_nonresetting_operation_deadline(self):
        rep=d.validate_observations(self.metadata(),self.events(),d.SOURCES['A'],0,10)
        trace=dict(category='syscalls',window_ns=[90,160],thread_lifetimes_ns={str(t):[90,160] for t in (10,11,12)},pairs=[])
        with self.assertRaises(s.DiagnosticError):d.annotate_trace(trace,[rep],d.Deadline(1))

    def test_cpu_report_ignores_other_event_symbol_weights(self):
        report="# Samples: 2 of event 'cpu-clock:u'\n 50.00% app [.] hook\n 50.00% [unknown] [.] 0xffff\n# Samples: 1 of event 'sched:sched_process_fork'\n 100.00% [unknown] [.] 0xffff"
        quality=d.cpu_quality(report,sample('1.200000000','cpu-clock:u','7fff hook (app)'))
        self.assertEqual(quality['unresolved_weight_pct'],50)
        self.assertEqual(len(quality['symbol_rows']),2)

    def test_archived_stale_marked_artifact_cannot_qualify(self):
        # Run38569346117: originals fresh=false; both marked artifacts
        # fresh=true, with unchanged copied executable content.
        with tempfile.TemporaryDirectory() as tmp:
            sources,args,library=self.provenance_fixture(Path(tmp))
            real_run=subprocess.run
            result=SimpleNamespace(returncode=0,stdout=f'libfixture => {library} (0x0)\n',stderr='')
            def fixture_run(argv,*pos,**kw):return result if argv[0]=='ldd' else real_run(argv,*pos,**kw)
            log=Path(args.evidence)/'build-marked-a.jsonl'
            messages=[json.loads(line) for line in log.read_text().splitlines()];messages[0]['fresh']=True
            log.write_text('\n'.join(json.dumps(m) for m in messages)+'\n')
            with patch.dict(d.SOURCES,sources,clear=True),patch.object(d.subprocess,'run',side_effect=fixture_run):
                with self.assertRaisesRegex(s.DiagnosticError,'fresh|recompiled'):d.build_manifest(args)
                messages[0]['fresh']=False;log.write_text('\n'.join(json.dumps(m) for m in messages)+'\n')
                Path(args.marked_a).write_bytes(Path(args.original_a).read_bytes())
                proof=Path(args.evidence)/'build-marked-a.proof.json';fields=json.loads(proof.read_text())
                fields['executable_sha256']=s.digest(args.marked_a);proof.write_text(json.dumps(fields))
                with self.assertRaisesRegex(s.DiagnosticError,'marked.*original|original.*marked'):d.build_manifest(args)

    def test_marked_clean_provenance_is_required_and_scoped(self):
        with tempfile.TemporaryDirectory() as tmp:
            sources,args,library=self.provenance_fixture(Path(tmp))
            real_run=subprocess.run
            result=SimpleNamespace(returncode=0,stdout=f'libfixture => {library} (0x0)\n',stderr='')
            def fixture_run(argv,*pos,**kw):return result if argv[0]=='ldd' else real_run(argv,*pos,**kw)
            proof=Path(args.evidence)/'build-marked-a.proof.json';saved=proof.read_bytes()
            with patch.dict(d.SOURCES,sources,clear=True),patch.object(d.subprocess,'run',side_effect=fixture_run):
                fields=json.loads(saved);fields['clean_command'][-1]='/another/task/target';proof.write_text(json.dumps(fields))
                with self.assertRaisesRegex(s.DiagnosticError,'clean'):d.build_manifest(args)
                proof.write_bytes(saved)
                exit_path=Path(args.evidence)/'build-marked-a.clean.exit';exit_path.write_text('1\n')
                with self.assertRaisesRegex(s.DiagnosticError,'clean'):d.build_manifest(args)
                exit_path.write_text('0\n')
                clean_stderr=Path(args.evidence)/'build-marked-a.clean.stderr';clean_stderr.unlink()
                with self.assertRaises(s.DiagnosticError):d.build_manifest(args)

    def test_archived_cargo_harness_false_bench_artifact_contract(self):
        # Exact target/profile shape retained from the qualified Linux artifact:
        # actions-38374274969/artifacts/original/base-build.jsonl. Cargo profile
        # marks a bench as test=true while harness=false is target.test=false.
        with tempfile.TemporaryDirectory() as tmp:
            sources,args,library=self.provenance_fixture(Path(tmp))
            real_run=subprocess.run
            result=SimpleNamespace(returncode=0,stdout=f'libfixture => {library} (0x0)\n',stderr='')
            def fixture_run(argv,*pos,**kw):return result if argv[0]=='ldd' else real_run(argv,*pos,**kw)
            with patch.dict(d.SOURCES,sources,clear=True),patch.object(d.subprocess,'run',side_effect=fixture_run):
                d.build_manifest(args)
                manifest=json.loads(Path(args.output).read_text())
                self.assertTrue(manifest['builds']['original-a']['compiler_artifact']['profile']['test'])
                self.assertFalse(manifest['builds']['original-a']['compiler_artifact']['target']['test'])
                log=Path(args.evidence)/'build-original-a.jsonl';saved=log.read_text()
                messages=[json.loads(line) for line in saved.splitlines()]
                messages[0]['profile']['test']=False;log.write_text('\n'.join(json.dumps(m) for m in messages)+'\n')
                with self.assertRaises(s.DiagnosticError):d.verify_manifest(manifest)
                messages[0]['profile']['test']=True;messages[0]['target']['test']=True
                log.write_text('\n'.join(json.dumps(m) for m in messages)+'\n')
                with self.assertRaises(s.DiagnosticError):d.verify_manifest(manifest)

    def test_runtime_library_aliases_are_canonicalized_before_sealing(self):
        with tempfile.TemporaryDirectory() as tmp:
            sources,args,library=self.provenance_fixture(Path(tmp))
            alias=Path(tmp)/'loader-link.so';alias.symlink_to(library)
            result=SimpleNamespace(returncode=0,stdout=f'loader => {alias} (0x0)\n',stderr='')
            real_run=subprocess.run
            def fixture_run(argv,*pos,**kw):return result if argv[0]=='ldd' else real_run(argv,*pos,**kw)
            with patch.dict(d.SOURCES,sources,clear=True),patch.object(d.subprocess,'run',side_effect=fixture_run):
                d.build_manifest(args);manifest=json.loads(Path(args.output).read_text())
                self.assertEqual(set(manifest['binaries']['original-a']['runtime_libraries']),{str(library.resolve())})
                d.verify_seal(manifest,d.seal_manifest(manifest))

    def test_complete_provenance_graph_revalidated_then_sealed(self):
        with tempfile.TemporaryDirectory() as tmp:
            sources,args,library=self.provenance_fixture(Path(tmp))
            result=SimpleNamespace(returncode=0,stdout=f'libfixture => {library} (0x0)\n',stderr='')
            real_run=subprocess.run
            def fixture_run(argv,*pos,**kw):
                return result if argv[0]=='ldd' else real_run(argv,*pos,**kw)
            with patch.dict(d.SOURCES,sources,clear=True),patch.object(d.subprocess,'run',side_effect=fixture_run):
                d.build_manifest(args)
                manifest=json.loads(Path(args.output).read_text());d.verify_manifest(manifest)
                seal=d.seal_manifest(manifest);d.verify_seal(manifest,seal)
                broken=copy.deepcopy(manifest);broken['sources']['A']['source_file_hashes'].pop('production.rs')
                with self.assertRaises(s.DiagnosticError):d.verify_manifest(broken)
                source_path=Path(manifest['source_paths']['A']);saved=source_path.read_bytes()
                source=json.loads(saved);source['source_file_hashes'].pop('production.rs');source_path.write_text(json.dumps(source))
                with self.assertRaises(s.DiagnosticError):d.verify_manifest(manifest)
                source_path.write_bytes(saved)
                proof=Path(args.evidence)/'build-original-a.proof.json';saved=proof.read_bytes()
                fields=json.loads(saved);fields['executable_sha256']='0'*64;proof.write_text(json.dumps(fields))
                with self.assertRaises(s.DiagnosticError):d.verify_manifest(manifest)
                with self.assertRaises(s.DiagnosticError):d.verify_seal(manifest,seal)
                proof.write_bytes(saved)
                binary=Path(args.original_a);binary.write_bytes(b'not ELF')
                with self.assertRaises(s.DiagnosticError):d.verify_manifest(manifest)

class RecorderOnlyTests(unittest.TestCase):
    @contextmanager
    def native_fixture(self, output, failed_category=None, cleanup_error=None, raw_cap=False):
        ordinary={'pid':100,'uid':1000,'gid':1000}
        calls=[]
        def execute(command,env,directory,root,deadline,privileged=False):
            self.assertTrue(privileged)
            self.assertEqual(root,output)
            self.assertLessEqual(deadline.timeout(),120)
            self.assertIn('smoke-target',command)
            self.assertNotIn('cargo',command)
            calls.append((directory.name,deadline))
            (directory/'stdout.txt').write_text('recorded prefix\n')
            (directory/'stderr.txt').write_text('')
            (directory/'smoke-thread.json').write_text(json.dumps(dict(tid=101,names=['tokio-smoke','prkdb-wal-smoke'])))
            (directory/(directory.name.removeprefix('qualify-')+'.data')).write_bytes(b'raw prefix')
        def render(category,directory,root,ordinary_path,deadline,proof):
            self.assertEqual(proof,ordinary)
            self.assertEqual(json.loads(ordinary_path.read_text()),ordinary)
            self.assertIs(deadline,calls[-1][1])
            if category==failed_category:raise s.DiagnosticError(category+' fixture qualification failed')
            return dict(thread_ids=[100,101],thread_names={'101':['tokio-smoke','prkdb-wal-smoke']},
                        native_pid=100,pairs=[dict(name=name) for name in d.SYSCALLS],
                        offcpu=[1],wakeup_to_run=[1])
        def cleanup(root,deadline):
            self.assertEqual(root,output)
            if calls:self.assertEqual(deadline.end_ns-calls[0][1].end_ns,60*10**9)
            d.dump(root/'ownership.json',dict(qualified_cleanup=cleanup_error is None))
            if cleanup_error:raise s.DiagnosticError(cleanup_error)
        with ExitStack() as stack:
            mocks={}
            for name in ('verify_manifest','seal_manifest','verify_seal','collect_manifest','build_manifest',
                         'snapshot_source','sequence','environment','parse_native'):
                mocks[name]=stack.enter_context(patch.object(d,name,side_effect=AssertionError(name+' forbidden')))
            for name in ('Popen','run','check_output'):
                mocks['subprocess.'+name]=stack.enter_context(patch.object(d.subprocess,name,side_effect=AssertionError(name+' forbidden')))
            stack.enter_context(patch.object(d.sys,'platform','linux'))
            mocks['preflight']=stack.enter_context(patch.object(d.legacy,'preflight',return_value={'host':{'affinity':[0,1,2,3]}}))
            stack.enter_context(patch.object(d.legacy,'resource_proof',return_value=ordinary))
            mocks['proc_identity']=stack.enter_context(patch.object(d.legacy,'proc_identity',return_value=ordinary))
            mocks['validate_identity']=stack.enter_context(patch.object(d.legacy,'validate_identity'))
            stack.enter_context(patch.object(d,'host_snapshot',return_value={'host':'fixture'}))
            stack.enter_context(patch.object(d,'cpu_frequency_limit',return_value={'qualified':True}))
            mocks['execute']=stack.enter_context(patch.object(d,'execute',side_effect=execute))
            mocks['render_category']=stack.enter_context(patch.object(d,'render_category',side_effect=render))
            mocks['ownership_cleanup']=stack.enter_context(patch.object(d,'ownership_cleanup',side_effect=cleanup))
            if raw_cap:stack.enter_context(patch.dict(d.RAW_LIMITS,{'cpu.data':1}))
            yield mocks,calls

    def test_recorder_only_cli_has_no_manifest_or_source_arguments(self):
        with patch.object(d,'qualify_recorders_only',create=True,return_value={'complete':True}) as qualify,\
             patch.object(d.sys,'argv',['diagnostic','qualify-recorders','--output','qualification']),\
             patch.object(d.sys,'stdout',io.StringIO()),patch.object(d.sys,'stderr',io.StringIO()):
            try:code=d.main()
            except SystemExit as error:self.fail('recorder-only CLI rejected: '+str(error))
            self.assertEqual(code,0)
            qualify.assert_called_once_with('qualification')

    def test_recorder_only_qualifies_three_chains_without_build_or_database(self):
        self.assertTrue(hasattr(d,'qualify_recorders_only'),'explicit recorder-only entry point missing')
        donor=(d.legacy.budget_breach,d.legacy.supervise)
        with tempfile.TemporaryDirectory() as tmp:
            output=Path(tmp).resolve()/'output'
            with self.native_fixture(output) as (mocks,calls):
                result=d.qualify_recorders_only(output)
                self.assertEqual([name for name,_ in calls],['qualify-cpu','qualify-syscalls','qualify-scheduler'])
                self.assertTrue(all(deadline is calls[0][1] for _,deadline in calls))
                self.assertEqual(mocks['render_category'].call_count,3)
                mocks['preflight'].assert_called_once_with(output/'runtime')
                mocks['validate_identity'].assert_called_once()
                mocks['ownership_cleanup'].assert_called_once()
                for name,mock in mocks.items():
                    if name not in ('preflight','proc_identity','validate_identity','execute','render_category','ownership_cleanup'):
                        mock.assert_not_called()
            self.assertTrue(result['complete'])
            self.assertEqual(result['mode'],'recorder-qualification')
            self.assertFalse(result['build_provenance_checked'])
            self.assertTrue(result['qualification_only'])
            self.assertEqual(result['benchmark_invocations'],0)
            self.assertEqual(json.loads((output/'runs.json').read_text()),[])
            self.assertEqual(set(json.loads((output/'qualification.json').read_text())),{'cpu','syscalls','scheduler'})
            self.assertFalse((output/'manifest.json').exists())
            self.assertFalse((output/'schedule.json').exists())
            saved=json.loads((output/'deadline.json').read_text())
            self.assertEqual(saved['operation_seconds'],1140)
            self.assertEqual(saved['finalization_reserve_seconds'],60)
            self.assertEqual(saved['per_command_seconds'],120)
            self.assertTrue((output/'inventory.json').exists())
            with self.assertRaisesRegex(s.DiagnosticError,'fresh output'):d.qualify_recorders_only(output)
        self.assertEqual((d.legacy.budget_breach,d.legacy.supervise),donor)

    def test_recorder_only_failed_chain_retains_prefix_and_prior_qualifications(self):
        self.assertTrue(hasattr(d,'qualify_recorders_only'),'explicit recorder-only entry point missing')
        for index,category in enumerate(('cpu','syscalls','scheduler')):
            with self.subTest(category=category),tempfile.TemporaryDirectory() as tmp:
                output=Path(tmp).resolve()/'output'
                with self.native_fixture(output,failed_category=category) as (mocks,calls):
                    with self.assertRaisesRegex(s.DiagnosticError,category+' fixture'):d.qualify_recorders_only(output)
                    mocks['ownership_cleanup'].assert_called_once()
                self.assertEqual(len(calls),index+1)
                self.assertEqual((output/('qualify-'+category)/'stdout.txt').read_text(),'recorded prefix\n')
                saved=json.loads((output/'result.json').read_text())
                self.assertFalse(saved['complete']);self.assertEqual(saved['benchmark_invocations'],0)
                self.assertIn(category+' fixture',saved['error'])
                self.assertTrue((output/'inventory.json').exists())
                if index:
                    qualified=json.loads((output/'qualification.json').read_text())
                    self.assertEqual(len(qualified),index)
                    self.assertNotIn(category,qualified)

    def test_recorder_only_cap_or_cleanup_failure_cannot_complete(self):
        self.assertTrue(hasattr(d,'qualify_recorders_only'),'explicit recorder-only entry point missing')
        for reason in ('raw cap','cleanup'):
            with self.subTest(reason=reason),tempfile.TemporaryDirectory() as tmp:
                output=Path(tmp).resolve()/'output'
                with self.native_fixture(output,raw_cap=reason=='raw cap',
                                         cleanup_error='ownership fixture failure' if reason=='cleanup' else None):
                    with self.assertRaises(s.DiagnosticError):d.qualify_recorders_only(output)
                saved=json.loads((output/'result.json').read_text())
                self.assertFalse(saved['complete']);self.assertEqual(saved['verdict'],'inconclusive')
                self.assertEqual(saved['benchmark_invocations'],0)
                self.assertTrue((output/'qualify-cpu'/'cpu.data').exists())
                self.assertTrue((output/'ownership.json').exists())
                self.assertIn('finalization_error' if reason=='raw cap' else 'cleanup_error',saved)

    def test_recorder_only_preflight_or_partial_qualification_cannot_complete(self):
        self.assertTrue(hasattr(d,'qualify_recorders_only'),'explicit recorder-only entry point missing')
        for partial in (None,{},dict(cpu=dict(qualified=True)),
                        {category:dict(qualified=category!='scheduler') for category in ('cpu','syscalls','scheduler')}):
            with self.subTest(partial=partial),tempfile.TemporaryDirectory() as tmp:
                output=Path(tmp).resolve()/'output'
                with self.native_fixture(output) as (mocks,_),patch.object(d,'qualify_recorders',return_value=partial) as qualify:
                    if partial is None:mocks['preflight'].side_effect=s.DiagnosticError('preflight fixture failure')
                    with self.assertRaises(s.DiagnosticError):d.qualify_recorders_only(output)
                    mocks['ownership_cleanup'].assert_called_once()
                    if partial is None:
                        mocks['proc_identity'].assert_not_called();qualify.assert_not_called()
                saved=json.loads((output/'result.json').read_text())
                self.assertFalse(saved['complete']);self.assertEqual(saved['benchmark_invocations'],0)
                self.assertTrue((output/'inventory.json').exists())

    def test_manifest_modes_still_reject_missing_manifest_before_native_setup(self):
        for qualification_only in (False,True):
            with self.subTest(qualification_only=qualification_only),tempfile.TemporaryDirectory() as tmp:
                root=Path(tmp)
                with patch.object(d.sys,'platform','darwin'),patch.object(d.legacy,'preflight') as preflight,\
                     patch.object(d,'qualify_recorders') as qualify,patch.object(d,'sequence') as schedule:
                    with self.assertRaises(s.DiagnosticError):d.run(root/'missing-manifest',root/'output',qualification_only)
                    preflight.assert_not_called();qualify.assert_not_called();schedule.assert_not_called()
            with patch.object(d.sys,'argv',['diagnostic','qualify' if qualification_only else 'run','--output','output']),\
                 patch.object(d.sys,'stderr',io.StringIO()):
                with self.assertRaises(SystemExit) as error:d.main()
                self.assertEqual(error.exception.code,2)

if __name__=='__main__': unittest.main()
