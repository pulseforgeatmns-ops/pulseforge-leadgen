"""Compare named tests and counts, retaining raw attempts in the run directory."""
from collections import Counter
from pathlib import Path
import re
import sys

out = Path(sys.argv[1])


def inspect(label, expected=None):
    lines = (out/(label+'.log')).read_text().splitlines()
    status = re.compile(r'^\s*(ok|not ok) \d+ - (.*?)(?: # (SKIP|TODO)(?: (.*))?)?$')
    names = Counter((m[1], m[2], m[3], m[4]) for line in lines if (m := status.match(line)))
    counts = {m[1]: int(m[2]) for line in lines if (m := re.fullmatch(
        r'# (tests|pass|fail|cancelled|skipped|todo) (\d+)', line))}
    if expected is not None:
        assert counts['pass'] == expected, (label, counts)
    assert all(counts[k] == 0 for k in ('fail','cancelled','skipped')), (label, counts)
    print(label, counts)
    return names


assert inspect('living-first',140) == inspect('living-second',140)
assert inspect('affected-g') == inspect('affected-h')
inspect('readiness',14)
inspect('company-contract',3)
