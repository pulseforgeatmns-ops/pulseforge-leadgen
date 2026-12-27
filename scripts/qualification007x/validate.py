"""Verify the saved 007X runs without rerunning the suite or contacting a service."""
import collections
import hashlib
import json
from pathlib import Path
import re
import sys

here = Path(__file__).resolve().parent
root = Path(sys.argv[1])
pins = [
    "14647b93246c087cde707082ebe0621ed077a1f2 650bbd35258bac9bc163e876012dd6321ca4d3de",
    "7ed192125a6c878a4f9fd431b6c53229bf823ee0 5ced7772efefacf0a865f2b87e4794c26f69cc55",
]


def require(condition, why):
    if not condition:
        raise ValueError(why)


def read(file):
    return json.loads(file.read_text())


def tap(file, count, suites=0):
    data = file.read_text()
    for key, value in dict(tests=count, suites=suites, fail=0, pass_count=count, skipped=0, cancelled=0, todo=0).items():
        key = key.replace("pass_count", "pass")
        require(re.findall(rf"^# {key} (\d+)$", data, re.M) == [str(value)], f"{file} {key}")
    require(not re.search(r"^\s*not ok\b|^Bail out!", data, re.M), f"failure in {file}")
    return float(re.findall(r"^# duration_ms ([\d.]+)$", data, re.M)[-1])


def inventory():
    data = (root / "affected.log").read_text()
    stack, names = [], []
    for match in re.finditer(r"^( *)# Subtest: (.+)$", data, re.M):
        depth = len(match[1]) // 4
        require(depth <= len(stack), "missing parent")
        stack = stack[:depth] + [match[2]]
        names.append(" > ".join(stack))
    (root / "observed-007w.json").write_text(json.dumps(names, indent=2) + "\n")
    expected = here / "expected-007w.json"
    require(hashlib.sha256(expected.read_bytes()).hexdigest() ==
            "2d0cf0da0eef5b6f5567a5f6c4701df3b15bcab961497ded20b3a6a1bf97e413", "W reference inventory changed")
    require(collections.Counter(names) == collections.Counter(read(expected)), "W case path or multiplicity change")
    return dict(paths=len(names), cases=226, suites=8, ms=tap(root / "affected.log", 226, 8),
                legacyDDLTraceRecords=json.loads(re.search(r"007W_LEGACY_NON_NAVIGATION_DDL (\{.*\})", data)[1]))


def journey(width):
    path = root / f"w{width}"
    elapsed = tap(root / f"w{width}.log", 1)
    starts = read(path / "starts.json")
    results = read(path / "restricted.json")
    clean = read(path / "cleanup.json")
    checks = read(path / "checks.json")
    renders = read(path / "renders.json")
    rows = read(path / "fingerprints.json")
    trace = [json.loads(line) for line in (path / "runtime-queries.jsonl").read_text().splitlines()]
    sql = [q for q in trace if "digest" in q]
    errors = [q for q in trace if "sqlstate" in q]
    tags = [q for q in trace if "command" in q]
    require(results["width"] == width and results["postgres"].startswith("18.7 "), "target mismatch")
    require(len(starts) == 2 and starts[0]["pid"] != starts[1]["pid"], "missing restart")
    for start in starts:
        require(start["ready"] and len(start["phases"]) == 7 and start["phases"][-1][0] == "complete"
                and all(outcome == "succeeded" for _, outcome in start["phases"]), "startup")
    require([c["check"]["label"] for c in checks] == ["before", "before-stop", "after-restart", "after"], "policy probes")
    protected = read(path / "restricted-identity.json")["protectedTables"]
    for item in checks:
        check = item["check"]
        require(check["role"] == dict(role="pulseforge_runtime", login="pulseforge_runtime",
                                     can_create=False, any_create=False)
                and check["readOnly"] == "on" and check["transports"] == 0, "runtime boundary")
        require(len(item["denials"]) == 10 and item["denials"] == dict.fromkeys(protected, "42501"), "denials")
    require(len(sql) == results["queries"] and sql and not any(q["ddl"] for q in sql), "runtime DDL")
    require(errors == results["errorsSQL"] and all(e["sqlstate"] in ("42P01", "42703")
            and not e["route"].endswith("/ask") for e in errors), "SQL failures")
    require({q["command"] for q in tags} <= {"SELECT", "BEGIN", "SET", "ROLLBACK", "COMMIT", "SHOW",
                                              "UPDATE", "INSERT", "DELETE"}, "unexpected SQL command")
    require({q["seq"] for q in sql} == {q["seq"] for q in tags + errors}, "incomplete SQL trace")
    require(collections.Counter(q["status"] for q in trace if "status" in q and q["route"].endswith("/workspace/ask"))
            == {200: 28, 403: 4, 409: 2}, "navigation and refusal inventory")
    require(collections.Counter(r["tenantId"] for r in renders if r["status"] == "surface_rendered")
            == {"1": 6, "10": 6}, "receipt inventory")
    marker = next(i for i, row in enumerate(rows) if row["label"] == "both-loaded")
    require(rows[-1]["label"] == "stopped" and len(rows[marker:]) >= 30
            and len({row["digest"] for row in rows[marker:]}) == 1, "rows or xmin changed")
    require(all(row["count"] == 220 and len(row["outbound"]) == 9
                and not any(row["outbound"].values()) for row in rows), "table coverage or outbound")
    require(clean == dict(stops=[dict(exit=None, signal="SIGTERM")]*2, ownerClosed=True, runtimeClosed=True,
                          postmasterActive=False, clusterRemoved=True, lockReleased=True, errors=[]), "cleanup")
    writes = collections.Counter()
    for cmd in read(path / "commands.json"):
        for table in cmd["targets"]:
            writes[table] += cmd["affected"]
    return dict(ms=elapsed, postgres=results["postgres"], chromium=results["chromium"], width=width,
                height=results["height"], starts=2, protectedDenials=40, renders=len(renders),
                sql=len(sql), ddl=0, affectedRows=dict(writes), rowSnapshots=len(rows[marker:]),
                fingerprint=rows[marker]["digest"], blockedStylesheets=len(results["blocked"]),
                optionalReadErrors=collections.Counter(e["sqlstate"] + " " + e["tables"][0] for e in errors))


for label in ("control", "w1440", "w900", "affected"):
    require((root / (label + ".exit")).read_text().strip() == "0", label + " exit")
    require(not (root / (label + ".residual")).read_text(), label + " resources")
    for suffix in ("before", "after"):
        require((root / (label + "." + suffix)).read_text().splitlines() == pins, "checkout drift")
control = read(root / "control/summary.json")
require(control["restricted"]["pass"] == 4 and control["restrictedDetails"]["runtimeDdl"] == 0, "007R")
runs = [journey(width) for width in (1440, 900)]
require(runs[0]["chromium"] == runs[1]["chromium"], "browser version mismatch")
receipts = [json.loads((root / f"w{w}/owner-preparation.jsonl").read_text().splitlines()[-1]) for w in (1440, 900)]
require(all(r["outcome"] == "prepared" and len(r["components"]) == 74 for r in receipts)
        and len({r["receiptRunId"] for r in receipts}) == 2, "independent owner preparation")
print(json.dumps(dict(control=control, affected=inventory(), journeys=runs), indent=2))
