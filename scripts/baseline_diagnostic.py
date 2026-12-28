"""Run the complete suites implicated by PR 107 run 52089811680 once."""
import json
from pathlib import Path
import subprocess
import sys

REQUIRED = {
    "prkdb": ("storage::wal_adapter::tests::a_full_queue_makes_writers_wait_then_refuses",),
    "prkdb::distributed_writes": ("a_proposal_commits_and_replicates",),
    "prkdb::in_process_cluster": ("a_committed_write_replicates_to_every_node",),
    "prkdb::peer_authz": ("a_cluster_elects_and_replicates_with_peer_auth_configured",),
    "prkdb::peer_mtls": ("a_cluster_elects_and_replicates_over_mtls",),
    "prkdb::read_consistency_modes": (
        "a_linearizable_read_never_precedes_an_acknowledged_write",
        "a_stale_read_can_lag_a_linearizable_one",
        "an_isolated_node_catches_up_after_healing",
    ),
    "prkdb::compaction_test": (
        "dropping_the_adapter_stops_a_background_run_and_frees_the_directory",
    ),
}


def targets():
    args = ["--locked", "-p", "prkdb", "--features", "chaos", "--lib"]
    for suite in REQUIRED:
        if suite != "prkdb":
            args.extend(["--test", suite.split("::")[1]])
    return args


def check(plan):
    suites = plan["rust-suites"]
    for suite, names in REQUIRED.items():
        cases = suites.get(suite, {}).get("testcases", {})
        for name in names:
            case = cases.get(name, {})
            if (case.get("ignored") is not False
                    or case.get("filter-match", {}).get("status") != "matches"):
                raise ValueError(f"Missing or disabled test {suite} {name}")


def execute():
    subprocess.run(
        ["cargo", "nextest", "run", *targets(), "--verbose", "--no-fail-fast",
         "--retries", "0", "--failure-output", "immediate-final", "--success-output", "final"],
        check=True,
    )


if __name__ == "__main__":
    plan_path = Path(sys.argv[1])
    with plan_path.open("xb") as output:
        subprocess.run(["cargo", "nextest", "list", *targets(), "--message-format", "json"],
                       stdout=output, check=True)
    check(json.loads(plan_path.read_bytes()))
    execute()
