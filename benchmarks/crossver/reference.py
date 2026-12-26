"""The side that knows the right answers: writes datasets and validates results.

    <reference env>/bin/python -I .../crossver/reference.py REQUEST.json RESPONSE.json

It runs in an environment without SeqFrame, so no answer can come from a build
under test.
"""

from __future__ import annotations

import importlib
import importlib.util
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

sys.path.append(str(Path(__file__).resolve().parents[1]))


def write_dataset(suite: Any, request: dict[str, Any]) -> dict[str, Any]:
    """Generate one dataset at ``path`` and return its digests, which the harness judges."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from crossver import content
    from crossver.worker import sha256_file

    dataset = suite.dataset(request["dataset"])
    table = dataset.generate(dataset)
    schema = tuple((f.name, str(f.type)) for f in table.schema)
    if schema != dataset.schema or table.num_rows != dataset.rows:
        raise ValueError(f"{dataset.id}: the generator made {table.num_rows} rows of {schema}")
    path = Path(request["path"])
    pq.write_table(table, path, row_group_size=dataset.row_group_rows, compression=dataset.compression)
    return {
        "sha256": sha256_file(path),
        "content_sha256": content.digest(pq.read_table(path)),
        "writer": f"pyarrow {pa.__version__}",
    }


def validate(suite: Any, request: dict[str, Any]) -> dict[str, Any]:
    """Judge each exported result: ``valid``, ``wrong_result`` or ``unverified``."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from crossver import content

    inputs: dict[str, Any] = {}
    answers: dict[tuple[str, str], Any] = {}
    verdicts = []
    for result in request["results"]:
        workload = suite.workload(result["workload"])
        contract = result["contract"]
        if contract not in workload.expected:
            verdicts.append(["unverified", f"{contract} defines no single answer"])
            continue
        if workload.dataset not in inputs:
            inputs[workload.dataset] = pq.read_table(request["datasets"][workload.dataset])
        if (workload.name, contract) not in answers:
            answers[workload.name, contract] = workload.expected[contract](inputs[workload.dataset])
        with pa.memory_map(result["path"]) as source:
            actual = pa.ipc.open_file(source).read_all()
        reason = content.difference(
            actual,
            answers[workload.name, contract],
            ordered=workload.ordered,
            float_rel_tol=workload.float_rel_tol,
        )
        verdicts.append(["valid", None] if reason is None else ["wrong_result", reason])
    return {"verdicts": verdicts}


def main(argv: Sequence[str]) -> int:
    from crossver.api import PACKAGES

    for package in PACKAGES:
        if importlib.util.find_spec(package) is not None:
            raise SystemExit(f"the reference environment holds {package}")
    request = json.loads(Path(argv[0]).read_text())
    suite = importlib.import_module(request["suite_module"]).SUITE
    action = {"dataset": write_dataset, "validate": validate}[request["action"]]
    Path(argv[1]).write_text(json.dumps(action(suite, request)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
