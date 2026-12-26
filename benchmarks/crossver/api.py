"""The suite interface: what a benchmark suite declares, and nothing about the harness.

A suite module defines ``SUITE``. The harness copies it, with this module,
out of the checkout, and loads it in two kinds of process:

- the worker, in an environment that holds the SeqFrame build being measured,
  runs ``Adapter.setup`` and ``Adapter.plan``;
- the reference, in an environment without SeqFrame, runs ``Dataset.generate``
  and ``Workload.expected``.

The controller reads the declarations and runs none of these functions.

So a suite module imports only the standard library at its top level, reaches
SeqFrame through the package its adapters are given, and imports numpy
and pyarrow inside its functions.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

# Raised when a field below changes meaning, so that a suite and a saved run
# say which interface they were written against.
INTERFACE_VERSION = 1

STREAM = "stream"
SCALAR = "scalar"

# Measured on the suites' four files: the order of the additions moved a sum by up
# to 8.1e-13, and leaving out any one nonzero row moves it by more than 1e-11.
# Neither is a proof: the bound for one long naive sum is about 1e-10.
SUM_TOLERANCE = 1e-11


# The table class of a build, by the build's package. The project was called
# LTSeq until #606, so a build of an earlier revision, v0.1.0 included, is the
# distribution ``ltseq``; import name and distribution are the same in both.
PACKAGES = {"seqframe": "SeqFrame", "ltseq": "LTSeq"}


def table_class(package: Any) -> Any:
    """The table class of an imported build, whichever name the project had then."""
    return getattr(package, PACKAGES[package.__name__])


@dataclass(frozen=True)
class Dataset:
    """A generated Parquet file whose bytes and rows are frozen by digest.

    ``generate`` returns the rows as an Arrow table. ``sha256`` is the digest
    of the file pyarrow ``writer`` writes from them, ``content_sha256`` that of
    the rows themselves (``content.digest``). A file whose digests differ is
    refused, so a change of generator, numpy or pyarrow cannot pass unnoticed.
    """

    id: str
    generator_version: int
    seed: int
    rows: int
    schema: tuple[tuple[str, str], ...]
    row_group_rows: int
    compression: str
    writer: str
    sha256: str
    content_sha256: str
    generate: Callable[[Dataset], Any]


@dataclass(frozen=True)
class CatalogDataset:
    """One prepared file of the independent dataset catalog (``ltseq-benchmark-datasets``).

    ``commit`` pins the catalog's manifests and preparation tool, and
    ``manifest_digest`` the canonical content of the dataset's manifest. The
    manifest states the digests of the upstream sources and of the prepared
    file, its rows, schema and layout, so nothing of it is repeated here; a run
    records what it says. ``snapshot`` is the dataset's version. ``variant``
    is one of the profile's row orders, such as ``original`` or ``ordered``.
    """

    id: str
    repository: str
    commit: str
    snapshot: str
    dataset: str
    profile: str
    variant: str
    manifest_digest: str


@dataclass(frozen=True)
class Adapter:
    """One way to run a workload on a build.

    ``contract`` names what the result means. Two adapters with one contract
    are interchangeable: their timings may be compared. ``requires`` lists the
    table class's attributes the adapter uses, and ``probe`` tries what a name
    cannot show; a build that lacks either does not support the adapter.

    ``setup(package, path)`` opens the input and is timed on its own.
    ``plan(state)`` is the start of a trial. With ``STREAM`` it returns the
    table the harness drains through the Arrow C stream; with ``SCALAR`` it
    returns a function whose call executes the query and returns an integer.
    """

    name: str
    contract: str
    setup: Callable[[Any, str], Any]
    plan: Callable[[Any], Any]
    terminal: str = STREAM
    requires: tuple[str, ...] = ()
    probe: Callable[[Any], bool] | None = None


@dataclass(frozen=True)
class Workload:
    """A question asked of every build.

    ``contract`` is the one the equivalent-contract lane compares.
    ``adapters`` are in order of preference: that lane takes the first
    supported adapter of ``contract``, the defaults lane the first supported
    one of any contract, which is what a user of that build would write.

    ``expected`` maps a contract to the independent answer, computed from the
    dataset's rows without SeqFrame. A contract that defines no single answer has
    no entry; its results are reported as unverified and never compared.
    ``ordered`` says whether the row order is part of the contract.
    ``float_rel_tol`` is set only where a float result depends on the order of
    the additions, to ``SUM_TOLERANCE``.
    """

    name: str
    dataset: str
    contract: str
    adapters: tuple[Adapter, ...]
    expected: Mapping[str, Callable[[Any], Any]]
    ordered: bool = True
    float_rel_tol: float | None = None


@dataclass(frozen=True)
class Suite:
    id: str
    version: int
    datasets: tuple[Dataset | CatalogDataset, ...]
    workloads: tuple[Workload, ...]
    interface: int = INTERFACE_VERSION

    def dataset(self, dataset_id: str) -> Dataset | CatalogDataset:
        return next(d for d in self.datasets if d.id == dataset_id)

    def workload(self, name: str) -> Workload:
        return next(w for w in self.workloads if w.name == name)


class SuiteError(ValueError):
    """A suite that breaks the rules above."""


def check_suite(suite: Suite) -> None:
    """Raise ``SuiteError`` for a suite the harness cannot run or could misread."""
    if suite.interface != INTERFACE_VERSION:
        raise SuiteError(f"suite {suite.id} uses interface {suite.interface}, this harness {INTERFACE_VERSION}")
    for kind, names in (
        ("dataset", [d.id for d in suite.datasets]),
        ("workload", [w.name for w in suite.workloads]),
    ):
        if len(set(names)) != len(names):
            raise SuiteError(f"suite {suite.id} repeats a {kind} name")
    for dataset in suite.datasets:
        # A branch or a tag can move, and a short digest can be met by another manifest.
        if isinstance(dataset, CatalogDataset) and not (
            re.fullmatch("[0-9a-f]{40}", dataset.commit) and re.fullmatch("[0-9a-f]{64}", dataset.manifest_digest)
        ):
            raise SuiteError(f"{dataset.id} must pin the catalog by a full commit SHA and manifest digest")
    datasets = {d.id for d in suite.datasets}
    for workload in suite.workloads:
        contracts = {a.contract for a in workload.adapters}
        if workload.dataset not in datasets:
            raise SuiteError(f"{workload.name} reads the unknown dataset {workload.dataset}")
        if workload.contract not in contracts:
            raise SuiteError(f"{workload.name} has no adapter for its contract {workload.contract}")
        if workload.contract not in workload.expected:
            raise SuiteError(f"{workload.name} has no independent answer for {workload.contract}")
        if unknown := set(workload.expected) - contracts:
            raise SuiteError(f"{workload.name} has answers for unused contracts {sorted(unknown)}")
        for adapter in workload.adapters:
            if adapter.terminal not in (STREAM, SCALAR):
                raise SuiteError(f"{workload.name}/{adapter.name} has the unknown terminal {adapter.terminal}")


def describe_generated(dataset: Dataset) -> dict[str, Any]:
    """A generated dataset as JSON. ``catalog.describe`` is its counterpart for the catalog's."""
    return {
        "origin": "generated",
        "generator_version": dataset.generator_version,
        "seed": dataset.seed,
        "rows": dataset.rows,
        "schema": [list(column) for column in dataset.schema],
        "physical_layout": {
            "format": "parquet",
            "files": 1,
            "row_group_rows": dataset.row_group_rows,
            "compression": dataset.compression,
            "writer": dataset.writer,
        },
        "sha256": dataset.sha256,
        "content_sha256": dataset.content_sha256,
    }


def describe(suite: Suite, datasets: Mapping[str, dict[str, Any]]) -> dict[str, Any]:
    """The suite's declarations and the verified descriptions of the data used, recorded in every run."""
    return {
        "id": suite.id,
        "version": suite.version,
        "interface": suite.interface,
        "datasets": dict(datasets),
        "workloads": {
            w.name: {
                "dataset": w.dataset,
                "contract": w.contract,
                "ordered": w.ordered,
                "float_rel_tol": w.float_rel_tol,
                "adapters": [
                    {"name": a.name, "contract": a.contract, "terminal": a.terminal, "requires": list(a.requires)}
                    for a in w.adapters
                ],
            }
            for w in suite.workloads
        },
    }
