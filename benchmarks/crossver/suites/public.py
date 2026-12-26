"""Public data from the independent dataset catalog, pinned by commit and manifest digest (#599).

It shows that a suite can read the catalog, on data whose nulls, skew and run
lengths nobody designed. Like ``foundation`` it is not a survey of SeqFrame's
operators: BENCH-02 to BENCH-05 pin the same catalog in suites of their own.

To move to another snapshot, change the pin below. That changes the suite's
digest, so runs over the old data are not compared with runs over the new.
"""

from __future__ import annotations

from typing import Any

from crossver.api import SCALAR, SUM_TOLERANCE, Adapter, CatalogDataset, Suite, Workload, table_class


def taxi(profile: str, variant: str) -> CatalogDataset:
    """New York's yellow taxi trips of January 2023: 100,000 (``small``) or all 3,066,766 (``large``)."""
    return CatalogDataset(
        id=f"taxi-{profile}-{variant}",
        repository="https://github.com/Lychee-Technology/ltseq-benchmark-datasets.git",
        commit="9aaaeba4717dbabde67416efc0062de1c9bd22b1",
        snapshot="v0.1.0",
        dataset="nyc_tlc_yellow_2023",
        profile=profile,
        variant=variant,
        manifest_digest="b94e09c8dc2f6593a427ab02d783fc472a6b6c173fa3f93182123f8e96913786",
    )


def scan(package: Any, path: str) -> Any:
    return table_class(package).read_parquet(path)


def scan_by_zone(package: Any, path: str) -> Any:
    return scan(package, path).assume_sorted("PULocationID")


def expect_long_trips(t: Any) -> Any:
    import pyarrow.compute as pc

    return t.filter(pc.call_function("greater", [t["trip_distance"], 10.0])).select(["PULocationID", "total_amount"])


def expect_zone_totals(t: Any) -> Any:
    import numpy as np
    import pyarrow as pa

    zones, index = np.unique(t["PULocationID"].to_numpy(), return_inverse=True)
    return pa.table(
        {
            "PULocationID": pa.array(zones),
            "trips": pa.array(np.bincount(index).astype(np.int64)),
            "total": pa.array(np.bincount(index, weights=t["total_amount"].to_numpy())),
        }
    )


def expect_zone_runs(t: Any) -> Any:
    import numpy as np
    import pyarrow as pa

    zone = t["PULocationID"].to_numpy()
    return pa.table({"count": pa.array([1 + int(np.count_nonzero(zone[1:] != zone[:-1]))], pa.int64())})


def workloads(profile: str) -> tuple[Workload, ...]:
    return (
        Workload(
            name=f"long_trips_{profile}",
            dataset=f"taxi-{profile}-original",
            contract="long-trips/1",
            adapters=(
                Adapter(
                    "filter-select",
                    "long-trips/1",
                    scan,
                    lambda t: t.filter(lambda r: r.trip_distance > 10.0).select("PULocationID", "total_amount"),
                    requires=("filter", "select"),
                ),
            ),
            expected={"long-trips/1": expect_long_trips},
            ordered=False,
        ),
        Workload(
            name=f"zone_totals_{profile}",
            dataset=f"taxi-{profile}-original",
            contract="totals-by-zone/1",
            adapters=(
                Adapter(
                    "agg",
                    "totals-by-zone/1",
                    scan,
                    lambda t: t.agg(
                        by=lambda r: r.PULocationID,
                        trips=lambda g: g.PULocationID.count(),
                        total=lambda g: g.total_amount.sum(),
                    ),
                    requires=("agg",),
                ),
            ),
            expected={"totals-by-zone/1": expect_zone_totals},
            ordered=False,
            float_rel_tol=SUM_TOLERANCE,
        ),
        Workload(
            name=f"zone_runs_{profile}",
            dataset=f"taxi-{profile}-ordered",
            contract="zone-run-count/1",
            adapters=(
                Adapter(
                    "group-ordered",
                    "zone-run-count/1",
                    scan_by_zone,
                    lambda t: t.group_ordered(lambda r: r.PULocationID).first().count,
                    terminal=SCALAR,
                    requires=("assume_sorted", "group_ordered"),
                ),
            ),
            expected={"zone-run-count/1": expect_zone_runs},
        ),
    )


SUITE = Suite(
    id="public",
    version=1,
    datasets=tuple(taxi(profile, variant) for profile in ("small", "large") for variant in ("original", "ordered")),
    workloads=(*workloads("small"), *workloads("large")),
)
