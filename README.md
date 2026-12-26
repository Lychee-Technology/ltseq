# SeqFrame: ordered data analysis in Python

Which clicks belong to the same session? Did a customer view a product, add it
to the cart and order it in three consecutive events? SeqFrame is for event logs,
sessions and time series where keeping track of adjacent rows gets awkward in
set-based SQL or pandas. Declare the order once, then compare neighbors, group
consecutive runs or search for a sequence of events.

**0.3.0 Public Preview** is the planned first release. This README uses the
current API. The [v0.5 API](https://github.com/seqframe/seqframe/tree/main/docs/proposals/v0.5)
will introduce breaking changes without compatibility shims.

SeqFrame was called **LTSeq** before this release. `ltseq` 0.1.0 stays on PyPI
under the old name. To move to SeqFrame, import `SeqFrame` from `seqframe`
instead of `LTSeq` from `ltseq`, and catch `SeqFrameError` instead of
`LTSeqError`; the old names have no aliases.

SeqFrame captures Python lambdas as expressions rather than calling Python for
each row. Its Rust core builds lazy query plans with Apache DataFusion, which
executes them on Apache Arrow batches. In the example below, `to_pandas()`
runs the plan and returns the result.

Three launch demos in [`examples/launch`](https://github.com/seqframe/seqframe/tree/main/examples/launch)
show what the declared order is for. Each page shows the demo's output and
its pandas, Polars or SQL equivalent, and says where SeqFrame is no better:

- [Demo B: sessions and a view → cart → order funnel](https://github.com/seqframe/seqframe/blob/main/examples/launch/event_sequences.md)
- [Demo A: returns, rolling averages and drawdown per symbol](https://github.com/seqframe/seqframe/blob/main/examples/launch/time_series.md)
- [Demo C: top pages, sessions and a funnel on a sorted Parquet click log](https://github.com/seqframe/seqframe/blob/main/examples/launch/sequence_workload.md)

## Quick Start

### Supported platforms

Use CPython 3.13 or 3.14 on Linux (x86_64 or aarch64, glibc 2.28+) or macOS
12+ on Apple Silicon. The release workflow also tests the wheels on Python
3.15. Intel Macs are unsupported. Free-threaded Python builds are untested
and require building from source.

On Windows, use [WSL2](https://learn.microsoft.com/windows/wsl/install) only.
Install Python and SeqFrame inside Linux and keep data and the checkout under
`~`, not `/mnt/c`. On mounted Windows drives, the writers cannot guarantee
the same file permissions and atomic replacement as on a Linux filesystem.

The [support matrix](https://github.com/seqframe/seqframe/blob/main/docs/reference/support.md)
gives the evidence for each platform, Python version and install method.

### Installation

Once the preview wheels are published on PyPI, `pip install seqframe` installs
the base package. For this Quickstart, include the pandas extra:

```bash
pip install "seqframe[pandas]"
```

**To try it before publication**, build from source with
[uv](https://docs.astral.sh/uv/) and a [Rust toolchain](https://rustup.rs/)
(1.95 or newer). This creates and activates an environment with pandas:

```bash
git clone https://github.com/seqframe/seqframe.git
cd seqframe
uv sync --locked --group dev --no-install-project
uv run --no-sync maturin develop --locked
source .venv/bin/activate
```

### Basic Usage

Which days closed higher than the previous day, and what was the moving
average on each of those days? From a checkout, run `cd examples` first.
Otherwise, [download stock.csv](https://raw.githubusercontent.com/seqframe/seqframe/main/examples/stock.csv)
and run Python in the directory containing it.

```python
from seqframe import SeqFrame

prices = SeqFrame.read_csv("stock.csv").sort("date")
gains = (
    prices.derive(
        price_change=lambda r: r.close - r.close.shift(1),
        ma_5=lambda r: r.close.rolling(5).mean(),
    )
    .filter(lambda r: r.price_change > 0)
    .select("date", "close", "price_change", "ma_5")
)
df = gains.to_pandas()
print(df.head())
```

The CSV is out of order. `sort("date")` defines which close `shift(1)` sees.
The first day has no previous close, so it drops out. The first gain is on
January 2: the close rose from 100 to 102 and the average is 101.

The moving average uses the current row and up to four preceding rows.
Computing it **before** filtering keeps flat and down days in the window.
For example, the January 4 average includes January 3, even though January 3
doesn't appear in the result.

## Where to go next

- Work through the [English and Chinese tutorials](https://github.com/seqframe/seqframe/tree/main/tutorials)
  or run the [example scripts](https://github.com/seqframe/seqframe/tree/main/examples) from any directory.
- Read the [user guide](https://github.com/seqframe/seqframe/blob/main/docs/USER_MODEL.md)
  and [API documentation](https://github.com/seqframe/seqframe/blob/main/docs/api.md).
  For the installed package, see the [API reference](https://github.com/seqframe/seqframe/blob/main/docs/reference/api.md)
  and the [known limitations](https://github.com/seqframe/seqframe/blob/main/docs/reference/limitations.md).
  The [changelog](https://github.com/seqframe/seqframe/blob/main/CHANGELOG.md) records changes since the archived reference.
- See the [contribution guide](https://github.com/seqframe/seqframe/blob/main/CONTRIBUTING.md)
  for building and testing, and the [benchmark guide](https://github.com/seqframe/seqframe/tree/main/benchmarks)
  for the workloads and how to run them.

## Feedback

Ask questions in [Discussions](https://github.com/seqframe/seqframe/discussions)
and report bugs using the [Issues bug form](https://github.com/seqframe/seqframe/issues/new?template=bug_report.yml).
Report vulnerabilities [privately](https://github.com/seqframe/seqframe/security/advisories/new)
as described in [SECURITY.md](https://github.com/seqframe/seqframe/blob/main/SECURITY.md).
Everyone taking part follows the [Code of Conduct](https://github.com/seqframe/seqframe/blob/main/CODE_OF_CONDUCT.md).

[MIT License](https://github.com/seqframe/seqframe/blob/main/LICENSE)
