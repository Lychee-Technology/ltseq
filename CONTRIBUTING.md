# Contributing to SeqFrame

SeqFrame is in preview. Reports from people trying it are the most useful contribution right now, and code is welcome too.

Everyone taking part in the project's issues, pull requests and Discussions follows the [Code of Conduct](CODE_OF_CONDUCT.md), the Contributor Covenant 2.1. Report a breach of it privately through the [private reporting form](https://github.com/seqframe/seqframe/security/advisories/new), the one that also takes vulnerability reports: start the title with "Code of conduct:", describe the incident, and leave the vulnerability fields (package, severity, CVE, CWE) empty. The report is not public: the repository's administrators can read it, and it is never published.

## Where to go

| You have | Go to |
|---|---|
| A bug: wrong result, crash, failed install or build | [Issues](https://github.com/seqframe/seqframe/issues/new/choose), using the bug report form |
| A question, an idea or a feature request | [Discussions](https://github.com/seqframe/seqframe/discussions): Q&A for questions, Ideas for proposals |
| A security vulnerability | [Report it privately](https://github.com/seqframe/seqframe/security/advisories/new), never in a public issue, discussion or pull request. See [SECURITY.md](SECURITY.md). |
| A breach of the Code of Conduct | [Report it privately](https://github.com/seqframe/seqframe/security/advisories/new), with a title starting "Code of conduct:", as the paragraph above describes |

A bug report needs the SeqFrame version (`python -c "import seqframe; print(seqframe.__version__)"`), the OS and CPU, the Python version, how SeqFrame was installed, and the smallest program that shows the problem with what it printed and what you expected. The form asks for each.

Before starting on a change larger than a small fix, open an issue or a discussion first, so that the approach can be agreed before you spend time on it. The public API is being redesigned for v0.5 (see [The v0.5 plan](#the-v05-plan)), and a change to it has to fit that contract.

## Building from source

SeqFrame supports Linux and macOS. On Windows, work inside [WSL2](https://learn.microsoft.com/windows/wsl/install) and keep the checkout in the Linux filesystem (under `~`, not `/mnt/c`); the README's [Supported platforms](README.md#supported-platforms) explains why.

You need:

- [rustup](https://rustup.rs/). `rust-toolchain.toml` pins the compiler CI and the release use (the one DataFusion's release is built with), and rustup installs it, with `rustfmt` and `clippy`, on the first cargo call in the checkout. Any Rust from 1.95 (`rust-version` in `Cargo.toml`) builds the crate, but another compiler's clippy and rustfmt can disagree with CI's;
- Python 3.13 or 3.14;
- [uv](https://docs.astral.sh/uv/).

```bash
git clone https://github.com/seqframe/seqframe.git
cd seqframe
uv sync --group dev --no-install-project   # the locked dependencies, without SeqFrame itself
uv run --no-sync maturin develop            # build the extension into the environment
uv run --no-sync python -c "import seqframe; print(seqframe.__version__)"
```

`maturin develop` builds the Rust extension in the debug profile and installs the checkout's package into `.venv`. Run it again after every change under `src/`; a Python-only change needs no rebuild. The two flags keep uv from installing SeqFrame as a regular package, which would compile the extension in the release profile (fat LTO, one codegen unit, several minutes) only for `maturin develop` to replace it. CI builds the same way. The commands below assume the environment is active (`source .venv/bin/activate`); otherwise prefix them with `uv run --no-sync`.

## Running the tests and checks

Run the tests your change affects; CI runs everything on every pull request, on Linux and on Python 3.13 and 3.14. The macOS run is not part of it: a maintainer starts it by hand for a change that could behave differently there, and it runs on every version tag.

```bash
pytest py-seqframe/tests/test_derive.py -v                 # one file
pytest py-seqframe/tests/test_derive.py -k derive_count    # matching tests
pytest py-seqframe/tests/ -n 4 --dist worksteal            # the whole suite in 4 workers
```

Run serially, the whole suite takes over an hour on four CPUs, and about half an hour in four workers (`docs/CI_PARALLEL_TESTS.md`); give `-n` the number of CPUs you have.

The tutorials are Jupyter notebooks in English (`tutorials/en/`) and Chinese (`tutorials/cn/`), and they are tests too:

```bash
pytest tutorials/ -v                    # execute every notebook and compare its output
python tutorials/render_markdown.py     # regenerate tutorials/markdown/ after editing a notebook
```

The other checks CI runs:

```bash
cargo fmt --check                              # `cargo fmt` applies it
cargo clippy --all-targets -- -D warnings
cargo test
pyright py-seqframe/seqframe
pyright py-seqframe/typecheck_tests
```

## Rules a change has to follow

[AGENTS.md](AGENTS.md) is written for coding agents, but its rules bind every contributor. The ones a change most often runs into:

- **No materialization in query APIs.** A method that returns a table (`SeqFrame`, `NestedTable`, `LinkedTable`, `PartitionedTable`) stays on the DataFusion plan: it does not call `to_pandas()`, `to_arrow()`, `from_arrow()`, `from_pandas()` or `_from_rows()`. The exceptions are listed in AGENTS.md and inventoried in [ADR 0005](docs/adr/0005-no-materialization-rule.md); `test_no_materialization_rule.py` guards the rule.
- **Rust ops follow the GIL and stack rules.** Work that executes or does I/O runs with the GIL released (`gil::detached`), and an op that plans an expression or works on a table's plan runs through `stack::planned`, so that a deep expression cannot overflow a small thread's stack. AGENTS.md describes both; the Rust style guide is [docs/rust-coding-std.md](docs/rust-coding-std.md).
- **Tests are independent and run anywhere.** They run in parallel locally, so a test writes only under `tmp_path`, and its parametrize IDs must not depend on object addresses. A result can depend on the partition count, which is the CPU count by default; pin it with the `engine_layout` or `engine_config` fixtures. A test may skip on macOS only for a reason that names Linux (the macOS workflow compares the two platforms' skips); a macOS failure is fixed, not skipped.
- **Tutorials change in both languages.** A change that alters what a notebook cell prints updates the cell's `> **Expected output**` block in `en/` and the `> **预期输出**` block in `cn/`, and the rendered Markdown pages. Notebooks are committed without outputs.
- **Behavior changes are recorded.** A pull request that changes behavior adds an entry under *Unreleased* in [CHANGELOG.md](CHANGELOG.md) and updates the affected docstrings and the shipped `.pyi` stubs. Do not edit the frozen pre-v0.5 archives under `docs/archive/`.
- **Issues and pull request descriptions explain why.** Write for a reader who was not there: the problem, what changes, the choices you made and why, the risks, and how you tested it, not a list of files touched. [docs/non-code-rules.md](docs/non-code-rules.md) has the full rules. Lasting decisions go into an ADR under [docs/adr/](docs/adr/).

Reference the issue a commit belongs to in its message, as `(#123)`. Pull requests are squash-merged by a maintainer.

## The v0.5 plan

The v0.5 public API contract and the review behind it are in [docs/proposals/v0.5/](docs/proposals/v0.5/README.md). Its [README](docs/proposals/v0.5/README.md) explains where to look: the contract sections, the owner's decisions, and the implementation work items M0–M30 ([Deliverable G](docs/proposals/v0.5/review/impact-map.md#g-implementation-impact-map)), which are tracked in [#257](https://github.com/seqframe/seqframe/issues/257). The work towards the public preview is tracked in [#321](https://github.com/seqframe/seqframe/issues/321).

## License

SeqFrame is released under the [MIT License](LICENSE). By contributing, you agree that your contribution is released under it too.
