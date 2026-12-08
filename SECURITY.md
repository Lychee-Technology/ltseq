# Security policy

## Reporting a vulnerability

Report a vulnerability privately through GitHub's private vulnerability reporting: open the repository's **Security** tab and choose **Report a vulnerability**, or go straight to the [advisory form](https://github.com/Lychee-Technology/ltseq/security/advisories/new). Only the maintainers can see the report, and the discussion about it and its fix stays in the private advisory.

Do not report a vulnerability in a public issue, a Discussion or a pull request: those are visible to everyone as soon as they are posted. If you are not sure whether a problem is a vulnerability, report it privately; one that turns out not to be can move to a public issue afterwards.

A useful report says:

- the LTSeq version (`python -c "import ltseq; print(ltseq.__version__)"`), the OS and CPU, the Python version, and whether LTSeq was installed from a wheel or built from source;
- what an attacker controls (a file LTSeq reads, a path, an expression, a value) and what they can achieve;
- the smallest program or input that shows it.

A vulnerability in a dependency, such as Apache Arrow, DataFusion or PyO3, belongs to that project's own security process. Report it to LTSeq as well when LTSeq's use of the dependency exposes it.

## Reporting a code-of-conduct breach

The same [advisory form](https://github.com/Lychee-Technology/ltseq/security/advisories/new) also takes reports of a breach of the [Code of Conduct](CODE_OF_CONDUCT.md), so it is the right channel for those as well. Start the title with "Code of conduct:", describe the incident, and leave the vulnerability fields (package, severity, CVE, CWE) empty. The repository's administrators can read the report; it is closed by hand, never published and never given a CVE.

## Supported versions

LTSeq is in preview (0.x). Security fixes are made on `main` and released in the next version; earlier releases do not receive fixes.

| Version | Supported |
|---|---|
| The latest release on PyPI | Yes |
| `main` | Yes |
| Any earlier release | No |

LTSeq supports Linux and macOS, and Windows only through WSL2 with the project in the Linux filesystem. A problem that occurs only on another platform, or only on a Windows drive mounted into WSL2 (under `/mnt/c`), is outside the supported configurations; report it anyway if you believe it is exploitable.
