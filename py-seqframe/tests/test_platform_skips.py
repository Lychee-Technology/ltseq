"""CI's check of the macOS run's skips, tools/check_platform_skips.py (#329).

A test may skip on macOS only when the Linux run skipped it for the same
reason, or when its reason names a Linux-only facility.
"""

import importlib.util
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]

spec = importlib.util.spec_from_file_location(
    "check_platform_skips", REPO_ROOT / "tools" / "check_platform_skips.py"
)
assert spec is not None and spec.loader is not None
check = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check)


def report(tmp_path: Path, name: str, cases: dict[str, str | None]) -> str:
    """A JUnit report whose tests skip with the given reason, or pass (None)."""
    body = "".join(
        f'<testcase classname="py-seqframe.tests.test_x" name="{test}" time="0.0">'
        + ("" if reason is None else f'<skipped type="pytest.skip" message="{reason}">x</skipped>')
        + "</testcase>"
        for test, reason in cases.items()
    )
    path = tmp_path / name
    path.write_text(f'<?xml version="1.0"?><testsuites><testsuite name="pytest">{body}</testsuite></testsuites>')
    return str(path)


def test_skips_shared_with_linux_or_naming_linux_pass(tmp_path, capsys):
    linux = report(tmp_path, "linux.xml", {"a": "duckdb not installed", "b": None, "c": "macOS ACLs"})
    macos = report(
        tmp_path,
        "macos.xml",
        {"a": "duckdb not installed", "b": "Linux POSIX ACLs", "c": None, "d": "the peak reset needs Linux"},
    )
    assert check.main([linux, macos]) == 0
    assert "macOS skipped 3 tests: 1 also skipped on Linux for the same reason, 2 Linux-only" in capsys.readouterr().out


def test_a_skip_only_macos_has_fails_unless_it_names_linux(tmp_path, capsys):
    linux = report(tmp_path, "linux.xml", {"a": None, "b": None})
    macos = report(tmp_path, "macos.xml", {"a": "flaky on macOS", "b": "Linuxish"})
    assert check.main([linux, macos]) == 1
    err = capsys.readouterr().err
    assert "py-seqframe.tests.test_x::a: flaky on macOS" in err
    assert "py-seqframe.tests.test_x::b: Linuxish" in err


def test_a_test_linux_never_ran_needs_a_linux_reason(tmp_path):
    linux = report(tmp_path, "linux.xml", {})
    assert check.main([linux, report(tmp_path, "m1.xml", {"a": "needs /dev/fd"})]) == 1
    assert check.main([linux, report(tmp_path, "m2.xml", {"a": "Linux mount namespaces"})]) == 0


def test_a_linux_skip_for_another_reason_explains_no_macos_skip(tmp_path, capsys):
    # The macOS ACL tests skip on Linux because they are not on macOS; a skip
    # of theirs on macOS has another cause and must not pass as shared.
    linux = report(tmp_path, "linux.xml", {"acl": "macOS ACLs", "dep": "duckdb not installed"})
    macos = report(
        tmp_path, "macos.xml", {"acl": "needs a supplementary group", "dep": "pandas not installed"}
    )
    assert check.main([linux, macos]) == 1
    err = capsys.readouterr().err
    assert (
        "py-seqframe.tests.test_x::acl: needs a supplementary group "
        "(Linux skipped it for another reason: macOS ACLs)"
    ) in err
    assert "py-seqframe.tests.test_x::dep: pandas not installed" in err


def test_a_skip_naming_macos_never_passes_on_macos(tmp_path, capsys):
    # A test that skips for want of macOS exists to run there.
    linux = report(tmp_path, "linux.xml", {"acl": "macOS ACLs", "b": "darwin only"})
    macos = report(
        tmp_path, "macos.xml", {"acl": "macOS ACLs", "b": "darwin only", "c": "Linux and macOS differ"}
    )
    assert check.main([linux, macos]) == 1
    err = capsys.readouterr().err
    assert "py-seqframe.tests.test_x::acl: macOS ACLs (a test skipped for want of macOS never runs anywhere)" in err
    assert "py-seqframe.tests.test_x::b: darwin only" in err
    assert "py-seqframe.tests.test_x::c: Linux and macOS differ" in err
