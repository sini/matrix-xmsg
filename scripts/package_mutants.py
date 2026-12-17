"""Run package source mutants with clean baselines and an exact completion receipt."""

import argparse
import json
import os
import shutil
import subprocess
import tempfile
import time
from collections import Counter
from pathlib import Path

import guard_scope_mutants
import shared_client_mutants

ROOT = Path(__file__).resolve().parents[1]
STALE = "missing or stale intended test artifact"


def cases_for(family):
    shared = [("shared", *case, None) for case in shared_client_mutants.CASES]
    guard = [
        ("guard", name, "src/bot.rs", old, new, "gate_gs1", test, assertion)
        for name, old, new, test, assertion in guard_scope_mutants.CASES
    ]
    return {"all": shared + guard, "shared": shared, "guard": guard}[family]


def case_id(case):
    return f"{case[0]}/{case[1]}"


def build(root, targets, env, *, allow_bin):
    command = [
        "cargo",
        "test",
        "--locked",
        "--offline",
        "--profile",
        env["CARGO_PROFILE"],
        "-j",
        "4",
        "--no-run",
        "--message-format=json",
    ]
    for target in sorted(targets):
        command.extend(["--test", target])
    started = time.monotonic()
    result = subprocess.run(
        command,
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
        timeout=1200,
        check=False,
    )
    assert result.returncode == 0, (
        "compilation failed; not a mutant kill",
        result.stderr[-12000:],
    )
    artifacts = {}
    fresh_bin = False
    for line in result.stdout.splitlines():
        if not line.startswith("{"):
            continue
        item = json.loads(line)
        if item.get("reason") != "compiler-artifact":
            continue
        name = item["target"]["name"]
        if item["target"]["kind"] == ["bin"]:
            assert allow_bin, "unexpected application binary"
            if name == "matrix-xmsg":
                fresh_bin = not item["fresh"]
        if (
            name in targets
            and item["target"]["kind"] == ["test"]
            and item.get("executable")
        ):
            assert name not in artifacts, ("duplicate test executable", name)
            artifacts[name] = (Path(item["executable"]), item["fresh"])
    assert artifacts.keys() == targets, (
        "missing intended test artifacts",
        targets,
        artifacts.keys(),
    )
    assert all(binary.is_file() for binary, _ in artifacts.values()), (
        "missing test executable"
    )
    assert (
        fresh_bin if allow_bin else all(not fresh for _, fresh in artifacts.values())
    ), STALE
    print(
        f"Built {', '.join(sorted(targets))} in {time.monotonic() - started:.1f}s",
        flush=True,
    )
    return {name: binary for name, (binary, _) in artifacts.items()}


def run(binary, test, root, env):
    return subprocess.run(
        [binary, test, "--exact", "--test-threads=1"],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
        timeout=90,
        check=False,
    )


def verify(cases, completed):
    expected = Counter(map(case_id, cases))
    assert all(count == 1 for count in expected.values()), (
        "duplicate case ID in inventory"
    )
    observed = Counter(completed)
    assert observed == expected, (
        "inexact completion",
        sorted((expected - observed).elements()),
        sorted((observed - expected).elements()),
    )


def verify_receipt(cases, receipt):
    completed = json.loads(receipt.read_text())
    verify(cases, completed)
    for broken in (completed[1:], completed + completed[:1]):
        try:
            verify(cases, broken)
        except AssertionError as error:
            assert error.args[0][0] == "inexact completion", error
        else:
            raise AssertionError("dropped or duplicate mutant was accepted")
    print(
        f"{len(completed)}/{len(cases)} exact completions; dropped and duplicate controls RED"
    )


def manifest_without_bins(text):
    rows, in_bin = [], False
    for line in text.splitlines(keepends=True):
        if line.startswith("["):
            in_bin = line.strip() == "[[bin]]"
        if not in_bin:
            rows.append(line)
            if line.strip() == "[package]":
                rows.append("autobins = false\n")
    return "".join(rows)


def exercise(cases, receipt, *, full_suite):
    env = {
        **os.environ,
        "CARGO_TARGET_DIR": str(ROOT / "target"),
        "CARGO_PROFILE": os.environ.get("MATRIX_MUTANT_PROFILE", "dev"),
        "CARGO_INCREMENTAL": "1",
        "CARGO_PROFILE_DEV_DEBUG": "0",
    }
    receipt.unlink(missing_ok=True)
    completed = []
    started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="matrix-package-mutants-") as directory:
        root = Path(directory)
        for name in ("Cargo.toml", "Cargo.lock"):
            shutil.copyfile(ROOT / name, root / name)
        for name in ("src", "tests"):
            shutil.copytree(ROOT / name, root / name)
        manifest = root / "Cargo.toml"
        full = manifest.read_text()
        # Cargo fingerprints can outlive a scratch checkout at the shared target path.
        # Clear only this crate before the clean baseline, keeping dependency artifacts.
        subprocess.run(
            [
                "cargo",
                "clean",
                "--locked",
                "--offline",
                "-p",
                "matrix-xmsg",
                "--profile",
                env["CARGO_PROFILE"],
            ],
            cwd=root,
            env=env,
            check=True,
        )
        for allow_bin in (True, False):
            group = [c for c in cases if (c[2] == "src/main.rs") == allow_bin]
            if not group:
                continue
            manifest.write_text(full if allow_bin else manifest_without_bins(full))
            oracles = {(case[5], case[6]) for case in group}
            suite_targets = (
                {"shared_transport", "gate_idem_retry"}
                if allow_bin and full_suite
                else set()
            )
            targets = {target for target, _ in oracles} | suite_targets
            clean = build(root, targets, env, allow_bin=allow_bin)
            for target in sorted(suite_targets):
                subprocess.run(
                    [clean[target], "--test-threads=1"],
                    cwd=root,
                    env=env,
                    check=True,
                    timeout=300,
                )
            for target, test in sorted(oracles):
                green = run(clean[target], test, root, env)
                assert (
                    green.returncode == 0
                    and "1 passed; 0 failed; 0 ignored" in green.stdout
                ), (
                    test,
                    "invalid baseline",
                    green.stdout,
                    green.stderr,
                )
            try:
                build(root, targets, env, allow_bin=allow_bin)
            except AssertionError as error:
                assert str(error) == STALE, error
                print("Stale artifact control RED", flush=True)
            else:
                raise AssertionError("cached artifact accepted")
            for family, name, filename, old, new, target, test, assertion in group:
                source = root / filename
                original = source.read_text()
                assert original.count(old) == 1, (name, "source patch is not unique")
                source.write_text(original.replace(old, new, 1))
                try:
                    binary = build(root, {target}, env, allow_bin=allow_bin)[target]
                    red = run(binary, test, root, env)
                    assert (
                        red.returncode == 101
                        and f"test {test} ... FAILED" in red.stdout
                        and "test result: FAILED. 0 passed; 1 failed; 0 ignored"
                        in red.stdout
                        and (assertion is None or assertion in red.stdout)
                    ), (name, "survived or wrong RED", red.stdout, red.stderr)
                    (receipt.parent / f"{family}-{name}.log").write_text(
                        red.stdout + red.stderr
                    )
                    completed.append(f"{family}/{name}")
                    print(f"{family}/{name}: clean GREEN, intended RED", flush=True)
                finally:
                    source.write_text(original)
    verify(cases, completed)
    receipt.write_text(json.dumps(completed, indent=2) + "\n")
    print(f"Mutation runs completed in {time.monotonic() - started:.1f}s", flush=True)


def main(family="all"):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args()
    cases = cases_for(family)
    receipt = ROOT / "target" / "package-mutants" / f"{family}.json"
    if args.verify:
        verify_receipt(cases, receipt)
    else:
        receipt.parent.mkdir(parents=True, exist_ok=True)
        exercise(cases, receipt, full_suite=family == "all")


if __name__ == "__main__":
    main()
