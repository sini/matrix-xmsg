"""Single-site Matrix adapter mutants; build errors/timeouts never count as kills."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
FRESH_ERROR = "intended test artifact was stale; not a valid mutant drive"
CASES = [
    ("idempotency-key", "src/xmsg.rs", "agent.send(to, text, key)", "agent.send(to, text, None)", "shared_transport", "accepted_transport_and_cursor_trace_matches_legacy_golden"),
    ("display-name", "src/xmsg.rs", "from_name: delivery.from_name().into(),", "from_name: String::new(),", "shared_transport", "accepted_transport_and_cursor_trace_matches_legacy_golden"),
    ("request-id-substitution", "src/xmsg.rs", "fn from_record(record: ReplyRecord) -> Self {", "fn from_record(record: ReplyRecord) -> Self { let mut record = record; if record.pushed_message_id.is_none() { record.pushed_message_id = Some(record.message_id.clone()); }", "shared_transport", "stored_reply_preserves_its_record_without_inventing_a_pushed_id"),
    ("stored-association", "src/bot.rs", "record.pushed_message_id.filter(|id| !id.is_empty())", "None", "gate_idem_retry", "a_reply_to_a_stored_relay_routes_to_its_matrix_thread"),
    ("outcome", "src/xmsg.rs", "outcome: Some(receipt.outcome),", "outcome: None,", "gate_idem_retry", "keyed_frames_carry_the_key_and_read_pending"),
    ("reconnect-facade", "src/xmsg.rs", "*client.agent.lock().unwrap() = Some(service.agent_client());", "{ let mut slot = client.agent.lock().unwrap(); if slot.is_none() { *slot = Some(service.agent_client()); } }", "shared_transport", "reconnect_rebinds_the_existing_outbound_facade"),
    ("stored-classification", "src/xmsg.rs", '        if matches!(\n            record.push_outcome.as_deref(),\n            Some("stored" | "sender_gone" | "queued_for_parked")\n        ) {\n            return Self::Stored { record };\n        }', '        if false {\n            return Self::Stored { record };\n        }', "shared_transport", "stored_reply_preserves_its_record_without_inventing_a_pushed_id"),
    ("service-name-validation", "src/config.rs", "::xmsg::client::validate_service_name(&self.service_name)", "Ok::<(), ::xmsg::client::ClientError>(())", "shared_transport", "config_load_validates_configured_service_name"),
    ("service-name-client-options", "src/xmsg.rs", "service: service.into(),", 'service: { let _ = service; "matrix-xmsg".into() },', "shared_transport", "config_load_validates_configured_service_name"),
    ("service-name-main-wiring", "src/main.rs", "&config.service_name", '"matrix-xmsg"', "shared_transport", "daemon_registers_configured_non_default_service_name"),
    ("transient-not-found", "src/bot.rs", 'if code == "not_found" || code == "unavailable" {', 'if code == "unavailable" {', "gate_idem_retry", "transient_expert_absence_retries_without_blocking_other_rooms_and_delivers_once"),
    ("record-before-send", "src/bot.rs", '    let send_res = bounded_send("Forward to the expert", || {\n        xmsg.send_message_keyed(target_expert_ref, &mapped_sender, &envelope, &key)\n    })\n    .await;\n    let send_resp = match send_res {\n        Ok(resp) => {\n            store.record_event_relayed(&claim_id, now_secs)?;\n            resp\n        }', '    store.record_event_relayed(&claim_id, now_secs)?;\n    let send_res = bounded_send("Forward to the expert", || {\n        xmsg.send_message_keyed(target_expert_ref, &mapped_sender, &envelope, &key)\n    })\n    .await;\n    let send_resp = match send_res {\n        Ok(resp) => resp,', "gate_idem_retry", "expert_absent_past_window_posts_one_notice_and_permanent_refusal_does_not_retry"),
]


def run(root, target, test, allow_bin=False):
    env = {**os.environ, "CARGO_TARGET_DIR": str(ROOT / "target")}
    profile = env.get("CARGO_PROFILE", "dev")
    started = time.monotonic()
    print(f"building {target}::{test} ({profile})", flush=True)
    build = subprocess.run(["cargo", "test", "--locked", "--offline", "--profile", profile, "-j", "4", "--test", target, "--no-run", "--message-format=json"], cwd=root, env=env, capture_output=True, text=True, timeout=1200)
    assert build.returncode == 0, ("compilation failed; not a mutant kill", build.stdout[-10000:], build.stderr[-10000:])
    executable = []
    rebuilt = False
    bin_rebuilt = False
    for line in build.stdout.splitlines():
        try:
            item = json.loads(line)
        except json.JSONDecodeError:
            continue
        if item.get("reason") == "compiler-artifact" and item.get("target", {}).get("name") == target and item.get("profile", {}).get("test") and item.get("executable"):
            executable.append(item["executable"])
            rebuilt = not item.get("fresh", True)
        if item.get("reason") == "compiler-artifact" and item.get("target", {}).get("kind") == ["bin"]:
            assert allow_bin, "unexpected application binary build"
            bin_rebuilt = not item.get("fresh", True)
    assert len(executable) == 1 and Path(executable[0]).is_file(), ("missing intended executable", target)
    assert (bin_rebuilt if allow_bin else rebuilt), FRESH_ERROR
    print(f"built intended test in {time.monotonic() - started:.1f}s", flush=True)
    return subprocess.run([executable[0], test, "--exact", "--test-threads=1"], cwd=root, env=env, capture_output=True, text=True, timeout=45)



def verify_cached_refusal(root, target, test, allow_bin=False):
    try:
        run(root, target, test, allow_bin=allow_bin)
    except AssertionError as error:
        if str(error) != FRESH_ERROR:
            raise
        print("cached-artifact self-test: expected refusal verified", flush=True)
    else:
        raise AssertionError("cached artifact was accepted by the runner")

def main():
    evidence = ROOT / "target/shared-client-mutants"
    evidence.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    self_tested = False
    with tempfile.TemporaryDirectory(prefix="matrix-client-mutant-") as directory:
        root = Path(directory)
        for source in ("Cargo.toml", "Cargo.lock"):
            shutil.copyfile(ROOT / source, root / source)
        for source in ("src", "tests", "scripts"):
            shutil.copytree(ROOT / source, root / source, copy_function=shutil.copyfile)
        # Library-only tests strip [[bin]] so Cargo does not relink matrix-xmsg on every library mutant;
        # src/main.rs mutants restore [[bin]] so CARGO_BIN_EXE_matrix-xmsg is built and exercised.
        manifest = root / "Cargo.toml"
        full_manifest_text = manifest.read_text()
        lines = []
        in_bin = False
        for line in full_manifest_text.splitlines(keepends=True):
            if line.startswith("["):
                in_bin = line.strip() == "[[bin]]"
            if not in_bin:
                lines.append(line)
                if line.strip() == "[package]":
                    lines.append("autobins = false\n")
        no_bin_manifest_text = "".join(lines)
        current_allow_bin = None
        for name, filename, old, new, target, test in CASES:
            allow_bin = filename == "src/main.rs"
            if current_allow_bin != allow_bin:
                manifest.write_text(full_manifest_text if allow_bin else no_bin_manifest_text)
                current_allow_bin = allow_bin
            file = root / filename
            body = file.read_text()
            assert body.count(old) == 1, (name, body.count(old))
            # New mtimes force Cargo to rebuild restored and mutated source alike.
            file.touch()
            green = run(root, target, test, allow_bin=allow_bin)
            assert green.returncode == 0 and "1 passed; 0 failed; 0 ignored" in green.stdout, (name, "invalid baseline", green.stdout, green.stderr)
            if not self_tested:
                verify_cached_refusal(root, target, test, allow_bin=allow_bin)
                self_tested = True
            try:
                file.write_text(body.replace(old, new, 1))
                file.touch()
                red = run(root, target, test, allow_bin=allow_bin)
                assert red.returncode == 101 and f"test {test} ... FAILED" in red.stdout, (name, "survived or wrong red", red.stdout, red.stderr)
                (evidence / f"{name}.log").write_text(red.stdout + red.stderr)
                print(f"{name}: GREEN baseline, RED intended test", flush=True)
            finally:
                file.write_text(body)
                file.touch()
    assert self_tested, "cached-artifact self-test was not exercised"
    print(f"{len(CASES)}/{len(CASES)} Matrix adapter mutants killed in {time.monotonic() - started:.1f}s", flush=True)


if __name__ == "__main__":
    main()
