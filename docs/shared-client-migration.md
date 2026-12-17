# Shared xmsg client migration

Matrix uses `xmsg::client` from revision
`2d76fd63f4ebc63946a9303c7019a50d169f7ed3`, with default features disabled.
Registration, inbound polling, expert sends and guard sends share one registered
service identity. Reconnection replaces the outbound handle held by that service.
Matrix retains its guard, sender binding, retry, thread and cursor policies.

The frozen transport trace comes from Matrix revision
`d835c7254e5197d05f9ca3a1520740867b3c35ee`. The recorder and its lockfile live in
`tests/fixtures`. The parity test compares accepted frames and cursor decisions,
including the anonymous sender display name. Agent requests additionally carry
schema version 2. Registration frames do not carry that field.

The shared client rejects oversized frames, expired operations, malformed origins,
invalid socket ownership and inconsistent daemon identities. Matrix accepts the
UID-verified handshake node without a configured node pin. It never invents an
address when the daemon omits one. The daemon must run under the same OS user,
and its socket directory must be owned by that user with mode 0700.

## Reply outcomes

`ReplyOutcome` distinguishes pushed replies from stored replies. Both are accepted
operations. A stored reply can already have its eventual delivery ID in
`pushed_message_id`; Matrix records its thread association under that ID, so a
later response returns to the originating Matrix thread. An accepted reply without
that ID creates no association. `ReplyRecord.message_id` identifies the original
request and is never substituted for a new reply ID. Removing that substitution
is a deliberate correction to the previous fallback behavior.
Matrix also classifies legacy parked-session replies with a `sender_gone` outcome
as stored, preserving the delivery ID and the original outcome in the receipt.
It also accepts `queued_for_parked` as stored. Matrix records the eventual
delivery ID for thread routing and sends no eyes reaction for the queued
relay, including when a later reply arrives.

Another deliberate parity exception is disconnected sending: after registration
is refused, Matrix does not open agent.sock. The Home Manager negative check
requires the daemon refusal, the typed client refusal, and a connect syscall trace
with registration attempts and zero agent.sock attempts. The trace wraps the
unchanged Matrix executable and uses the shared configuration generator.
Client errors expose the shared transport's bounded refusal code; detailed daemon
diagnostics remain in the daemon log.

## Validation

The native suite passes 276 tests across 42 targets. Five real-daemon tests remain
ignored in the native command and must run in CI with `MA_XMSG_REQUIRED=1`.
The CI integration arms use the current shared-client daemon revision and the
previous Matrix baseline `cca3de77fbe95ea1ad90ab8ba7a83eb741fc9cb9`.
Their binaries are built from revision-named, hash-checked sources, embed their
revision, and must reject the other arm's binary. Each arm checks test counts and
all five real-case completion markers, then rejects a single-site early-return
source mutant even though its Rust test harness still reports success. Manifest and lockfile pin checks
have independent negative controls.

The hosted `shared-client` CI job runs alongside package and image checks.
It builds clean oracles once per Cargo configuration and recompiles each
source mutant using an incremental dev target. The test with the application
binary keeps that binary in its build. Every case requires the named test to
pass on clean source and fail with the intended mutation. Compilation errors,
timeouts and cached executables cannot count as kills. An independent
completion check requires every case ID exactly once and rejects shortened
and duplicated receipts. The workflow's `shared_client_only` dispatch runs
that job by itself.
