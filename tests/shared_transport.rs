use matrix_xmsg::bot::delivery_cursor_session;
use matrix_xmsg::store::Store;
use matrix_xmsg::xmsg::{register_svc, ReplyOutcome, SendResponse, SvcInbox, XmsgClient};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use xmsg::client::{current_uid, ClientOptions};

fn private_dir() -> tempfile::TempDir {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    dir
}

fn options(dir: &std::path::Path) -> ClientOptions {
    ClientOptions {
        register_socket: dir.join("register.sock"),
        agent_socket: dir.join("agent.sock"),
        max_frame_bytes: 1024 * 1024,
        operation_timeout: Duration::from_secs(2),
        service: "matrix-xmsg".into(),
        expected_node: None,
        daemon_uid: current_uid(),
    }
}

async fn exchange(stream: &mut BufReader<UnixStream>, response: Value) -> Value {
    let mut line = String::new();
    stream.read_line(&mut line).await.unwrap();
    let frame = serde_json::from_str(&line).unwrap();
    stream
        .get_mut()
        .write_all(format!("{response}\n").as_bytes())
        .await
        .unwrap();
    frame
}

fn receipt_view(receipt: &SendResponse) -> Value {
    json!({"message_id": receipt.message_id, "session_id": receipt.session_id})
}

// Dropping an idempotency key, from_name, reply ID or ACK/reconnect ordering must
// change the trace recorded before the legacy transport was removed.
#[tokio::test]
async fn accepted_transport_and_cursor_trace_matches_legacy_golden() {
    let mut golden: Value =
        serde_json::from_str(include_str!("fixtures/xmsg-transport-d835c725.json")).unwrap();
    golden.as_object_mut().unwrap().remove("recording");
    let dir = private_dir();
    let register = UnixListener::bind(dir.path().join("register.sock")).unwrap();
    let agent = UnixListener::bind(dir.path().join("agent.sock")).unwrap();
    let service_task = tokio::spawn(async move {
        let mut stream = BufReader::new(register.accept().await.unwrap().0);
        let mut frames = vec![
            exchange(
                &mut stream,
                json!({
                    "status":"ok", "node":"fixture", "address":"matrix-xmsg@fixture"
                }),
            )
            .await,
        ];
        for (index, origin) in [
            json!({"node":"fixture","id":"instance"}),
            json!({"node":"fixture","service":"expert"}),
            json!({"node":"fixture","label":"display-only"}),
        ]
        .into_iter()
        .enumerate()
        {
            frames.push(
                exchange(
                    &mut stream,
                    json!({
                        "action":"deliver", "messageId":format!("m{index}"),
                        "fromName":"display · anonymous@fixture", "text":"fixture body",
                        "envelope":"fixture envelope", "origin":origin, "inReplyTo":"parent"
                    }),
                )
                .await,
            );
            frames.push(exchange(&mut stream, json!({"status":"ok"})).await);
        }
        frames
    });
    let agent_task = tokio::spawn(async move {
        let mut frames = vec![];
        for response in [
            json!({"status":"ok","message_id":"sent","address":"expert@fixture","outcome":"queued"}),
            json!({"status":"ok","message_id":"sent","address":"expert@fixture","outcome":"queued"}),
            json!({"status":"ok","reply":{"seq":1,"messageId":"sent","createdAt":1,
                "replierSessionId":"matrix-xmsg","text":"reply","pushOutcome":"queued","pushedMessageId":"reply"}}),
        ] {
            let mut frame = exchange(
                &mut BufReader::new(agent.accept().await.unwrap().0),
                response,
            )
            .await;
            assert_eq!(frame["schema_version"], 2);
            frame.as_object_mut().unwrap().remove("schema_version");
            frames.push(frame);
        }
        frames
    });
    let mut inbox = register_svc(options(dir.path())).await.unwrap();
    let client = inbox.client();
    let sent = client
        .send_message_keyed("expert@fixture", "display-not-identity", "send", "key")
        .await
        .unwrap();
    let repeated = client
        .send_message_keyed("expert@fixture", "display-not-identity", "send", "key")
        .await
        .unwrap();
    let reply = match client
        .reply_message_keyed("sent", "reply", "reply-key")
        .await
        .unwrap()
    {
        ReplyOutcome::Pushed { response, record } => {
            assert_eq!(record.push_outcome.as_deref(), Some("queued"));
            response
        }
        ReplyOutcome::Stored { .. } => panic!("fixture includes a pushed reply"),
    };
    assert_eq!(sent.outcome.as_deref(), Some("queued"));
    let store = Store::new(&dir.path().join("cursor.db")).unwrap();
    let mut deliveries = vec![];
    for index in 0..3 {
        let delivery = inbox.poll(0).await.unwrap().unwrap();
        let binding = delivery_cursor_session(&delivery, sent.session_id.as_deref());
        store
            .set_thread_cursor("thread", "event", 1, binding.as_deref())
            .unwrap();
        let stored = store.get_thread_cursor("thread").unwrap().unwrap();
        deliveries.push(json!({"delivery":delivery,"cursor_session":stored.session_id}));
        inbox.ack(&format!("m{index}")).await.unwrap();
    }
    let trace = json!({
        "registration_node":inbox.node(), "deliveries":deliveries,
        "service_frames":service_task.await.unwrap(), "agent_frames":agent_task.await.unwrap(),
        "send":receipt_view(&sent), "repeat":receipt_view(&repeated), "reply":receipt_view(&reply),
    });
    assert_eq!(trace, golden);
}

// Substituting the original request ID must never create a pushed reply identity.
#[tokio::test]
async fn stored_reply_preserves_its_record_without_inventing_a_pushed_id() {
    for (outcome, pushed) in [
        ("stored", None),
        ("stored", Some("stored-wire-id")),
        ("sender_gone", Some("parked-wire-id")),
        ("queued_for_parked", Some("parked-wire-id")),
        ("queued_for_parked", None),
    ] {
        let dir = private_dir();
        let register = UnixListener::bind(dir.path().join("register.sock")).unwrap();
        let agent = UnixListener::bind(dir.path().join("agent.sock")).unwrap();
        let service_task = tokio::spawn(async move {
            let mut stream = BufReader::new(register.accept().await.unwrap().0);
            exchange(
                &mut stream,
                json!({"status":"ok","node":"fixture","address":"matrix-xmsg@fixture"}),
            )
            .await;
            std::future::pending::<()>().await;
        });
        let agent_task = tokio::spawn(async move {
            let mut response = json!({"status":"ok","reply":{"seq":7,"messageId":"original-request","createdAt":1,
                "replierSessionId":"matrix-xmsg","text":"answer","pushOutcome":outcome}});
            if let Some(id) = pushed {
                response["reply"]["pushedMessageId"] = id.into();
            }
            exchange(
                &mut BufReader::new(agent.accept().await.unwrap().0),
                response,
            )
            .await
        });
        let inbox = register_svc(options(dir.path())).await.unwrap();
        match inbox
            .client()
            .reply_message("original-request", "answer")
            .await
            .unwrap()
        {
            ReplyOutcome::Stored { record } => {
                assert_eq!(record.message_id, "original-request");
                assert_eq!(record.seq, 7);
                assert_eq!(record.pushed_message_id.as_deref(), pushed);
                assert_eq!(record.push_outcome.as_deref(), Some(outcome));
            }
            ReplyOutcome::Pushed { .. } => {
                panic!("{outcome} receipt must be classified as stored")
            }
        }
        assert_eq!(agent_task.await.unwrap()["message_id"], "original-request");
        service_task.abort();
        let _ = service_task.await;
    }
}

#[tokio::test]
async fn outbound_guard_send_is_not_blocked_by_the_inbox_poll() {
    use matrix_xmsg::xmsg::{
        route_guard_reply, GuardClient, GuardContent, GuardEnvelope, UnixGuardClient,
    };
    let dir = private_dir();
    let register = UnixListener::bind(dir.path().join("register.sock")).unwrap();
    let agent = UnixListener::bind(dir.path().join("agent.sock")).unwrap();
    let (poll_started, wait_for_poll) = tokio::sync::oneshot::channel();
    let (agent_sent, wait_for_agent) = tokio::sync::oneshot::channel();
    let service_task =
        tokio::spawn(async move {
            let mut stream = BufReader::new(register.accept().await.unwrap().0);
            exchange(
                &mut stream,
                json!({"status":"ok","node":"fixture","address":"matrix-xmsg@fixture"}),
            )
            .await;
            let mut line = String::new();
            stream.read_line(&mut line).await.unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&line).unwrap()["action"],
                "poll"
            );
            poll_started.send(()).unwrap();
            wait_for_agent.await.unwrap();
            stream.get_mut().write_all(format!("{}\n", json!({
            "action":"deliver","messageId":"verdict","fromName":"guard@fixture",
            "text":"{\"verdict\":\"allow\",\"reason\":\"fixture\"}","envelope":"",
            "inReplyTo":"guard-request","origin":{"service":"guard","node":"fixture"}
        })).as_bytes()).await.unwrap();
            std::future::pending::<()>().await;
        });
    let agent_task = tokio::spawn(async move {
        let frame = exchange(&mut BufReader::new(agent.accept().await.unwrap().0), json!({
            "status":"ok","message_id":"guard-request","address":"guard@fixture","outcome":"queued"
        })).await;
        assert_eq!(frame["action"], "send_service");
        assert_eq!(frame["to"], "guard@fixture");
        assert_eq!(frame["schema_version"], 2);
        agent_sent.send(()).unwrap();
    });
    let mut inbox = register_svc(options(dir.path())).await.unwrap();
    let client = inbox.client();
    let poll = tokio::spawn(async move {
        let delivery = inbox.poll(1).await.unwrap().unwrap();
        assert!(route_guard_reply("guard-request", &delivery, "svc:guard@fixture").await);
        inbox
    });
    wait_for_poll.await.unwrap();
    let guard = UnixGuardClient::new(client.as_ref(), 2);
    let verdict = tokio::time::timeout(
        Duration::from_secs(3),
        guard.check_guard(
            "svc:guard@fixture",
            &GuardEnvelope {
                review_scope: None,
                source: "fixture".into(),
                history: vec![],
                content: GuardContent {
                    sender: None,
                    tier: None,
                    text: "fixture request".into(),
                },
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(verdict.verdict, "allow");
    drop(poll.await.unwrap());
    agent_task.await.unwrap();
    service_task.abort();
}

#[tokio::test]
async fn invalid_origin_discards_the_registration_and_outbound_handle() {
    use matrix_xmsg::xmsg::{create_xmsg_client, ReconnectingSvcInbox};
    let dir = private_dir();
    let register = UnixListener::bind(dir.path().join("register.sock")).unwrap();
    let server = tokio::spawn(async move {
        let mut stream = BufReader::new(register.accept().await.unwrap().0);
        exchange(
            &mut stream,
            json!({"status":"ok","node":"fixture","address":"matrix-xmsg@fixture"}),
        )
        .await;
        exchange(&mut stream, json!({"action":"deliver","messageId":"bad", "text":"private fixture body", "envelope":"", "fromName":"expert"})).await;
    });
    let mut inbox = ReconnectingSvcInbox::new(options(dir.path()));
    let client = create_xmsg_client(&inbox);
    assert!(inbox.poll(0).await.unwrap().is_none());
    assert!(!inbox.is_connected());
    assert_eq!(inbox.node(), None);
    let err = client
        .send_message("expert", "display", "body")
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        matrix_xmsg::error::AppError::XmsgTransport(xmsg::client::ClientError::Disconnected)
    ));
    server.await.unwrap();
}

#[tokio::test]
async fn reconnect_rebinds_the_existing_outbound_facade() {
    use matrix_xmsg::xmsg::{create_xmsg_client, ReconnectingSvcInbox};
    let dir = private_dir();
    let register = UnixListener::bind(dir.path().join("register.sock")).unwrap();
    let agent = UnixListener::bind(dir.path().join("agent.sock")).unwrap();
    let service_task = tokio::spawn(async move {
        for node in ["first", "second"] {
            let mut stream = BufReader::new(register.accept().await.unwrap().0);
            exchange(
                &mut stream,
                json!({"status":"ok","node":node,"address":format!("matrix-xmsg@{node}")}),
            )
            .await;
            exchange(&mut stream, json!({"action":"timeout"})).await;
            if node == "second" {
                std::future::pending::<()>().await;
            }
        }
    });
    let agent_task = tokio::spawn(async move {
        exchange(&mut BufReader::new(agent.accept().await.unwrap().0), json!({
            "status":"ok","message_id":"after-reconnect","address":"expert@second","outcome":"queued"
        })).await
    });
    let mut inbox = ReconnectingSvcInbox::new(options(dir.path()));
    let client = create_xmsg_client(&inbox);
    assert!(inbox.poll(0).await.unwrap().is_none());
    assert_eq!(inbox.node().as_deref(), Some("first"));
    assert!(inbox.poll(0).await.unwrap().is_none());
    assert!(!inbox.is_connected());
    assert!(inbox.poll(0).await.unwrap().is_none());
    assert_eq!(inbox.node().as_deref(), Some("second"));
    let receipt = client
        .send_message("expert@second", "display", "after reconnect")
        .await
        .unwrap();
    assert_eq!(receipt.message_id, "after-reconnect");
    assert_eq!(agent_task.await.unwrap()["to"], "expert@second");
    service_task.abort();
    let _ = service_task.await;
}

#[test]
fn config_load_validates_configured_service_name() {
    use matrix_xmsg::config::Config;
    use matrix_xmsg::error::AppError;

    let base_toml = r#"
        homeserver_url = "https://matrix.example.org"
        bot_mxid = "@genie:example.org"
        access_token_file = "/tmp/token"
        rooms = ["!room:example.org"]
        trusted_mxids = []
        owner_mxid = "@owner:example.org"
        guard_ref = "genie-guard"
    "#;

    let default_cfg = Config::from_toml_str_with_env(base_toml, Some("/run/user/1001")).unwrap();
    assert_eq!(default_cfg.service_name, "matrix-xmsg");
    assert_eq!(
        matrix_xmsg::xmsg::client_options(&default_cfg, &default_cfg.service_name).service,
        "matrix-xmsg"
    );

    let explicit_valid = format!("{base_toml}\nservice_name = \"matrix-xmsg\"\n");
    let valid_cfg =
        Config::from_toml_str_with_env(&explicit_valid, Some("/run/user/1001")).unwrap();
    assert_eq!(valid_cfg.service_name, "matrix-xmsg");

    let custom_valid = format!("{base_toml}\nservice_name = \"matrix-xmsg-test\"\n");
    let custom_cfg = Config::from_toml_str_with_env(&custom_valid, Some("/run/user/1001")).unwrap();
    assert_eq!(custom_cfg.service_name, "matrix-xmsg-test");
    assert_eq!(
        matrix_xmsg::xmsg::client_options(&custom_cfg, &custom_cfg.service_name).service,
        "matrix-xmsg-test"
    );

    let long_name = "a".repeat(36);
    for invalid in [
        "a/b",
        "0123abcd-0123-4abc-8def-0123456789ab/child",
        "with space",
        "naïve",
        long_name.as_str(),
        "xmsg",
    ] {
        let toml_str = format!(
            "{base_toml}\nservice_name = {}\n",
            serde_json::to_string(invalid).unwrap()
        );
        let err = Config::from_toml_str_with_env(&toml_str, Some("/run/user/1001")).expect_err(
            &format!("invalid service name `{invalid}` must be refused at config load"),
        );
        assert!(
            matches!(err, AppError::Config(ref msg) if msg.contains("invalid service name")),
            "expected AppError::Config for `{invalid}`, got {err:?}"
        );
    }
}

#[tokio::test]
async fn daemon_registers_configured_non_default_service_name() {
    use std::os::unix::fs::PermissionsExt;
    use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

    struct MinimalHomeserver;
    impl Respond for MinimalHomeserver {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            let path = request.url.path();
            let method = request.method.as_str();
            if method == "GET" && path == "/_matrix/client/versions" {
                return ResponseTemplate::new(200).set_body_json(json!({
                    "versions": ["v1.1", "v1.2", "v1.3", "v1.4", "v1.5", "v1.6", "v1.7", "v1.8", "v1.9", "v1.10", "v1.11"]
                }));
            }
            if method == "GET" && path == "/_matrix/client/v3/account/whoami" {
                return ResponseTemplate::new(200).set_body_json(json!({
                    "user_id": "@genie:example.org",
                    "device_id": "MOCK_BOT_DEVICE"
                }));
            }
            if method == "POST" && path == "/_matrix/client/v3/keys/query" {
                return ResponseTemplate::new(200).set_body_json(json!({
                    "device_keys": {},
                    "master_keys": {},
                    "self_signing_keys": {},
                    "user_signing_keys": {},
                    "failures": {}
                }));
            }
            if method == "POST" && path == "/_matrix/client/v3/keys/upload" {
                return ResponseTemplate::new(200).set_body_json(json!({
                    "one_time_key_counts": {"signed_curve25519": 50}
                }));
            }
            if method == "POST" && path == "/_matrix/client/v3/keys/signatures/upload" {
                return ResponseTemplate::new(200).set_body_json(json!({"failures": {}}));
            }
            if method == "GET" && path.contains("/state/m.room.encryption") {
                return ResponseTemplate::new(404).set_body_json(json!({
                    "errcode": "M_NOT_FOUND",
                    "error": "Event not found."
                }));
            }
            if method == "GET" && path == "/_matrix/client/v3/sync" {
                return ResponseTemplate::new(200).set_body_json(json!({
                    "next_batch": "s1",
                    "rooms": {
                        "join": {
                            "!room:example.org": {
                                "timeline": {"events": [], "prev_batch": "s0"}
                            }
                        }
                    }
                }));
            }
            ResponseTemplate::new(200).set_body_json(json!({}))
        }
    }

    let hs = MockServer::start().await;
    Mock::given(wiremock::matchers::any())
        .respond_with(MinimalHomeserver)
        .mount(&hs)
        .await;

    let dir = private_dir();
    let register = UnixListener::bind(dir.path().join("register.sock")).unwrap();

    let token_path = dir.path().join("token");
    std::fs::write(&token_path, "syt_test_token\n").unwrap();
    std::fs::set_permissions(&token_path, std::fs::Permissions::from_mode(0o600)).unwrap();

    let passphrase_path = dir.path().join("passphrase");
    std::fs::write(&passphrase_path, "test_store_passphrase\n").unwrap();
    std::fs::set_permissions(&passphrase_path, std::fs::Permissions::from_mode(0o600)).unwrap();

    let db_path = dir.path().join("bot.db");
    let config_path = dir.path().join("config.toml");
    let config_toml = format!(
        r#"
homeserver_url = "{}"
bot_mxid = "@genie:example.org"
access_token_file = {}
store_passphrase_file = {}
rooms = ["!room:example.org"]
trusted_mxids = []
owner_mxid = "@owner:example.org"
guard_ref = "genie-guard"
screen_mentions = false
screen_solicited = false
xmsg_socket = {}
db_path = {}
service_name = "matrix-xmsg-test"
"#,
        hs.uri(),
        serde_json::to_string(token_path.to_str().unwrap()).unwrap(),
        serde_json::to_string(passphrase_path.to_str().unwrap()).unwrap(),
        serde_json::to_string(dir.path().to_str().unwrap()).unwrap(),
        serde_json::to_string(db_path.to_str().unwrap()).unwrap(),
    );
    std::fs::write(&config_path, config_toml).unwrap();

    let bin = option_env!("CARGO_BIN_EXE_matrix-xmsg")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            std::env::current_exe()
                .unwrap()
                .parent()
                .unwrap()
                .parent()
                .unwrap()
                .join("matrix-xmsg")
        });
    assert!(
        bin.is_file(),
        "expected matrix-xmsg binary at {}",
        bin.display()
    );

    let mut child = tokio::process::Command::new(&bin)
        .arg("--config")
        .arg(&config_path)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn matrix-xmsg");

    let reg_frame = tokio::time::timeout(Duration::from_secs(15), async {
        let (stream, _) = register.accept().await.unwrap();
        let mut reader = BufReader::new(stream);
        let frame = exchange(
            &mut reader,
            json!({
                "status": "ok",
                "node": "fixture",
                "address": "matrix-xmsg-test@fixture"
            }),
        )
        .await;
        let mut poll_line = String::new();
        reader.read_line(&mut poll_line).await.unwrap();
        let poll_frame: Value = serde_json::from_str(&poll_line).unwrap();
        assert_eq!(poll_frame["action"], "poll");
        frame
    })
    .await
    .expect("timed out waiting for matrix-xmsg to register on register.sock");

    assert_eq!(reg_frame["harness"], "svc");
    assert_eq!(reg_frame["name"], "matrix-xmsg-test");

    child.kill().await.expect("kill matrix-xmsg");
}

#[tokio::test]
async fn explicit_service_sends_never_fall_back_and_labels_keep_ordinary_delivery() {
    let dir = private_dir();
    let register = UnixListener::bind(dir.path().join("register.sock")).unwrap();
    let agent = UnixListener::bind(dir.path().join("agent.sock")).unwrap();
    let registration = tokio::spawn(hold_registration(register));
    let mock = tokio::spawn(async move {
        let strict = exchange(
            &mut BufReader::new(agent.accept().await.unwrap().0),
            json!({"status":"error","error":"bad_request"}),
        )
        .await;
        assert_eq!(
            strict,
            json!({"action":"send_service","schema_version":2,
            "to":"expert@fixture","text":"control","idempotency_key":"strict-key"})
        );
        let ordinary = exchange(
            &mut BufReader::new(agent.accept().await.unwrap().0),
            json!({"status":"ok","message_id":"sent","address":"instance@fixture","outcome":"queued"}),
        ).await;
        assert_eq!(
            ordinary,
            json!({"action":"send","schema_version":2,
            "to":"expert@fixture","text":"instance","idempotency_key":"ordinary-key"})
        );
    });
    let inbox = register_svc(options(dir.path())).await.unwrap();
    let client = inbox.client();
    let failure = client
        .send_message_keyed("svc:expert@fixture", "", "control", "strict-key")
        .await
        .unwrap_err();
    assert!(failure.to_string().contains("bad_request"));
    client
        .send_message_keyed("expert@fixture", "", "instance", "ordinary-key")
        .await
        .unwrap();
    mock.await.unwrap();
    registration.abort();
}

async fn hold_registration(register: UnixListener) {
    let mut stream = BufReader::new(register.accept().await.unwrap().0);
    exchange(
        &mut stream,
        json!({"status":"ok","node":"fixture","address":"matrix-xmsg@fixture"}),
    )
    .await;
    std::future::pending::<()>().await;
}

#[tokio::test]
async fn bare_strict_service_requires_complete_unique_exact_discovery() {
    let service = |node: &str| {
        json!({
            "address": format!("expert@{node}"), "node": node,
            "kind": "service", "status": "live", "user": "fixture"
        })
    };
    let label_collision = json!({
        "address": "instance@fixture", "label": "expert", "node": "fixture",
        "kind": "instance", "status": "live", "user": "fixture"
    });
    for (recipients, second_status, truncated, failure) in [
        (
            vec![service("fixture"), label_collision.clone()],
            "ok",
            false,
            None,
        ),
        (
            vec![service("fixture"), service("second")],
            "ok",
            false,
            Some("ambiguous"),
        ),
        (vec![label_collision], "ok", false, Some("not_found")),
        (
            vec![service("fixture")],
            "unreachable",
            false,
            Some("unavailable"),
        ),
        (vec![service("fixture")], "ok", true, Some("unavailable")),
    ] {
        let dir = private_dir();
        let register = UnixListener::bind(dir.path().join("register.sock")).unwrap();
        let agent = UnixListener::bind(dir.path().join("agent.sock")).unwrap();
        let registration = tokio::spawn(hold_registration(register));
        let mock = tokio::spawn(async move {
            let count = recipients.len();
            let list = exchange(&mut BufReader::new(agent.accept().await.unwrap().0), json!({
                "status":"ok","recipients":recipients,"total":count,"truncated":truncated,
                "nodes":[{"node":"fixture","status":"ok"},{"node":"second","status":second_status}]
            })).await;
            assert_eq!(list["action"], "list");
            assert_eq!(list["name"], "expert");
            assert_eq!(list["kind"], "service");
            assert_eq!(list["status"], "live");
            if failure.is_none() {
                let strict = exchange(
                    &mut BufReader::new(agent.accept().await.unwrap().0),
                    json!({"status":"ok","message_id":"sent","address":"expert@fixture","outcome":"queued"}),
                ).await;
                assert_eq!(
                    strict,
                    json!({"action":"send_service","schema_version":2,
                    "to":"expert@fixture","text":"expert payload"})
                );
            } else {
                assert!(
                    tokio::time::timeout(Duration::from_millis(50), agent.accept())
                        .await
                        .is_err()
                );
            }
        });
        let inbox = register_svc(options(dir.path())).await.unwrap();
        let result = inbox
            .client()
            .send_message("svc:expert", "", "expert payload")
            .await;
        if let Some(failure) = failure {
            assert!(result.unwrap_err().to_string().contains(failure));
        } else {
            assert_eq!(
                result.unwrap().session_id.as_deref(),
                Some("expert@fixture")
            );
        }
        mock.await.unwrap();
        registration.abort();
    }
}

#[tokio::test]
async fn startup_warns_for_strict_routes_without_an_advertised_capability() {
    use matrix_xmsg::xmsg::ReconnectingSvcInbox;
    use tracing::instrument::WithSubscriber;

    for (strict, advertised, warns) in [
        (true, false, true),
        (false, false, false),
        (true, true, false),
    ] {
        let dir = private_dir();
        let register = UnixListener::bind(dir.path().join("register.sock")).unwrap();
        let server = tokio::spawn(async move {
            let mut stream = BufReader::new(register.accept().await.unwrap().0);
            let mut hello = json!({"status":"ok","node":"fixture","address":"matrix-xmsg@fixture"});
            if advertised {
                hello["capabilities"] = json!(["strict_service_send"]);
            }
            exchange(&mut stream, hello).await;
            exchange(&mut stream, json!({"action":"timeout"})).await;
        });
        let (writer, mut reader) = std::os::unix::net::UnixStream::pair().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.try_clone().unwrap())
            .finish();
        let mut inbox =
            ReconnectingSvcInbox::new(options(dir.path())).with_strict_service_routes(strict);
        assert!(inbox
            .poll(0)
            .with_subscriber(subscriber)
            .await
            .unwrap()
            .is_none());
        use std::io::Read;
        let mut log = String::new();
        reader.read_to_string(&mut log).unwrap();
        assert_eq!(log.contains("strict_service_send"), warns, "{log}");
        server.await.unwrap();
    }
}

#[tokio::test]
async fn offline_guard_service_refuses_without_falling_back_to_session_send() {
    use matrix_xmsg::xmsg::{GuardClient, GuardContent, GuardEnvelope, UnixGuardClient};

    let dir = private_dir();
    let register = UnixListener::bind(dir.path().join("register.sock")).unwrap();
    let agent = UnixListener::bind(dir.path().join("agent.sock")).unwrap();
    let registration = tokio::spawn(hold_registration(register));
    let mock = tokio::spawn(async move {
        let mut stream = BufReader::new(agent.accept().await.unwrap().0);
        let mut line = String::new();
        stream.read_line(&mut line).await.unwrap();
        let frame: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(frame["action"], "send_service", "{frame}");
        assert_eq!(frame["to"], "genie-guard@fixture", "{frame}");
        let resp = json!({"status": "error", "error": "not_found", "detail": "service offline"});
        stream
            .get_mut()
            .write_all(format!("{resp}\n").as_bytes())
            .await
            .unwrap();
    });

    let inbox = register_svc(options(dir.path())).await.unwrap();
    let client = inbox.client();
    let guard = UnixGuardClient::new(client.as_ref(), 2);
    let err = guard
        .check_guard(
            "genie-guard@fixture",
            &GuardEnvelope {
                review_scope: None,
                source: "fixture".into(),
                history: vec![],
                content: GuardContent {
                    sender: Some("@alice:example.org".into()),
                    tier: Some("public".into()),
                    text: "hello".into(),
                },
            },
        )
        .await
        .expect_err("offline guard service must refuse instead of falling back to send");
    assert!(err.to_string().contains("not_found"), "{err}");

    mock.await.unwrap();
    registration.abort();
}

#[tokio::test]
async fn guard_fails_closed_with_typed_error_when_daemon_lacks_send_service() {
    use matrix_xmsg::bot::handle_incoming_event_with_guard;
    use matrix_xmsg::config::{Config, GuardFailureMode};
    use matrix_xmsg::error::AppError;
    use matrix_xmsg::matrix::{IncomingMatrixEvent, MockMatrixClient};
    use matrix_xmsg::store::Store;
    use matrix_xmsg::xmsg::UnixGuardClient;

    let dir = private_dir();
    let register = UnixListener::bind(dir.path().join("register.sock")).unwrap();
    let agent = UnixListener::bind(dir.path().join("agent.sock")).unwrap();
    let registration = tokio::spawn(hold_registration(register));
    let mock = tokio::spawn(async move {
        let mut stream = BufReader::new(agent.accept().await.unwrap().0);
        let mut line = String::new();
        stream.read_line(&mut line).await.unwrap();
        let frame: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(frame["action"], "send_service", "{frame}");
        let resp = json!({
            "status": "error",
            "error": "bad_request",
            "detail": "invalid agent frame: unknown variant `send_service`"
        });
        stream
            .get_mut()
            .write_all(format!("{resp}\n").as_bytes())
            .await
            .unwrap();
    });

    let inbox = register_svc(options(dir.path())).await.unwrap();
    let xmsg = inbox.client();
    let guard = UnixGuardClient::new(xmsg.as_ref(), 2);

    let db_dir = tempfile::tempdir().unwrap();
    let db_path = db_dir.path().join("bot.db");
    let toml_cfg = format!(
        r#"
        homeserver_url = "https://matrix.example.org"
        bot_mxid = "@genie:example.org"
        access_token_file = "/tmp/token"
        rooms = ["!room:example.org"]
        trusted_mxids = ["@alice:example.org"]
        owner_mxid = "@owner:example.org"
        guard_ref = "genie-guard@fixture"
        guard_failure_mode = "open"
        screen_mentions = true
        screen_solicited = true
        db_path = "{}"
        xmsg_socket = "{}"
    "#,
        db_path.display(),
        dir.path().display()
    );
    let config = Config::from_toml_str_with_env(&toml_cfg, None).unwrap();
    assert_eq!(config.guard_failure_mode, GuardFailureMode::Open);

    let store = Store::new(&config.db_path).unwrap();
    store
        .bind_solicited_thread("$root", "!room:example.org", "open-req-1", 1)
        .unwrap();

    let matrix = MockMatrixClient::default();
    let event = IncomingMatrixEvent {
        room_id: "!room:example.org".to_string(),
        event_id: "$line".to_string(),
        sender_mxid: "@alice:example.org".to_string(),
        body: "@genie SOLICITED-LINE".to_string(),
        formatted_body: None,
        mentions: Some(vec!["@genie:example.org".to_string()]),
        timestamp_ms: 2_000_000,
        thread_root_id: Some("$root".to_string()),
        replaces_event_id: None,
        in_reply_to_event_id: Some("$root".to_string()),
        is_falling_back: false,
    };

    let untrusted_ctx = [matrix_xmsg::context::EventMessage {
        event_id: "$untrusted_ctx".to_string(),
        sender_mxid: "@public:example.org".to_string(),
        timestamp_ms: 1_900_000,
        body: "untrusted thread line".to_string(),
        thread_root_id: Some("$root".to_string()),
    }];

    let err = handle_incoming_event_with_guard(
        &event,
        &untrusted_ctx,
        &config,
        &matrix,
        xmsg.as_ref(),
        &guard,
        &store,
        None,
    )
    .await
    .expect_err("daemon lacking send_service must fail closed with StrictServiceUnsupported");

    assert!(
        matches!(err, AppError::StrictServiceUnsupported(_)),
        "expected StrictServiceUnsupported, got: {err:?}"
    );
    assert!(
        err.to_string()
            .contains("xmsg daemon does not support strict service send; upgrade to >= 15c77033"),
        "{err}"
    );
    assert!(
        matrix.sent_notices.lock().unwrap().is_empty(),
        "must not post anything to Matrix on fail-closed guard error"
    );

    mock.await.unwrap();
    registration.abort();
}

#[tokio::test]
async fn guard_open_mode_still_forwards_on_transient_guard_error() {
    use matrix_xmsg::bot::{handle_incoming_event_with_guard, BotOutcome};
    use matrix_xmsg::config::{Config, GuardFailureMode};
    use matrix_xmsg::matrix::{IncomingMatrixEvent, MockMatrixClient};
    use matrix_xmsg::store::Store;
    use matrix_xmsg::xmsg::UnixGuardClient;

    let dir = private_dir();
    let register = UnixListener::bind(dir.path().join("register.sock")).unwrap();
    let agent = UnixListener::bind(dir.path().join("agent.sock")).unwrap();
    let registration = tokio::spawn(hold_registration(register));
    let mock = tokio::spawn(async move {
        let mut s1 = BufReader::new(agent.accept().await.unwrap().0);
        let mut line1 = String::new();
        s1.read_line(&mut line1).await.unwrap();
        let f1: Value = serde_json::from_str(&line1).unwrap();
        assert_eq!(f1["action"], "send_service", "{f1}");
        let r1 = json!({
            "status": "error",
            "error": "not_found",
            "detail": "service offline"
        });
        s1.get_mut()
            .write_all(format!("{r1}\n").as_bytes())
            .await
            .unwrap();

        let mut s2 = BufReader::new(agent.accept().await.unwrap().0);
        let mut line2 = String::new();
        s2.read_line(&mut line2).await.unwrap();
        let f2: Value = serde_json::from_str(&line2).unwrap();
        assert_eq!(f2["action"], "reply", "{f2}");
        let r2 = json!({
            "status": "ok",
            "messageId": "fwd-1",
            "pushedMessageId": "fwd-1"
        });
        s2.get_mut()
            .write_all(format!("{r2}\n").as_bytes())
            .await
            .unwrap();
    });

    let inbox = register_svc(options(dir.path())).await.unwrap();
    let xmsg = inbox.client();
    let guard = UnixGuardClient::new(xmsg.as_ref(), 2);

    let db_dir = tempfile::tempdir().unwrap();
    let db_path = db_dir.path().join("bot.db");
    let toml_cfg = format!(
        r#"
        homeserver_url = "https://matrix.example.org"
        bot_mxid = "@genie:example.org"
        access_token_file = "/tmp/token"
        rooms = ["!room:example.org"]
        trusted_mxids = ["@alice:example.org"]
        owner_mxid = "@owner:example.org"
        guard_ref = "genie-guard@fixture"
        guard_failure_mode = "open"
        screen_mentions = true
        screen_solicited = true
        db_path = "{}"
        xmsg_socket = "{}"
    "#,
        db_path.display(),
        dir.path().display()
    );
    let config = Config::from_toml_str_with_env(&toml_cfg, None).unwrap();
    assert_eq!(config.guard_failure_mode, GuardFailureMode::Open);

    let store = Store::new(&config.db_path).unwrap();
    store
        .bind_solicited_thread("$root", "!room:example.org", "open-req-1", 1)
        .unwrap();

    let matrix = MockMatrixClient::default();
    let event = IncomingMatrixEvent {
        room_id: "!room:example.org".to_string(),
        event_id: "$line".to_string(),
        sender_mxid: "@alice:example.org".to_string(),
        body: "@genie SOLICITED-LINE".to_string(),
        formatted_body: None,
        mentions: Some(vec!["@genie:example.org".to_string()]),
        timestamp_ms: 2_000_000,
        thread_root_id: Some("$root".to_string()),
        replaces_event_id: None,
        in_reply_to_event_id: Some("$root".to_string()),
        is_falling_back: false,
    };
    let untrusted_ctx = [matrix_xmsg::context::EventMessage {
        event_id: "$untrusted_ctx".to_string(),
        sender_mxid: "@public:example.org".to_string(),
        timestamp_ms: 1_900_000,
        body: "untrusted thread line".to_string(),
        thread_root_id: Some("$root".to_string()),
    }];

    let outcome = handle_incoming_event_with_guard(
        &event,
        &untrusted_ctx,
        &config,
        &matrix,
        xmsg.as_ref(),
        &guard,
        &store,
        None,
    )
    .await
    .expect("Open mode must still forward on transient guard errors");

    assert_eq!(outcome, BotOutcome::Forwarded);

    mock.await.unwrap();
    registration.abort();
}
