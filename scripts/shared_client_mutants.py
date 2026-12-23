"""Single-site Matrix adapter mutants; build errors/timeouts never count as kills."""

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
    ("transient-not-found", "src/bot.rs", 'if code == "not_found" || code == "no_listener" || code == "unavailable" {', 'if code == "no_listener" || code == "unavailable" {', "gate_idem_retry", "transient_expert_absence_retries_without_blocking_other_rooms_and_delivers_once"),
    ("record-before-send", "src/bot.rs", '    let send_res = bounded_send("Forward to the expert", || {\n        xmsg.send_message_keyed(target_expert_ref, &mapped_sender, &envelope, &key)\n    })\n    .await;\n    let send_resp = match send_res {\n        Ok(resp) => {\n            store.record_event_relayed(&claim_id, now_secs)?;\n            resp\n        }', '    store.record_event_relayed(&claim_id, now_secs)?;\n    let send_res = bounded_send("Forward to the expert", || {\n        xmsg.send_message_keyed(target_expert_ref, &mapped_sender, &envelope, &key)\n    })\n    .await;\n    let send_resp = match send_res {\n        Ok(resp) => resp,', "gate_idem_retry", "expert_absent_past_window_posts_one_notice_and_permanent_refusal_does_not_retry"),
]


if __name__ == "__main__":
    from package_mutants import main

    main("shared")
