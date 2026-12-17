"""Exercise producer scope source mutants; only the named assertion RED is a kill."""

CASES = [
    ("bypass-history", '        history,\n        content,', '        history: Vec::new(),\n        content,', "initial_paths_scope_and_legacy_bytes", 'l.sender == "@public:example.org"'),
    ("lose-clean-history", 'withhold_untrusted_history: false,\n                }))\n            }\n        }', 'withhold_untrusted_history: true,\n                }))\n            }\n        }', "initial_preservation_and_schema_error_modes", "GS1 clean allow history retained"),
    ("omit-scope", "config.guard_review_scope.then_some(if trigger_trusted {", "false.then_some(if trigger_trusted {", "initial_paths_scope_and_legacy_bytes", "GS1 initial scope"),
    ("ignore-enable-flag", "config.guard_review_scope.then_some(if trigger_trusted {", "true.then_some(if trigger_trusted {", "initial_paths_scope_and_legacy_bytes", "GS1 initial scope"),
    ("effective-routing-tier", "config.guard_review_scope.then_some(if trigger_trusted {", "config.guard_review_scope.then_some(if trigger_trusted || store.is_thread_promoted(thread_root).unwrap() || store.get_thread_escalation(thread_root).unwrap().is_some() {", "public_promoted_and_escalation_scope_is_all", "GS1 actual public sender scope"),
    ("effective-escalation-tier", "config.guard_review_scope.then_some(if trigger_trusted {", "config.guard_review_scope.then_some(if trigger_trusted || store.get_thread_escalation(thread_root).unwrap().is_some() {", "public_promoted_and_escalation_scope_is_all", "GS1 actual public sender scope"),
    ("trust-text", "config.guard_review_scope.then_some(if trigger_trusted {", 'config.guard_review_scope.then_some(if trigger_trusted || trigger_msg.body.contains("untrusted_lines") {', "initial_paths_scope_and_legacy_bytes", "GS1 initial scope"),
    ("omit-last-page-content", "text: last_msg.body.clone(),", "text: String::new(),", "pages_preserve_targets_and_trusted_last_across_chunks", "GS1 public page target includes last content"),
    ("rewrite-trusted-page", '(config.guard_review_scope && verdict.verdict == "rewrite")', '(false && verdict.verdict == "rewrite")', "pages_preserve_targets_and_trusted_last_across_chunks", "GS1 trusted-last byte equality"),
    ("screen-zero-target-chunks", "if non_bot.is_empty()\n            || (config.guard_review_scope", "if non_bot.is_empty()\n            || (false", "pages_preserve_targets_and_trusted_last_across_chunks", "GS1 scoped zero-target chunks bypass"),
]


if __name__ == "__main__":
    from package_mutants import main

    main("guard")
