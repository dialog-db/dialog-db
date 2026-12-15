
// REVIEW PROBES (rvC), appended locally to
// rust/dialog-repository/src/repository/branch/missed_cycle_tests.rs.
#[cfg(test)]
mod rvc_probes {
    use super::*;

    fn rule(value: serde_json::Value) -> Result<DeductiveRule> {
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(value)?;
        Ok(descriptor.compile()?)
    }

    /// `unseen/r(x) := base :- unseen/base(x) = base, unless unseen/q(x) = true`.
    fn negating_r() -> Result<DeductiveRule> {
        rule(json!({
            "deduce": { "with": { "r": { "the": "unseen/r", "as": "boolean:" } } },
            "when": [{
                "assert": { "with": { "base": { "the": "unseen/base", "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "base": { "?": { "name": "r" } } }
            }],
            "unless": [{
                "assert": { "with": { "q": { "the": "unseen/q", "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "q": true }
            }]
        }))
    }

    /// `unseen/q(x) := p :- unseen/p(x) = p, unseen/r(x) = _`: in both cycles.
    fn closing_both() -> Result<DeductiveRule> {
        rule(json!({
            "deduce": { "with": { "q": { "the": "unseen/q", "as": "boolean:" } } },
            "when": [
                {
                    "assert": { "with": { "p": { "the": "unseen/p", "as": "boolean:" } } },
                    "where": { "this": { "?": { "name": "this" } }, "p": { "?": { "name": "q" } } }
                },
                {
                    "assert": { "with": { "r": { "the": "unseen/r", "as": "boolean:" } } },
                    "where": { "this": { "?": { "name": "this" } }, "r": { "?": { "name": "other" } } }
                }
            ]
        }))
    }

    /// `unseen/p(x) := b :- unseen/base0(x) = b`: answers without the cycle.
    fn direct() -> Result<DeductiveRule> {
        rule(json!({
            "deduce": { "with": { "p": { "the": "unseen/p", "as": "boolean:" } } },
            "when": [{
                "assert": { "with": { "b": { "the": "unseen/base0", "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "b": { "?": { "name": "p" } } }
            }]
        }))
    }

    fn reasons(report: &Report) -> Vec<String> {
        report
            .entries()
            .iter()
            .filter_map(|entry| match entry {
                Entry::RuleSkipped { rule, reason, .. } => Some(format!("{rule} {}", reason.code())),
                _ => None,
            })
            .collect()
    }

    async fn try_read<S: PeerSpace>(
        label: &str,
        branch: &Branch,
        session: &Peer<S, Session>,
        query: ConceptQuery,
    ) -> String {
        let out = match read(branch, session, query).await {
            Ok((rows, report)) => format!("rows {rows:?} skipped {:?}", reasons(&report)),
            Err(error) => format!("ERROR {error}"),
        };
        eprintln!("PROBE {label}: {out}");
        out
    }

    /// A read that yields a row (from a rule outside the cycle) before it
    /// meets the cycle: what the first read answers, and the next.
    #[dialog_common::test]
    async fn probe_rows_yielded_before_the_cycle() -> Result<()> {
        hide_from_analysis("unseen/q");
        let (session, peer) = test_session_with_peer().await;
        let repo = test_repo(&session, &peer).await;
        let main = repo.branch("main").open().perform(&session).await?;
        let mut changes = Changes::new();
        changes.associate("unseen/base0".parse()?, "doc:0".parse()?, Value::Boolean(true), dialog_corpus::Cardinality::One);
        main.transaction().assert(direct()?).assert(changes).commit().publish().perform(&session).await?;
        seeded(&main, &session, negating()?).await?;
        main.transaction().assert(closing()?).commit().publish().perform(&session).await?;
        let revision = main.revision();
        for attempt in 0..3 {
            try_read(&format!("yielded-first attempt {attempt}"), &main, &session, read_of("unseen/p", "p", "boolean:")?).await;
        }
        eprintln!(
            "PROBE yielded-first quarantined: {:?}",
            rules_under(&main, &session, "dialog.rule/quarantined", "entity:").await
        );
        eprintln!("PROBE yielded-first revision unchanged: {}", main.revision() == revision);
        Ok(())
    }

    /// Two cycles sharing the closing rule: `p -> q -> p` and `r -> q -> r`.
    /// Two branches holding the same rules, read in opposite orders.
    #[dialog_common::test]
    async fn probe_overlapping_cycles_in_two_read_orders() -> Result<()> {
        hide_from_analysis("unseen/q");
        let (session, peer) = test_session_with_peer().await;
        let repo = test_repo(&session, &peer).await;
        let mut outcomes = Vec::new();
        for (name, order) in [("first", ["p", "r"]), ("second", ["r", "p"])] {
            let branch = repo.branch(name).open().perform(&session).await?;
            // The shared rule installed first (oldest), then the two others.
            branch.transaction().assert(closing_both()?).commit().publish().perform(&session).await?;
            let mut changes = Changes::new();
            changes.associate("unseen/base".parse()?, document(), Value::Boolean(true), dialog_corpus::Cardinality::One);
            branch
                .transaction()
                .assert(negating()?)
                .assert(negating_r()?)
                .assert(changes)
                .commit()
                .publish()
                .perform(&session)
                .await?;
            let mut outcome = Vec::new();
            for relation in order {
                let (the, field) = (format!("unseen/{relation}"), relation.to_string());
                outcome.push(try_read(&format!("{name} read {relation}"), &branch, &session, read_of(&the, &field, "boolean:")?).await);
            }
            for relation in ["p", "r"] {
                let (the, field) = (format!("unseen/{relation}"), relation.to_string());
                outcome.push(try_read(&format!("{name} then {relation}"), &branch, &session, read_of(&the, &field, "boolean:")?).await);
            }
            let quarantined = rules_under(&branch, &session, "dialog.rule/quarantined", "entity:").await?;
            eprintln!("PROBE {name} quarantined {quarantined:?}");
            outcomes.push((outcome[2..].to_vec(), quarantined));
        }
        eprintln!(
            "PROBE rules: p={} q={} r={}",
            negating()?.this(),
            closing_both()?.this(),
            negating_r()?.this()
        );
        eprintln!("PROBE the two read orders agree: {}", outcomes[0] == outcomes[1]);
        Ok(())
    }

    /// The closing rule set aside after a read, then retracted: the report
    /// clears and `p` answers what the base holds.
    #[dialog_common::test]
    async fn probe_retract_the_rule_set_aside() -> Result<()> {
        hide_from_analysis("unseen/q");
        let (session, peer) = test_session_with_peer().await;
        let repo = test_repo(&session, &peer).await;
        let main = repo.branch("main").open().perform(&session).await?;
        seeded(&main, &session, negating()?).await?;
        main.transaction().assert(closing()?).commit().publish().perform(&session).await?;
        try_read("retract before", &main, &session, read_of("unseen/p", "p", "boolean:")?).await;
        main.transaction().retract(closing()?).commit().publish().perform(&session).await?;
        try_read("retract after", &main, &session, read_of("unseen/p", "p", "boolean:")?).await;
        eprintln!(
            "PROBE retract quarantined: {:?}",
            rules_under(&main, &session, "dialog.rule/quarantined", "entity:").await
        );
        // A branch holding the same rules but never read: is anything reported?
        let other = repo.branch("other").open().perform(&session).await?;
        seeded(&other, &session, negating()?).await?;
        other.transaction().assert(closing()?).commit().publish().perform(&session).await?;
        eprintln!(
            "PROBE unread branch quarantined before any read: {:?}",
            rules_under(&other, &session, "dialog.rule/quarantined", "entity:").await
        );
        Ok(())
    }
}
