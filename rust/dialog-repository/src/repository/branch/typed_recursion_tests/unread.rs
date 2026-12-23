//! That a rule needing a relation derived reads it: a commit writing one
//! that does not is refused, and one a peer wrote stops nothing, and is set
//! aside and reported once it is in force on a cycle.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use super::*;

/// `x/v` as text from `x/s`, needing `q/d` derived and not reading it.
fn unread() -> Result<DeductiveRule> {
    let text = Some("text:");
    let rule = copy(Order::Written, "x/v", text, "x/s", text)?;
    Ok(rule.needing(vec!["q/d".to_string()])?)
}

/// The commit is refused for the relation, whatever is beside the rule, and
/// writes nothing; one of a rule that reads what it needs lands.
async fn refused_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = seeded(&repo, operator, "main").await?;
    let unread = unread()?;
    let deriving = copy(Order::Written, "q/d", None, "x/m", None)?;
    let before = branch.revision();
    for rules in [vec![&unread], vec![&deriving, &unread]] {
        let committed = install(&branch, operator, &rules).await;
        assert!(
            matches!(
                &committed,
                Err(CommitError::InvalidRule {
                    rule,
                    reason: RuleError::NeedsUnread { relation }
                }) if *rule == unread.this() && relation == "q/d"
            ),
            "{committed:?}"
        );
        assert_eq!(branch.revision(), before, "nothing is written");
    }
    let reading = waiting_copy(Order::Written, "x/v", "x/s")?;
    install(&branch, operator, &[&deriving, &reading]).await?;
    Ok(())
}

/// A peer's such rule, which would type a cycle twice once `q/d` is
/// derived: the commit deriving it lands, the replica upgrades, and the
/// rule is set aside and reported by the reads, which answer as without it.
async fn tolerated_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let Program { i1, i2, r, .. } = Program::new(Order::Written)?;
    let unread = unread()?;
    let branch = seeded(&repo, operator, "main").await?;
    install(&branch, operator, &[&i1, &i2, &r]).await?;
    plant(&branch, operator, &[&unread]).await?;
    let integer = vec![row(&alice, "integer:1")];
    assert_eq!(read(&branch, operator, "x/v", None).await?, integer);

    let deriving = copy(Order::Written, "q/d", None, "x/m", None)?;
    install(&branch, operator, &[&deriving]).await?;
    branch.upgrade_rules().perform(operator).await?;
    branch.refresh(operator).await?;
    let (aside, errors) = set_aside(&branch, operator).await?;
    assert_eq!(aside, vec![unread.this()], "{errors:?}");
    assert!(
        errors
            .iter()
            .any(|(rule, error)| *rule == unread.this() && error.starts_with("typed-recursion: ")),
        "{errors:?}"
    );
    assert_eq!(read(&branch, operator, "x/v", None).await?, integer);
    Ok(())
}

/// Every case, on one provider.
macro_rules! cases {
    ($provider:ident, $root:ident = $make:expr, $session:expr) => {
        mod $provider {
            use super::*;

            #[dialog_common::test]
            async fn it_refuses_a_rule_needing_a_relation_it_does_not_read() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                refused_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_sets_aside_a_peers_rule_needing_a_relation_it_does_not_read() -> Result<()>
            {
                let $root = $make;
                let (session, peer) = $session;
                tolerated_scenario(&session, &peer).await
            }
        }
    };
}

// The volatile provider needs no root.
cases!(volatile, _root = (), test_session_with_peer().await);

// Native only: the filesystem provider is the native one. In the browser a
// branch is kept in IndexedDB and OPFS, and the web run of the `volatile`
// cases pins the same scenarios there.
#[cfg(not(target_arch = "wasm32"))]
cases!(
    filesystem,
    root = tempfile::tempdir()?,
    filesystem_session_with_peer(root.path()).await?
);
