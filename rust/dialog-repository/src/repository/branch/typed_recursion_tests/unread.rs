//! That a rule needing a relation derived reads it: a commit writing one
//! that does not is refused, and one a peer wrote stops nothing, and is set
//! aside and reported once it is in force on a cycle. So does one a peer
//! wrote without an index fact of it: neither makes a verdict depend on
//! what was committed before, or on how rules are split into commits.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_corpus::Change;

use super::caused::refused_for;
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

/// Land `rule` as a peer's data arrives, without its fact `the` of `on`.
async fn plant_without<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    rule: &DeductiveRule,
    the: &str,
    relation: &str,
) -> Result<()> {
    let mut every = Changes::new();
    rule.clone().assert(&mut every);
    let left = Value::Entity(on(relation)?);
    let mut changes = Changes::new();
    let mut without = 0;
    for (of, attribute, change) in every.iter() {
        if attribute.to_string() == the && *change.value() == left {
            without += 1;
            continue;
        }
        let Change::Assert(is, cardinality) = change else {
            anyhow::bail!("a rule is written by assertions: {change:?}");
        };
        changes.associate(attribute.clone(), of.clone(), is.clone(), *cardinality);
    }
    assert_eq!(without, 1, "{the} of {relation} is one fact");
    arrive(branch, operator, changes).await?;
    Ok(())
}

/// The peer's rules no commit is judged for, each typing `x/v` as text on
/// a cycle of integers once `q/d` is derived.
#[derive(Clone, Copy, Debug)]
enum Broken {
    /// It does not read the relation it needs.
    Unread,
    /// It reads it, and is not listed as reading it.
    Unlisted,
}

impl Broken {
    fn name(self) -> &'static str {
        match self {
            Self::Unread => "unread",
            Self::Unlisted => "unlisted",
        }
    }

    async fn plant<S: PeerSpace>(
        self,
        branch: &Branch,
        operator: &Peer<S, Session>,
    ) -> Result<Entity> {
        let rule = match self {
            Self::Unread => unread()?,
            Self::Unlisted => waiting_copy(Order::Written, "x/v", "x/s")?,
        };
        match self {
            Self::Unread => plant(branch, operator, &[&rule]).await?,
            Self::Unlisted => {
                plant_without(branch, operator, &rule, "dialog.rule/reads", "q/d").await?
            }
        }
        Ok(rule.this())
    }
}

/// Beside a cycle and such a rule: the commit deriving what it needs lands
/// first, last, after one that reads the cycle, and in one commit with it,
/// and laid over a read. Each way a rule of the cycle is set aside and
/// reported, and the same is answered. Beside a rule that is read and listed each way is refused.
async fn apart_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let integer = Some("integer:");
    let reading = copy(Order::Written, "z/a", integer, "x/v", integer)?;
    let deriving = copy(Order::Written, "q/d", None, "x/m", None)?;
    let cycle = [
        copy(Order::Written, "x/v", integer, "x/n", integer)?,
        copy(Order::Written, "y/w", integer, "x/v", integer)?,
        copy(Order::Written, "x/v", integer, "y/w", integer)?,
    ];
    let splits: [&[&[&DeductiveRule]]; 5] = [
        &[&[&deriving]],
        &[&[&reading], &[&deriving]],
        &[&[&deriving], &[&reading]],
        &[&[&reading, &deriving]],
        &[&[&deriving, &reading]],
    ];
    for broken in [None, Some(Broken::Unread), Some(Broken::Unlisted)] {
        let mut left = None;
        for (at, split) in splits.iter().enumerate() {
            let named = broken.map_or("whole", Broken::name);
            let name = format!("{named}-{at}");
            let branch = seeded(&repo, operator, &name).await?;
            plant(&branch, operator, &cycle.each_ref()).await?;
            let Some(broken) = broken else {
                let whole = waiting_copy(Order::Written, "x/v", "x/s")?;
                plant(&branch, operator, &[&whole]).await?;
                let mut refused = Vec::new();
                for commit in *split {
                    let before = branch.revision();
                    let committed = install(&branch, operator, commit).await;
                    if committed.is_err() {
                        refused.push(refused_for(&name, &committed));
                        assert_eq!(branch.revision(), before, "{name}: nothing is written");
                    }
                }
                assert_eq!(refused, vec![deriving.this()], "{name}");
                continue;
            };
            let aside = broken.plant(&branch, operator).await?;
            for commit in *split {
                install(&branch, operator, commit).await?;
            }
            // Which rule of the cycle reads leave out goes by identity, so
            // it may be another than the peer's. It is the same each way.
            let (quarantined, errors) = set_aside(&branch, operator).await?;
            assert!(!quarantined.is_empty(), "{name}: it is reported");
            for rule in &quarantined {
                let known = *rule == aside || cycle.iter().any(|known| known.this() == *rule);
                assert!(known, "{name}: {rule} is on the cycle: {errors:?}");
            }
            assert!(
                errors.len() == quarantined.len()
                    && errors
                        .iter()
                        .all(|(_, error)| error.starts_with("typed-recursion: ")),
                "{name}: {errors:?}"
            );
            let answers = read(&branch, operator, "x/v", None).await?;
            let stored = read(&branch, operator, "x/n", Some("integer:")).await?;
            assert_eq!(stored, vec![row(&alice, "integer:1")], "{name}");
            let reads = (quarantined, answers);
            assert_eq!(*left.get_or_insert(reads.clone()), reads, "{name}");
        }
        if let Some(broken) = broken {
            let branch = seeded(&repo, operator, &format!("{}-laid", broken.name())).await?;
            plant(&branch, operator, &cycle.each_ref()).await?;
            broken.plant(&branch, operator).await?;
            let laid = branch
                .query()
                .with(&deriving)
                .select(query("x/v", None, None)?)
                .perform(operator)
                .try_vec()
                .await?;
            let (_, answers) = left.expect("each split was read");
            assert_eq!(spelled(&laid)?, answers, "laid, it answers as committed");
        }
    }
    Ok(())
}

/// A peer's rule of two heads listed under one: no read finds it under the
/// other, so there is no cycle through that one to refuse or to report.
/// The rules that close one land in every order and split, and leave the
/// same answers. Listed under both, some commit of theirs is refused.
async fn half_listed_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let integer = Some("integer:");
    let text = Some("text:");
    let heads =
        super::verdicts::many_headed(Order::Written, &[("z/h", text), ("x/v", text)], "y/w", text)?;
    let written = [
        copy(Order::Written, "x/v", integer, "x/n", integer)?,
        copy(Order::Written, "y/w", None, "x/v", None)?,
        copy(Order::Written, "y/w", None, "z/h", None)?,
    ];
    let mut states = Vec::new();
    for (at, order) in super::caused::orders(&[0usize, 1, 2])
        .into_iter()
        .enumerate()
    {
        for together in [false, true] {
            let name = format!("half-{at}-{together}");
            let branch = seeded(&repo, operator, &name).await?;
            plant_without(&branch, operator, &heads, "dialog.rule/derives", "x/v").await?;
            let rules: Vec<_> = order.iter().map(|at| &written[*at]).collect();
            for commit in rules.chunks(if together { 3 } else { 1 }) {
                install(&branch, operator, commit).await?;
            }
            branch.upgrade_rules().perform(operator).await?;
            let aside = set_aside(&branch, operator).await?;
            let mut answers = Vec::new();
            for the in ["x/v", "y/w", "z/h"] {
                answers.push(read(&branch, operator, the, None).await?);
            }
            states.push((name, aside, answers));
        }
    }
    for (name, aside, answers) in &states {
        assert_eq!(*aside, (vec![], vec![]), "{name}");
        assert_eq!(answers, &states[0].2, "{name}");
    }
    let whole = seeded(&repo, operator, "whole").await?;
    plant(&whole, operator, &[&heads]).await?;
    let every = install(&whole, operator, &written.each_ref()).await;
    assert_eq!(refused_for("whole", &every), written[0].this());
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

            #[dialog_common::test]
            async fn it_judges_no_commit_for_a_peers_rule_not_found_by_what_it_needs() -> Result<()>
            {
                let $root = $make;
                let (session, peer) = $session;
                apart_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_commits_beside_a_peers_rule_not_listed_under_a_head() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                half_listed_scenario(&session, &peer).await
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
