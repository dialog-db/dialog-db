//! That a rule needing a relation derived reads it. No definition says one
//! that does not, so it is refused where it is made and where it is committed,
//! and the body a peer's older release stored of one stops nothing, is left
//! out of every read, and is reported as no rule. So is one a peer
//! wrote without the index fact saying it reads what it needs. Neither
//! switches a healthy rule off, or makes a verdict depend on what was
//! committed before, or on how rules are split into commits.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_corpus::Change;

use super::caused::refused_for;
use super::*;

/// `x/v` as text from `x/s`, needing what [`needed`] derives and not reading it.
fn unread() -> Result<DeductiveRule> {
    unread_from("x/s")
}

/// `x/v` as text from `from`, needing what [`needed`] derives and not reading
/// it: a rule no definition says.
fn unread_from(from: &str) -> Result<DeductiveRule> {
    let text = Some("text:");
    let rule = copy(Order::Written, "x/v", text, from, text)?;
    let needed = vec![needed()?.1];
    let refused = rule.clone().needing(needed.clone());
    assert!(
        matches!(&refused, Err(TypeError::NoDefinition { rule, .. }) if rule.contains("x/v")),
        "{refused:?}"
    );
    Ok(rule.laid().needing(needed)?)
}

/// The commit is refused, whatever is beside the rule, and
/// writes nothing; one of a rule that reads what it needs lands.
async fn refused_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = seeded(&repo, operator, "main").await?;
    let unread = unread()?;
    let deriving = needed()?.0;
    let before = branch.revision();
    for rules in [vec![&unread], vec![&deriving, &unread]] {
        let committed = install(&branch, operator, &rules).await;
        assert!(
            matches!(
                &committed,
                Err(CommitError::InvalidRule {
                    rule,
                    reason: RuleError::IllTyped { reason }
                }) if *rule == unread.this() && reason.contains("cannot be stored")
            ),
            "{committed:?}"
        );
        assert_eq!(branch.revision(), before, "nothing is written");
    }
    let reading = waiting_copy(Order::Written, "x/v", "x/s")?;
    install(&branch, operator, &[&deriving, &reading]).await?;
    Ok(())
}

/// A peer's such rule, which would type a cycle twice once what it
/// needs is derived: the commit deriving it lands, the replica upgrades, and the
/// rule is reported for what it is, no rule being quarantined. The reads
/// answer as without it.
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

    let deriving = needed()?.0;
    install(&branch, operator, &[&deriving]).await?;
    branch.upgrade_rules().perform(operator).await?;
    branch.refresh(operator).await?;
    let (aside, errors) = set_aside(&branch, operator).await?;
    assert_eq!(aside, Vec::<Entity>::new(), "{errors:?}");
    reported_alone(&errors, &unread.this(), Broken::Unread, "main");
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
/// a cycle of integers once what it needs is derived.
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

    /// What the rule is reported as.
    fn reported(self) -> &'static str {
        match self {
            Self::Unread => "ill-typed: ",
            Self::Unlisted => "needs-unlisted: ",
        }
    }

    /// The rule, `x/v` as text from `from`.
    fn rule(self, from: &str) -> Result<DeductiveRule> {
        match self {
            Self::Unread => unread_from(from),
            Self::Unlisted => waiting_copy(Order::Written, "x/v", from),
        }
    }

    /// Land the rule, from `from`, as a peer's data arrives.
    async fn plant<S: PeerSpace>(
        self,
        branch: &Branch,
        operator: &Peer<S, Session>,
        from: &str,
    ) -> Result<Entity> {
        let rule = self.rule(from)?;
        match self {
            Self::Unread => plant(branch, operator, &[&rule]).await?,
            Self::Unlisted => {
                let needed = needed()?.1;
                plant_without(branch, operator, &rule, "dialog.rule/reads", &needed).await?
            }
        }
        Ok(rule.this())
    }
}

/// Assert `errors` is `rule` alone, reported as what `broken` is.
fn reported_alone(errors: &[(Entity, String)], rule: &Entity, broken: Broken, name: &str) {
    assert!(
        matches!(
            errors,
            [(reported, error)] if reported == rule && error.starts_with(broken.reported())
        ),
        "{name}: {errors:?}"
    );
}

/// Beside a cycle and such a rule: the commit deriving what it needs lands
/// first, last, after one that reads the cycle, and in one commit with it,
/// and laid over a read. Each way the rule is left out and reported for what
/// it is, no rule is quarantined, and the same is answered. Beside a rule
/// that is read and listed each way is refused.
async fn apart_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let integer = Some("integer:");
    let reading = copy(Order::Written, "z/a", integer, "x/v", integer)?;
    let deriving = needed()?.0;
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
            let left_out = broken.plant(&branch, operator, "x/s").await?;
            for commit in *split {
                install(&branch, operator, commit).await?;
            }
            let (quarantined, errors) = set_aside(&branch, operator).await?;
            assert_eq!(quarantined, Vec::<Entity>::new(), "{name}: {errors:?}");
            reported_alone(&errors, &left_out, broken, &name);
            let answers = read(&branch, operator, "x/v", None).await?;
            let stored = read(&branch, operator, "x/n", Some("integer:")).await?;
            assert_eq!(stored, vec![row(&alice, "integer:1")], "{name}");
            assert_eq!(answers, vec![row(&alice, "integer:1")], "{name}");
        }
        if let Some(broken) = broken {
            let branch = seeded(&repo, operator, &format!("{}-laid", broken.name())).await?;
            plant(&branch, operator, &cycle.each_ref()).await?;
            broken.plant(&branch, operator, "x/s").await?;
            let laid = branch
                .query()
                .with(&deriving)
                .select(query("x/v", None, None)?)
                .perform(operator)
                .try_vec()
                .await?;
            let integer = vec![row(&alice, "integer:1")];
            assert_eq!(spelled(&laid)?, integer, "laid, it answers as committed");
        }
    }
    Ok(())
}

/// Eight of a peer's such rules, of either kind and of identities before
/// and after every rule of the cycle, each beside a cycle of integers and a
/// rule deriving what it needs, arriving before them and after: every rule
/// of the cycle answers, and the peer's alone is reported, for what it is.
async fn healthy_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let Program { i1, i2, r, .. } = Program::new(Order::Written)?;
    let deriving = needed()?.0;
    let healthy = [&i1, &i2, &r, &deriving];
    let integer = vec![row(&alice, "integer:1")];
    for broken in [Broken::Unread, Broken::Unlisted] {
        let (mut least, mut greatest) = (0, 0);
        for from in ["x/s", "x/m", "x/t", "x/u"] {
            let this = broken.rule(from)?.this();
            least += usize::from(healthy.iter().all(|rule| this < rule.this()));
            greatest += usize::from(healthy.iter().all(|rule| this > rule.this()));
            for first in [true, false] {
                let name = format!("{}-{from}-{first}", broken.name()).replace('/', "-");
                let branch = seeded(&repo, operator, &name).await?;
                if first {
                    broken.plant(&branch, operator, from).await?;
                    install(&branch, operator, &healthy).await?;
                } else {
                    install(&branch, operator, &healthy).await?;
                    broken.plant(&branch, operator, from).await?;
                }
                let (quarantined, errors) = set_aside(&branch, operator).await?;
                assert_eq!(quarantined, Vec::<Entity>::new(), "{name}: {errors:?}");
                reported_alone(&errors, &this, broken, &name);
                for the in ["x/v", "y/w"] {
                    assert_eq!(
                        read(&branch, operator, the, None).await?,
                        integer,
                        "{name}: {the}"
                    );
                }
            }
        }
        assert!(
            least + greatest > 0,
            "{broken:?}: an identity decides nothing"
        );
    }
    Ok(())
}

/// Two replicas get the same rules in opposite orders, one of them by
/// pull: an integer cycle, a text rule closing it with a second type and a
/// rule left out for what it is. Both set aside the same ones, and answer
/// the same.
async fn either_way_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, t, .. } = Program::new(Order::Written)?;
    let deriving = needed()?.0;
    for broken in [Broken::Unread, Broken::Unlisted] {
        let named = broken.name();
        let one = seeded(&repo, operator, &format!("{named}-one")).await?;
        let other = seeded(&repo, operator, &format!("{named}-other")).await?;
        install(&one, operator, &[&i1, &i2, &r, &deriving]).await?;
        plant(&other, operator, &[&t]).await?;
        let left_out = broken.plant(&other, operator, "x/s").await?;
        let elsewhere = repo.branch(format!("{named}-elsewhere").as_str());
        let elsewhere = elsewhere.open().perform(operator).await?;
        pull(&elsewhere, &other, operator).await?;
        pull(&elsewhere, &one, operator).await?;
        pull(&one, &other, operator).await?;
        let mut seen = Vec::new();
        for replica in [&one, &elsewhere] {
            let (quarantined, errors) = set_aside(replica, operator).await?;
            assert_eq!(quarantined.len(), 1, "{named}: {errors:?}");
            assert!(!quarantined.contains(&left_out), "{named}: {errors:?}");
            let own = errors.iter().filter(|(rule, _)| *rule == left_out);
            reported_alone(&own.cloned().collect::<Vec<_>>(), &left_out, broken, named);
            let answers = (
                read(replica, operator, "x/v", None).await?,
                read(replica, operator, "y/w", None).await?,
            );
            seen.push((quarantined, errors, answers));
        }
        assert_eq!(seen[0], seen[1], "{named}");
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
            async fn it_sets_no_healthy_rule_aside_for_one_left_out() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                healthy_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_leaves_out_the_same_rules_on_two_replicas() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                either_way_scenario(&session, &peer).await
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
