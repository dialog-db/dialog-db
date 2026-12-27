//! Rules that undo one another, on two replicas with a store each that meet
//! at one remote (#1363): however the rules arrive and whatever the replicas
//! write, syncing with no other write comes to rest, and the replicas read
//! the same.
//!
//! Native only, as `separate_stores_tests` is. On wasm the choice of the rule
//! is covered on one store: `induce::tests::it_sets_aside_a_runaway_cascade`
//! and `derived_errors_tests`' rule installed beside a peer's.

use dialog_query::Statement;
use serde_json::{Value as Json, json};

use super::*;
use crate::placement::session_layer;
use crate::rules::error::set_aside_attr;

const TAG: &str = "doc/tag";
const COPY: &str = "doc/copy";

/// How two rules reach the replicas.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Way {
    /// `a` installs both, both replicas sync, and each writes its value.
    Local,
    /// `b` writes and syncs, `a` installs both and writes, and `b` pulls.
    Whole,
    /// Each installs one and writes, having seen nothing of the other.
    Merge,
}

const WAYS: [Way; 3] = [Way::Local, Way::Whole, Way::Merge];

/// What `a` and `b` write.
const VALUES: [(&str, &str); 3] = [("w", "v"), ("w", "w"), ("w", "x")];

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn field(the: &str) -> Json {
    json!({ "with": { "it": { "the": the, "as": "text:", "cardinality": "one" } } })
}

/// `doc/tag` of what is tagged `from` becomes `to`.
fn turns(from: &str, to: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": field(TAG),
        "when": [
            { "assert": field(TAG), "where": { "this": var("this"), "it": from } },
            { "assert": "==", "where": { "this": var("it"), "is": to } }
        ]
    }))?)
}

/// `to` of what has `from` is the same.
fn copies(from: &str, to: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": field(to),
        "when": [{ "assert": field(from), "where": { "this": var("this"), "it": var("it") } }]
    }))?)
}

fn rules(rules: &[InductiveRule]) -> Changes {
    let mut changes = Changes::new();
    for rule in rules {
        rule.clone().assert(&mut changes);
    }
    changes
}

fn value(is: &str) -> Changes {
    let mut changes = Changes::new();
    changes.associate(
        TAG.parse().unwrap(),
        "doc:1".parse().unwrap(),
        Value::String(is.into()),
        Cardinality::One,
    );
    changes
}

impl<S: PeerSpace> Apart<S> {
    /// What `the` of `doc:1` holds.
    async fn holds(&self, the: &str) -> Result<Vec<String>> {
        let query = AttributeQuery::from(
            Term::<QueryRelation>::from(QueryRelation::from(the.parse::<Relation>()?))
                .of(Term::<Entity>::var("e"))
                .is(Term::<String>::var("v")),
        );
        let claims: Vec<dialog_query::Claim> = self
            .stack
            .query()
            .select(query)
            .perform(&self.operator)
            .try_vec()
            .await?;
        let mut held: Vec<String> = claims
            .into_iter()
            .filter_map(|claim| match claim.is {
                Value::String(text) => Some(text),
                _ => None,
            })
            .collect();
        held.sort();
        Ok(held)
    }

    /// The rules the replica reports as set aside.
    fn aside(&self) -> BTreeSet<Entity> {
        let own = self.stack.layer(&session_layer()).expect("its own layer");
        let own = own.ephemeral().expect("a session layer");
        let said = own.scan(&Selector::new().the(set_aside_attr()));
        said.into_iter().map(|fact| fact.of).collect()
    }
}

/// Install `one` and `two` by `way`, write `values`, and reopen both
/// replicas where `reopened`, as one does that is upgraded holding them.
async fn arrive_by<S: PeerSpace>(
    (a, b): (&mut Apart<S>, &mut Apart<S>),
    way: Way,
    (one, two): (&[InductiveRule], &[InductiveRule]),
    values: (&str, &str),
    reopened: bool,
) -> Result<()> {
    let both = [one, two].concat();
    match way {
        Way::Local => {
            a.commit(rules(&both)).await?;
            a.sync(Download::QueriedRanges).await?;
            b.sync(Download::QueriedRanges).await?;
            a.commit(value(values.0)).await?;
            b.commit(value(values.1)).await?;
        }
        Way::Whole => {
            b.commit(value(values.1)).await?;
            b.sync(Download::QueriedRanges).await?;
            a.commit(rules(&both)).await?;
            a.commit(value(values.0)).await?;
            a.sync(Download::QueriedRanges).await?;
        }
        Way::Merge => {
            a.commit(rules(one)).await?;
            a.commit(value(values.0)).await?;
            b.commit(rules(two)).await?;
            b.commit(value(values.1)).await?;
        }
    }
    if reopened {
        a.reopen().await?;
        b.reopen().await?;
    }
    Ok(())
}

/// Sync by turns for twelve rounds, and check that the last three moved no
/// head and that both read alike.
async fn rests<S: PeerSpace>(a: &Apart<S>, b: &Apart<S>, case: &str) -> Result<()> {
    let mut heads = Vec::new();
    for _ in 0..12 {
        for replica in [a, b] {
            replica.sync(Download::QueriedRanges).await?;
        }
        heads.push([a, b].map(|replica| replica.stack.primary().revision()));
    }
    assert!(
        heads[8..].windows(2).all(|two| two[0] == two[1]),
        "{case}: a head still moves"
    );
    for the in [TAG, COPY] {
        assert_eq!(a.holds(the).await?, b.holds(the).await?, "{case}: {the}");
    }
    assert_eq!(a.holds(TAG).await?.len(), 1, "{case}");
    Ok(())
}

/// The rule of `ring` set aside where one commit installed them all.
fn last(ring: &[&InductiveRule]) -> Entity {
    let rules = ring.iter().map(|rule| rule.this());
    rules.max().expect("a rule")
}

/// Check what the replicas report of `ring`: one rule of it at most, the same
/// on both, and where one commit installed them, the one that is last.
fn agree<S: PeerSpace>(a: &Apart<S>, b: &Apart<S>, way: Way, ring: &[&InductiveRule], case: &str) {
    let said: BTreeSet<Entity> = a.aside().into_iter().chain(b.aside()).collect();
    assert!(said.len() <= 1, "{case}: {said:?}");
    let known: Vec<Entity> = match way {
        Way::Merge => ring.iter().map(|rule| rule.this()).collect(),
        _ => vec![last(ring)],
    };
    assert!(
        said.iter().all(|rule| known.contains(rule)),
        "{case}: {said:?} of {known:?}"
    );
}

fn pair<S: PeerSpace>(replicas: Vec<Apart<S>>) -> (Apart<S>, Apart<S>) {
    let mut replicas = replicas.into_iter();
    let a = replicas.next().expect("a replica");
    (a, replicas.next().expect("a second"))
}

/// Which rules the replicas hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ring {
    /// "w" turns "v" and "v" turns "w".
    Two,
    /// The same, both replicas opened afresh over what they hold.
    Reopened,
    /// The same, beside a rule that only copies the tag, which stays.
    Copied,
    /// "w" turns "v", "v" turns "x" and "x" turns "w": every value written
    /// turns, so each replica reports the rule, and the same one.
    Three,
    /// The tag copied to `doc/copy` and back. Whether two values chase one
    /// another round it is a matter of which write a merge elects, so a
    /// replica that met it settled reports nothing; one that reports names
    /// the same rule.
    Mirrored,
}

impl Ring {
    /// The rules of the ring that the first replica installs, and those the
    /// second does.
    fn rules(self) -> Result<(Vec<InductiveRule>, Vec<InductiveRule>)> {
        Ok(match self {
            Ring::Two | Ring::Reopened | Ring::Copied => {
                (vec![turns("w", "v")?], vec![turns("v", "w")?])
            }
            Ring::Three => (
                vec![turns("w", "v")?, turns("v", "x")?],
                vec![turns("x", "w")?],
            ),
            Ring::Mirrored => (vec![copies(TAG, COPY)?], vec![copies(COPY, TAG)?]),
        })
    }
}

async fn settles<S: PeerSpace>(
    replicas: Vec<Apart<S>>,
    ring: Ring,
    way: Way,
    values: (&str, &str),
) -> Result<()> {
    let (mut a, mut b) = pair(replicas);
    let case = format!("{ring:?} {way:?} {values:?}");
    let (mut one, two) = ring.rules()?;
    let turning = [one.clone(), two.clone()].concat();
    if ring == Ring::Copied {
        one.push(copies(TAG, COPY)?);
    }
    let reopened = ring == Ring::Reopened;
    arrive_by((&mut a, &mut b), way, (&one, &two), values, reopened).await?;
    rests(&a, &b, &case).await?;
    agree(&a, &b, way, &turning.iter().collect::<Vec<_>>(), &case);
    if matches!(ring, Ring::Copied | Ring::Mirrored) {
        assert_eq!(a.holds(TAG).await?, a.holds(COPY).await?, "{case}: copied");
    }
    if ring == Ring::Three {
        assert_eq!(a.aside().len(), 1, "{case}");
        assert_eq!(a.aside(), b.aside(), "{case}");
    }
    Ok(())
}

/// Every way and every pair of values of `ring`, for each of `seeds`.
async fn on_volatile(ring: Ring, seeds: Range<u64>) -> Result<()> {
    for seed in seeds {
        for (at, way) in WAYS.into_iter().enumerate() {
            for (of, values) in VALUES.into_iter().enumerate() {
                let seed = Seed::new(seed * 100 + (at * 3 + of) as u64);
                let _entropy = seed.entropy();
                let replicas = apart(&seed, volatile_peers(&seed, 2).await).await?;
                settles(replicas, ring, way, values).await?;
            }
        }
    }
    Ok(())
}

/// [`on_volatile`], once, on the filesystem.
async fn on_filesystem(ring: Ring, seed: u64) -> Result<()> {
    for (at, way) in WAYS.into_iter().enumerate() {
        for (of, values) in VALUES.into_iter().enumerate() {
            let seed = Seed::new(seed * 100 + (at * 3 + of) as u64);
            let _entropy = seed.entropy();
            let root = tempfile::tempdir()?;
            let peers = filesystem_peers(&seed, 2, root.path()).await?;
            settles(apart(&seed, peers).await?, ring, way, values).await?;
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_rests_where_two_rules_undo_one_another() -> Result<()> {
    on_volatile(Ring::Two, 1363..1368).await
}

#[dialog_common::test]
async fn it_rests_where_two_rules_undo_one_another_on_the_filesystem() -> Result<()> {
    on_filesystem(Ring::Two, 1370).await
}

#[dialog_common::test]
async fn it_rests_where_replicas_that_held_the_ring_are_opened_afresh() -> Result<()> {
    on_volatile(Ring::Reopened, 1371..1374).await?;
    on_filesystem(Ring::Reopened, 1375).await
}

#[dialog_common::test]
async fn it_keeps_a_rule_that_copies_what_a_ring_writes() -> Result<()> {
    on_volatile(Ring::Copied, 1380..1383).await?;
    on_filesystem(Ring::Copied, 1385).await
}

#[dialog_common::test]
async fn it_sets_aside_one_rule_of_three_on_both() -> Result<()> {
    on_volatile(Ring::Three, 1390..1393).await?;
    on_filesystem(Ring::Three, 1395).await
}

#[dialog_common::test]
async fn it_rests_where_two_rules_copy_each_way() -> Result<()> {
    on_volatile(Ring::Mirrored, 1400..1403).await?;
    on_filesystem(Ring::Mirrored, 1405).await
}

/// One replica installs a rule, and the other, once it has synced that, one
/// that undoes it: whichever has the greater identity, the later is set aside,
/// on both. Once it is withdrawn, neither replica reports it.
async fn later<S: PeerSpace>(
    replicas: Vec<Apart<S>>,
    (first, second): (InductiveRule, InductiveRule),
    left: &str,
) -> Result<()> {
    let (a, b) = pair(replicas);
    a.commit(rules(from_ref(&first))).await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    b.commit(rules(from_ref(&second))).await?;
    b.sync(Download::QueriedRanges).await?;
    a.sync(Download::QueriedRanges).await?;
    a.commit(value("w")).await?;
    rests(&a, &b, "later").await?;
    for replica in [&a, &b] {
        assert_eq!(replica.holds(TAG).await?, [left], "{}", replica.name);
    }
    assert_eq!(a.aside(), BTreeSet::from([second.this()]));
    assert!(b.aside().is_subset(&a.aside()), "{:?}", b.aside());

    let mut gone = Changes::new();
    second.retract(&mut gone);
    b.commit(gone).await?;
    rests(&a, &b, "withdrawn").await?;
    for replica in [&a, &b] {
        assert_eq!(replica.aside(), BTreeSet::new(), "{}", replica.name);
    }
    Ok(())
}

/// A ring of two, by which rule is installed first, and the value it leaves.
fn in_turn() -> Result<[((InductiveRule, InductiveRule), &'static str); 2]> {
    let (one, two) = (turns("w", "v")?, turns("v", "w")?);
    Ok([((one.clone(), two.clone()), "v"), ((two, one), "w")])
}

#[dialog_common::test]
async fn it_sets_aside_the_rule_installed_later() -> Result<()> {
    for (at, (rules, left)) in in_turn()?.into_iter().enumerate() {
        let seed = Seed::new(1410 + at as u64);
        let _entropy = seed.entropy();
        let replicas = apart(&seed, volatile_peers(&seed, 2).await).await?;
        later(replicas, rules, left).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_sets_aside_the_rule_installed_later_on_the_filesystem() -> Result<()> {
    for (at, (rules, left)) in in_turn()?.into_iter().enumerate() {
        let seed = Seed::new(1415 + at as u64);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let peers = filesystem_peers(&seed, 2, root.path()).await?;
        later(apart(&seed, peers).await?, rules, left).await?;
    }
    Ok(())
}
