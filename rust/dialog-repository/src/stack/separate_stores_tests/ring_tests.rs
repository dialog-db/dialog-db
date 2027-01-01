//! Rules that undo one another, on two replicas with a store each that meet
//! at one remote (#1363): however the rules arrive and whatever the replicas
//! write, syncing with no other write comes to rest, and the replicas read
//! the same.
//!
//! Native only, as `separate_stores_tests` is. On wasm the choice of the rule
//! is covered on one store: `induce::tests::it_sets_aside_a_runaway_cascade`
//! and `derived_errors_tests`' rule installed beside a peer's.

use dialog_corpus::selector::Constrained;
use dialog_query::rule::canonical::Label;
use dialog_query::{Any, Statement};
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

use std::slice::from_ref;

use super::*;
use crate::placement::session_layer;
use crate::rules::error::set_aside_attr;
use crate::rules::{
    conclusion_attr, derives_attr, on_attr, reads_attr, source_selector, stored_source_selector,
};

const TAG: &str = "doc/tag";
const COPY: &str = "doc/copy";
const KIND: &str = "doc/kind";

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

/// `rule`, an effect that fires on `on`.
fn effect(on: &str, rule: Json) -> Result<InductiveRule> {
    let rule: InductiveRule = serde_json::from_value(rule)?;
    Ok(rule.labeled(Label {
        trigger: Some(on.into()),
    })?)
}

/// An effect that tags what has a kind `tag`, where it is not tagged so. It
/// fires again when the tag is another: of two, each lifts the guard of the
/// other, and neither writes what the other fires on.
fn tags(tag: &str) -> Result<InductiveRule> {
    effect(
        KIND,
        json!({
            "assert!": field(TAG),
            "when": [
                { "assert": field(KIND), "where": { "this": var("this"), "it": var("kind") } },
                { "assert": "==", "where": { "this": var("it"), "is": tag } }
            ],
            "unless": [{ "assert": field(TAG), "where": { "this": var("this"), "it": tag } }]
        }),
    )
}

/// [`copies`], as an effect that ends: where `to` does not hold it.
fn puts(from: &str, to: &str) -> Result<InductiveRule> {
    effect(
        from,
        json!({
            "assert!": field(to),
            "when": [{ "assert": field(from), "where": { "this": var("this"), "it": var("it") } }],
            "unless": [{ "assert": field(to), "where": { "this": var("this"), "it": var("it") } }]
        }),
    )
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
    for (the, is) in [(TAG, is), (KIND, "page")] {
        changes.associate(
            the.parse().unwrap(),
            "doc:1".parse().unwrap(),
            Value::String(is.into()),
            Cardinality::One,
        );
    }
    changes
}

impl<S: PeerSpace> Apart<S> {
    /// What a read of one value of `the` of `doc:1` answers.
    async fn holds(&self, the: &str) -> Result<Vec<String>> {
        self.values(the, Cardinality::One).await
    }

    /// The values of `the` of `doc:1`: those that stand, of writes that did
    /// not see each other, for `Many`, and the one elected of them for `One`.
    async fn values(&self, the: &str, cardinality: Cardinality) -> Result<Vec<String>> {
        let query = AttributeQuery::new(
            Term::<QueryRelation>::from(QueryRelation::from(the.parse::<Relation>()?)),
            Term::from("doc:1".parse::<Entity>()?),
            Term::<Any>::from(&Term::<String>::var("v")),
            Term::blank(),
            Some(cardinality),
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
        for cardinality in [Cardinality::One, Cardinality::Many] {
            assert_eq!(
                a.values(the, cardinality).await?,
                b.values(the, cardinality).await?,
                "{case}: {the}"
            );
        }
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
    /// The same, beside an effect that copies the tag where the copy is
    /// another, which reads what it writes, and stays.
    Put,
    /// Two effects that tag what has a kind, each where the tag is not its own.
    Guarded,
    /// "w" turns "v", "v" turns "x" and "x" turns "w": every value written
    /// turns.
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
            Ring::Two | Ring::Reopened | Ring::Copied | Ring::Put => {
                (vec![turns("w", "v")?], vec![turns("v", "w")?])
            }
            Ring::Guarded => (vec![tags("w")?], vec![tags("v")?]),
            Ring::Three => (
                vec![turns("w", "v")?, turns("v", "x")?],
                vec![turns("x", "w")?],
            ),
            Ring::Mirrored => (vec![copies(TAG, COPY)?], vec![copies(COPY, TAG)?]),
        })
    }
}

/// Check that `ring` comes to rest, the second replica syncing first where
/// `other_first`.
async fn settles<S: PeerSpace>(
    replicas: Vec<Apart<S>>,
    ring: Ring,
    way: Way,
    values: (&str, &str),
    other_first: bool,
) -> Result<()> {
    let (mut a, mut b) = pair(replicas);
    let case = format!("{ring:?} {way:?} {values:?} other first {other_first}");
    let (mut one, two) = ring.rules()?;
    let turning = [one.clone(), two.clone()].concat();
    match ring {
        Ring::Copied => one.push(copies(TAG, COPY)?),
        Ring::Put => one.push(puts(TAG, COPY)?),
        _ => {}
    }
    let reopened = ring == Ring::Reopened;
    arrive_by((&mut a, &mut b), way, (&one, &two), values, reopened).await?;
    match other_first {
        true => rests(&b, &a, &case).await?,
        false => rests(&a, &b, &case).await?,
    }
    agree(&a, &b, way, &turning.iter().collect::<Vec<_>>(), &case);
    if matches!(ring, Ring::Copied | Ring::Put | Ring::Mirrored) {
        // What the ring left is not compared with its copy: a retraction that
        // uncovers a value a merge did not elect fires no rule for it, ring
        // or none (#2111). The copying goes on for what is written next.
        for (replica, other) in [(&a, &b), (&b, &a)] {
            let next = format!("next of {}", replica.name);
            replica.commit(value(&next)).await?;
            rests(replica, other, &case).await?;
            for the in [TAG, COPY] {
                assert_eq!(other.holds(the).await?, [&*next], "{case}: {the}");
            }
        }
    }
    Ok(())
}

/// Four rules on a tag and a kind that turn from any value of the two, and
/// come to rest from every one without the third alone.
fn four() -> Result<[InductiveRule; 4]> {
    let of = |the: &str, it: &str| json!({ "assert": field(the), "where": { "this": var("this"), "it": it } });
    let is = |name: &str, value: &str| json!({ "assert": "==", "where": { "this": var(name), "is": value } });
    let both = json!({ "with": {
        "it": { "the": TAG, "as": "text:", "cardinality": "one" },
        "kind": { "the": KIND, "as": "text:", "cardinality": "one" }
    } });
    let rule = |head: Json, when: Json| -> Result<InductiveRule> {
        Ok(serde_json::from_value(
            json!({ "assert!": head, "when": when }),
        )?)
    };
    Ok([
        turns("a", "b")?,
        rule(
            field(TAG),
            json!([of(TAG, "b"), of(KIND, "y"), is("it", "a")]),
        )?,
        rule(
            both,
            json!([of(TAG, "b"), of(KIND, "x"), is("it", "a"), is("kind", "y")]),
        )?,
        rule(
            field(KIND),
            json!([of(TAG, "b"), of(KIND, "y"), is("it", "x")]),
        )?,
    ])
}

/// Each replica installs two of the four rules, and has the others by a sync.
/// Then each writes another value, which leads into the cycle at another
/// place, before it hears of the other's. Each sets aside the same rule by
/// itself, and syncing comes to rest with no other set aside.
async fn starts_apart<S: PeerSpace>(replicas: Vec<Apart<S>>, starts: [[&str; 2]; 2]) -> Result<()> {
    let (a, b) = pair(replicas);
    let case = format!("{starts:?}");
    let [one, two, three, four] = four()?;
    b.commit(rules(&[two])).await?;
    b.commit(rules(&[four])).await?;
    a.commit(rules(&[one])).await?;
    a.commit(rules(from_ref(&three))).await?;
    for replica in [&a, &b, &a] {
        replica.sync(Download::QueriedRanges).await?;
    }
    let goes = BTreeSet::from([three.this()]);
    for (replica, start) in [&a, &b].into_iter().zip(starts) {
        let mut changes = Changes::new();
        for (the, is) in [TAG, KIND].into_iter().zip(start) {
            let is = Value::String(is.into());
            changes.associate(the.parse()?, "doc:1".parse()?, is, Cardinality::One);
        }
        replica.commit(changes).await?;
        assert_eq!(replica.aside(), goes, "{case}: {}", replica.name);
    }
    rests(&a, &b, &case).await?;
    for replica in [&a, &b] {
        let said = replica.aside();
        assert!(said.is_subset(&goes), "{case}: {}: {said:?}", replica.name);
    }
    Ok(())
}

#[dialog_common::test]
async fn it_sets_one_rule_aside_on_replicas_that_start_apart() -> Result<()> {
    let starts = [["a", "x"], ["b", "x"], ["a", "y"], ["b", "y"]];
    for (at, one) in starts.into_iter().enumerate() {
        for (beside, two) in starts.into_iter().enumerate() {
            let seed = Seed::new(1440 + 4 * at as u64 + beside as u64);
            let _entropy = seed.entropy();
            let replicas = apart(&seed, volatile_peers(&seed, 2).await).await?;
            starts_apart(replicas, [one, two]).await?;
        }
    }
    let seed = Seed::new(1460);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    let peers = filesystem_peers(&seed, 2, root.path()).await?;
    starts_apart(apart(&seed, peers).await?, [starts[0], starts[2]]).await
}

/// Two cycles that share no value: under the kind "x" two rules turn the tag
/// between "a" and "b", and under "y" two others do. Each replica writes a kind
/// of its own and breaks that cycle, so the two set aside different rules. Once
/// they sync both read one kind and one tag. Nothing a person wrote is lost: the
/// two kinds were written apart and both stand, as without any rule, and one of
/// them is elected.
async fn settles_apart<S: PeerSpace>(replicas: Vec<Apart<S>>, other_first: bool) -> Result<()> {
    const NOTE: &str = "doc/note";
    let (a, b) = pair(replicas);
    let case = format!("other first {other_first}");
    let turns = |kind: &str, from: &str, to: &str| -> Result<InductiveRule> {
        Ok(serde_json::from_value(json!({
            "assert!": field(TAG),
            "when": [
                { "assert": field(TAG), "where": { "this": var("this"), "it": from } },
                { "assert": field(KIND), "where": { "this": var("this"), "it": kind } },
                { "assert": "==", "where": { "this": var("it"), "is": to } }
            ]
        }))?)
    };
    let first = [turns("x", "a", "b")?, turns("x", "b", "a")?];
    let second = [turns("y", "a", "b")?, turns("y", "b", "a")?];
    for rule in first.iter().chain(&second) {
        a.commit(rules(from_ref(rule))).await?;
    }
    for replica in [&a, &b] {
        replica.sync(Download::QueriedRanges).await?;
    }
    let write = |of: &str, facts: &[(&str, &str)], cardinality| -> Result<Changes> {
        let mut changes = Changes::new();
        for (the, is) in facts {
            let is = Value::String((*is).into());
            changes.associate(the.parse()?, of.parse()?, is, cardinality);
        }
        Ok(changes)
    };
    for (replica, kind, ring) in [(&a, "x", &first), (&b, "y", &second)] {
        let mut changes = write("doc:1", &[(TAG, "a"), (KIND, kind)], Cardinality::One)?;
        write("doc:1", &[(NOTE, kind)], Cardinality::Many)?.assert(&mut changes);
        replica.commit(changes).await?;
        let goes = BTreeSet::from([ring[1].this()]);
        assert_eq!(replica.aside(), goes, "{case}: {}", replica.name);
        assert_eq!(replica.holds(TAG).await?, ["b"], "{case}");
        assert_eq!(replica.holds(KIND).await?, [kind], "{case}");
    }
    match other_first {
        true => rests(&b, &a, &case).await?,
        false => rests(&a, &b, &case).await?,
    }
    let known = BTreeSet::from([first[1].this(), second[1].this()]);
    for replica in [&a, &b] {
        assert!(replica.aside().is_subset(&known), "{case}");
        assert_eq!(replica.holds(TAG).await?, ["b"], "{case}");
        assert_eq!(replica.holds(KIND).await?.len(), 1, "{case}");
        assert_eq!(replica.holds(KIND).await?, b.holds(KIND).await?, "{case}");
        let kinds = replica.values(KIND, Cardinality::Many).await?;
        assert_eq!(kinds, ["x", "y"], "{case}: both writes stand");
        let notes = replica.values(NOTE, Cardinality::Many).await?;
        assert_eq!(notes, ["x", "y"], "{case}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_alike_once_replicas_that_broke_two_cycles_sync() -> Result<()> {
    for (at, other_first) in [false, true].into_iter().enumerate() {
        let seed = Seed::new(1470 + at as u64);
        let _entropy = seed.entropy();
        let replicas = apart(&seed, volatile_peers(&seed, 2).await).await?;
        settles_apart(replicas, other_first).await?;
        let seed = Seed::new(1475 + at as u64);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let peers = filesystem_peers(&seed, 2, root.path()).await?;
        settles_apart(apart(&seed, peers).await?, other_first).await?;
    }
    Ok(())
}

/// One more than what `from` holds, while that is under `bound`, in `to`.
fn counts(from: &str, to: &str, bound: u64) -> Result<InductiveRule> {
    let number = |the: &str| json!({ "with": { "n": { "the": the, "as": "integer:", "cardinality": "one" } } });
    Ok(serde_json::from_value(json!({
        "assert!": number(to),
        "when": [
            { "assert": number(from), "where": { "this": var("this"), "n": var("held") } },
            { "assert": "<", "where": { "of": var("held"), "with": bound } },
            { "assert": "math/sum", "where": { "of": var("held"), "with": 1, "is": var("n") } }
        ]
    }))?)
}

/// Two rules that keep firing one another and end, as counting to six does,
/// reach the end they have, and neither is set aside, on either replica.
async fn ends<S: PeerSpace>(replicas: Vec<Apart<S>>, other_first: bool) -> Result<()> {
    const COUNTS: [&str; 2] = ["doc/even", "doc/odd"];
    let (a, b) = pair(replicas);
    a.commit(rules(&[counts(COUNTS[0], COUNTS[1], 6)?])).await?;
    b.commit(rules(&[counts(COUNTS[1], COUNTS[0], 6)?])).await?;
    let mut zero = value("still");
    zero.associate(
        COUNTS[0].parse()?,
        "doc:1".parse()?,
        Value::UnsignedInt(0),
        Cardinality::One,
    );
    a.commit(zero).await?;
    match other_first {
        true => rests(&b, &a, "ends").await?,
        false => rests(&a, &b, "ends").await?,
    }
    for replica in [&a, &b] {
        for (the, held) in COUNTS.into_iter().zip([6, 5]) {
            let selector = Selector::new()
                .the(the.parse::<Relation>()?)
                .of("doc:1".parse::<Entity>()?);
            let claims = replica.stack.primary().claims().select(selector);
            let rows: Vec<_> = claims.perform(&replica.operator).await?.collect().await;
            let mut values = Vec::new();
            for row in rows {
                values.push(row?.to_owned()?.is);
            }
            assert_eq!(
                values,
                [Value::UnsignedInt(held)],
                "{}: {the}",
                replica.name
            );
        }
        assert_eq!(replica.aside(), BTreeSet::new(), "{}", replica.name);
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reaches_the_end_two_rules_have() -> Result<()> {
    for (at, other_first) in [false, true].into_iter().enumerate() {
        let seed = Seed::new(1420 + at as u64);
        let _entropy = seed.entropy();
        ends(
            apart(&seed, volatile_peers(&seed, 2).await).await?,
            other_first,
        )
        .await?;
        let seed = Seed::new(1425 + at as u64);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let peers = filesystem_peers(&seed, 2, root.path()).await?;
        ends(apart(&seed, peers).await?, other_first).await?;
    }
    Ok(())
}

/// Every way and every pair of values of `ring`, for each of `seeds`.
async fn on_volatile(ring: Ring, seeds: Range<u64>) -> Result<()> {
    for seed in seeds.flat_map(|seed| [(seed, false), (seed, true)]) {
        let (seed, other_first) = seed;
        for (at, way) in WAYS.into_iter().enumerate() {
            for (of, values) in VALUES.into_iter().enumerate() {
                let seed = Seed::new(seed * 100 + (at * 3 + of) as u64);
                let _entropy = seed.entropy();
                let replicas = apart(&seed, volatile_peers(&seed, 2).await).await?;
                settles(replicas, ring, way, values, other_first).await?;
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
            // Either replica syncs first, by turns.
            let other_first = (at + of) % 2 == 1;
            let replicas = apart(&seed, peers).await?;
            settles(replicas, ring, way, values, other_first).await?;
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

/// An effect that says in its `unless` when it is done reads what it writes. It
/// is not taken for the ring whose value it follows.
#[dialog_common::test]
async fn it_keeps_an_effect_that_puts_back_what_a_ring_writes() -> Result<()> {
    on_volatile(Ring::Put, 1410..1413).await?;
    on_filesystem(Ring::Put, 1415).await
}

/// Two effects that lift the guards of one another are a ring, though neither
/// writes what the other fires on.
#[dialog_common::test]
async fn it_sets_aside_one_of_two_effects_that_lift_each_others_guard() -> Result<()> {
    on_volatile(Ring::Guarded, 1430..1433).await?;
    on_filesystem(Ring::Guarded, 1435).await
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

/// A ring of many rules, each turning one value into the next: the report of
/// the one set aside ends whichever other rule of it is withdrawn.
#[dialog_common::test]
async fn it_ends_the_report_of_a_long_ring_whichever_rule_is_withdrawn() -> Result<()> {
    const RULES: usize = 24;
    let ring: Vec<InductiveRule> = (0..RULES)
        .map(|at| turns(&format!("v{at}"), &format!("v{}", (at + 1) % RULES)))
        .collect::<Result<_>>()?;
    let last = ring.iter().map(InductiveRule::this).max();
    let last = last.expect("a ring has rules");
    let mut others: Vec<&InductiveRule> = ring.iter().filter(|it| it.this() != last).collect();
    others.sort_by_key(|rule| rule.this());
    for (at, withdrawn) in [3, 20].into_iter().enumerate() {
        let seed = Seed::new(1420 + at as u64);
        let _entropy = seed.entropy();
        let replicas = apart(&seed, volatile_peers(&seed, 2).await).await?;
        let (a, _) = pair(replicas);
        a.commit(rules(&ring)).await?;
        a.commit(value("v0")).await?;
        assert_eq!(a.aside(), BTreeSet::from([last.clone()]), "{withdrawn}");
        let mut gone = Changes::new();
        others[withdrawn].clone().retract(&mut gone);
        a.commit(gone).await?;
        assert_eq!(a.aside(), BTreeSet::new(), "{withdrawn}");
    }
    Ok(())
}

/// A ring that the primary and the layer both hold, on a replica that holds of
/// the layer what names the rules and not their bodies, and whose remote does
/// not answer. A firing reads a body from the primary, so the value that turns
/// the ring lands and one rule is set aside, as where the primary alone holds
/// them.
async fn turns_offline<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, _) = pair(replicas);
    // Enough of others that the bodies stand in blocks of their own.
    let others: Vec<InductiveRule> = (0..2400)
        .map(|at| copies(&format!("doc.many/n{at}"), &format!("doc.copied/n{at}")))
        .collect::<Result<_>>()?;
    // The first and the last of the bodies share a block with what is indexed
    // beside them, so a ring is taken whose rules are named among the others.
    let among = |rule: &InductiveRule| {
        let before = others.iter().filter(|it| it.this() < rule.this()).count();
        (200..400).contains(&before)
    };
    let mut rings = (0..).map(|at| -> Result<_> {
        let to = format!("v{at}");
        Ok([turns("w", &to)?, turns(&to, "w")?])
    });
    let ring = loop {
        let ring = rings.next().context("a ring")??;
        if ring.iter().all(among) {
            break ring;
        }
    };
    a.commit(rules(&ring)).await?;
    let mut layered = rules(&ring);
    layered.merge(rules(&others));
    a.commit(layered.into_layer(notes())).await?;

    let open = async |env: &Failing<_>| -> Result<_> {
        let branch = a.repository.branch("main").open().perform(env).await?;
        Ok(branch.stack().perform(env).await?)
    };
    // The layer's index of rules is here and the bodies of these two are not:
    // what goes is every block that a lookup of one reads, in either index, and
    // that finding the rules and the values does not.
    let layer = a.stack.pointed(&notes()).expect("the layer has a tree");
    let reads = async |selector: Selector<Constrained>| -> Result<_> {
        let env = Failing::cold(a.operator.clone());
        let snapshot = a.repository.snapshot_in(&env, layer.clone())?;
        let claims = snapshot.claims().select(selector).perform(&env).await?;
        let _ = claims.try_collect::<Vec<_>>().await?;
        Ok(env.asked())
    };
    let mut found = HashSet::new();
    let tag: Relation = TAG.parse()?;
    for the in [
        on_attr(),
        reads_attr(),
        derives_attr(),
        conclusion_attr(),
        tag,
    ] {
        found.extend(reads(Selector::new().the(the)).await?);
    }
    let failing = Failing::cold(a.operator.clone());
    let mut lost = false;
    for rule in &ring {
        for (at, body) in [source_selector, stored_source_selector].iter().enumerate() {
            let read = reads(body(&rule.this())).await?;
            let bodies: Vec<_> = read.difference(&found).cloned().collect();
            // A commit that fired a rule reads bodies in the second.
            lost |= at == 1 && !bodies.is_empty();
            for block in bodies {
                failing.fault(block, Fault::Away);
            }
        }
    }
    assert!(lost, "a body stands in a block of its own");
    let stack = open(&failing).await?;
    stack
        .transaction()
        .assert(value("w"))
        .commit()
        .publish()
        .perform(&failing)
        .await?;
    let own = stack.layer(&session_layer()).expect("its own layer");
    let own = own.ephemeral().expect("a session layer");
    let aside: BTreeSet<Entity> = own
        .scan(&Selector::new().the(set_aside_attr()))
        .into_iter()
        .map(|fact| fact.of)
        .collect();
    assert_eq!(aside.len(), 1, "{aside:?}");
    assert!(ring.iter().any(|rule| aside.contains(&rule.this())));
    Ok(())
}

#[dialog_common::test]
async fn it_breaks_a_ring_offline_whose_bodies_in_a_layer_are_not_here() -> Result<()> {
    let seed = Seed::new(1430);
    let _entropy = seed.entropy();
    turns_offline(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_breaks_a_ring_offline_whose_bodies_in_a_layer_are_not_here_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(1431);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    let peers = filesystem_peers(&seed, 2, root.path()).await?;
    turns_offline(apart(&seed, peers).await?).await
}
