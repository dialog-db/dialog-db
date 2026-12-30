//! A replica that holds none of the tree joins stored relations in the round
//! trips their ranges take: what decides how they are joined is asked beside
//! the ranges fetched ahead, and not before them (#1432).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::future::Future;
#[cfg(not(target_arch = "wasm32"))]
use std::path::Path;
#[cfg(not(target_arch = "wasm32"))]
use std::pin::Pin;
#[cfg(not(target_arch = "wasm32"))]
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Fact, Instruction, Value};
use dialog_credentials::Credential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::DeductiveRule;
use dialog_query::attribute::Relation;
use dialog_query::constraint::LessThan;
use dialog_query::optional::OptionalAttributeQuery;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{
    AttributeQuery, ConceptQuery, Constraint, Entity, Parameters, Premise, Proposition, Term, the,
};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
#[cfg(not(target_arch = "wasm32"))]
use dialog_storage::provider::storage::NativeSpace;
use dialog_storage::resource::Resource as _;
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Counting, Order, connect};
use crate::{Download, RepositoryExt as _, SiteAddress};

/// Entities enough that a relation of theirs takes several leaves.
const ENTITIES: u32 = 1_500;

/// What lists every entity.
const LIST: &str = "id:list";

fn held() -> Result<Changes> {
    let mut facts = Vec::new();
    for at in 0..ENTITIES {
        let of: Entity = format!("id:{:08x}", at.wrapping_mul(2_654_435_761)).parse()?;
        for the in ["join/a", "join/b", "join/c"] {
            let is = Value::String(format!("{the} {at:0>40}"));
            let (the, of) = (the.parse()?, of.clone());
            facts.push(Instruction::Assert(Fact { the, of, is }, Cardinality::Many));
        }
        let (the, is) = ("join/listed".parse()?, Value::Entity(of));
        let of = LIST.parse()?;
        facts.push(Instruction::Assert(Fact { the, of, is }, Cardinality::Many));
    }
    Ok(facts.into_iter().collect())
}

/// A rule, so that to ask whether one derives a relation takes reads of the
/// tree.
fn derived() -> Result<DeductiveRule> {
    derives("join/derived", "join/c")
}

/// The rule that derives `the` of what holds `from`.
fn derives(the: &str, from: &str) -> Result<DeductiveRule> {
    let of = json!({ "?": { "name": "of" } });
    let is = json!({ "?": { "name": "is" } });
    let rule: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{ "attribute": { "the": the, "cardinality": "many" }, "of": of, "is": is }],
        "when": [{
            "assert": { "the": { "symbol:": from }, "cardinality": "many" },
            "where": { "of": of, "is": is }
        }]
    }))?;
    Ok(rule.compile()?)
}

/// `(?this the ?name)`.
fn stored(the: Relation, name: &str) -> AttributeQuery {
    AttributeQuery::new(
        Term::from(the),
        Term::<Entity>::var("this"),
        Term::var(name),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    )
}

fn required(the: Relation, name: &str) -> Premise {
    Premise::Assert(Proposition::Attribute(Box::new(stored(the, name))))
}

/// One relation read alone, first, and the joins: of two relations, of three,
/// of one with the values of one entity, and of one with an optional other,
/// whose range is not fetched ahead. With each, how many round trips more than
/// the one read alone it may take, with its ranges fetched ahead and without.
fn reads() -> Result<Vec<(&'static str, [usize; 2], PremiseQuery)>> {
    let optional = OptionalAttributeQuery::new(
        Term::from(the!("join/b")),
        Term::<Entity>::var("this"),
        Term::var("b"),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    );
    let listed = AttributeQuery::new(
        Term::from(the!("join/listed")),
        Term::from(LIST.parse::<Entity>()?),
        Term::var("this"),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    );
    let listed = Premise::Assert(Proposition::Attribute(Box::new(listed)));
    let (a, b, c) = (
        || required(the!("join/a"), "a"),
        || required(the!("join/b"), "b"),
        || required(the!("join/c"), "c"),
    );
    Ok(vec![
        ("one", [0, 0], PremiseQuery::new(vec![a()], ["this", "a"])?),
        (
            "two",
            [0, 2],
            PremiseQuery::new(vec![a(), b()], ["this", "a", "b"])?,
        ),
        (
            "three",
            [0, 3],
            PremiseQuery::new(vec![a(), b(), c()], ["this", "a", "b", "c"])?,
        ),
        (
            "listed",
            [0, 2],
            PremiseQuery::new(vec![listed, b()], ["this", "b"])?,
        ),
        (
            "optional",
            [2, 3],
            PremiseQuery::new(vec![a(), optional.into()], ["this", "a", "b"])?,
        ),
    ])
}

/// A session, and the peer it is of.
#[cfg(not(target_arch = "wasm32"))]
type Opened = Result<(Peer<NativeSpace, Session>, Peer<NativeSpace>)>;

/// Fresh filesystem replicas, each in a directory of its own under `root`.
#[cfg(not(target_arch = "wasm32"))]
fn replicas(root: &Path) -> impl Fn() -> Pin<Box<dyn Future<Output = Opened>>> {
    let made = AtomicUsize::new(0);
    move || {
        let at = made.fetch_add(1, Ordering::Relaxed);
        let root = root.join(at.to_string());
        Box::pin(async move { filesystem_session_with_peer(&root).await })
    }
}

/// How many rows a read answered, and the blocks of each round trip it took.
type Counted = (usize, Vec<usize>);

/// Each of `queries`, over `facts` and `rule`, read whole by fresh replicas
/// that hold none of them: with its ranges fetched ahead, and with nothing, and
/// each of these in `orders`. All read one tree, written by fixed keys: where a
/// tree is cut follows them, and with it the trips.
async fn counted<S, Make, Made>(
    peers: Make,
    facts: Changes,
    rule: DeductiveRule,
    queries: &[PremiseQuery],
    orders: &[Order],
) -> Result<Vec<[Vec<Counted>; 2]>>
where
    S: PeerSpace,
    Make: Fn() -> Made,
    Made: Future<Output = Result<(Peer<S, Session>, Peer<S>)>>,
{
    let seed = Seed::new(1432);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("cold-join"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("cold-join"));
    let site = FileSystem::open(&location).await?;
    repository
        .did()
        .credential()
        .key("self")
        .save(Credential::Signer(repository.credential().clone()))
        .perform(&site)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;
    upstream
        .transaction()
        .integrate(facts)
        .assert(rule)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    upstream.push().perform(&operator).await?.context("push")?;

    let mut all = Vec::new();
    for query in queries {
        let mut both = [Vec::new(), Vec::new()];
        for (ahead, order) in [true, false]
            .into_iter()
            .flat_map(|ahead| orders.iter().map(move |order| (ahead, *order)))
        {
            let (session, peer) = peers().await?;
            let grant = repository
                .access()
                .claim(&repository)
                .delegate(peer.did())
                .perform(&operator)
                .await?;
            peer.access().save(grant).perform(&session).await?;
            let replica = peer
                .space(unique_name("replica"))
                .open()
                .perform(&session)
                .await?;
            let origin = connect("origin", address.clone(), repository.did(), &session).await?;
            let branch = replica.branch("main").open().perform(&session).await?;
            let tracked = origin.branch("main").open().perform(&session).await?;
            branch.set_upstream(tracked).perform(&session).await?;
            branch
                .pull(Download::MinimalRanges)
                .perform(&session)
                .await?
                .context("the replica adopts the head")?;
            let counting = Counting::new(session);
            let env = match ahead {
                true => counting,
                false => counting.on_demand().await,
            };
            let source = branch.query();
            let read = source.select(query.clone()).perform(&env);
            // Counted by what waits for what: a count that polls until the
            // others of a round are answered never lets a browser answer them.
            let (rows, rounds) = env.rounds(order, read.try_vec()).await;
            let rows: Vec<PremiseRow> = rows?;
            both[usize::from(!ahead)].push((rows.len(), rounds));
        }
        all.push(both);
    }
    Ok(all)
}

/// Every read, made whole by a fresh replica with its ranges fetched ahead and
/// by another with nothing. A join of relations in order fetches them together,
/// so it takes the trips of one of them alone, and on demand those to find
/// where the others begin. It took one more where it asked whether a rule
/// derives a relation before it fetched any.
async fn assert_asks_beside_what_it_fetches<S, Make, Made>(peers: Make) -> Result<()>
where
    S: PeerSpace,
    Make: Fn() -> Made,
    Made: Future<Output = Result<(Peer<S, Session>, Peer<S>)>>,
{
    let reads = reads()?;
    let queries: Vec<_> = reads.iter().map(|(_, _, query)| query.clone()).collect();
    let counts = counted(peers, held()?, derived()?, &queries, &[Order::Together]).await?;
    let mut wrong = Vec::new();
    let mut alone: Option<Vec<usize>> = None;
    for ((name, more, _), both) in reads.iter().zip(counts) {
        let mut trips = Vec::new();
        for (rows, rounds) in both.into_iter().flatten() {
            assert_eq!(rows, ENTITIES as usize, "{name}");
            trips.push(rounds.len());
        }
        let alone = alone.get_or_insert_with(|| trips.clone());
        let bound = [alone[0] + more[0], alone[1] + more[1]];
        if trips[0] == 0 || trips[0] > bound[0] || trips[1] > bound[1] {
            wrong.push(format!(
                "{name}: {trips:?} trips ahead and on demand, where {bound:?} do"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_joins_in_the_trips_its_ranges_take_on_a_volatile_replica() -> Result<()> {
    assert_asks_beside_what_it_fetches(|| async { Ok(test_session_with_peer().await) }).await
}

/// Native only: the filesystem provider is the native one. In the browser a
/// replica is kept in IndexedDB, and the web run of
/// `it_joins_in_the_trips_its_ranges_take_on_a_volatile_replica` pins the
/// same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_joins_in_the_trips_its_ranges_take_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    assert_asks_beside_what_it_fetches(replicas(root.path())).await
}

/// The entities whose number [`cards`] holds.
const CARDS: usize = 2_000;

/// A number of each entity and a value a rule derives another relation of,
/// with others beside them.
fn cards() -> Result<Changes> {
    let entity = |at: usize| format!("p:{}", 1_000_000 + at).parse::<Entity>();
    let mut facts = Vec::new();
    for at in 0..CARDS {
        for (the, is) in [
            ("card/k", Value::UnsignedInt(at as u128)),
            ("card/a", Value::UnsignedInt(at as u128 % 7)),
            ("card/b", Value::UnsignedInt(at as u128 % 7)),
            ("card/far", Value::Entity(entity(at * 7_919 % CARDS)?)),
            ("card/next", Value::Entity(entity(at + 1)?)),
        ] {
            let (the, of) = (the.parse()?, entity(at)?);
            facts.push(Instruction::Assert(Fact { the, of, is }, Cardinality::Many));
        }
    }
    Ok(facts.into_iter().collect())
}

/// The cards whose number is less than `below`, with the relation `with`.
fn below(below: u128, with: Relation) -> Result<PremiseQuery> {
    let limit = Term::Constant(Value::UnsignedInt(below));
    let less = Constraint::LessThan(LessThan::new(Term::var("k"), limit));
    let premises = vec![
        required(the!("card/k"), "k"),
        Premise::Assert(Proposition::Constraint(less)),
        required(with, "a"),
    ];
    Ok(PremiseQuery::new(premises, ["this", "a"])?)
}

/// A join with a relation a rule derives reads on in what it joins while it
/// waits for the rules, whichever answer comes first (#2032). It held the rows
/// unread meanwhile, and asked for their next blocks a trip later.
async fn assert_reads_on_while_it_waits_for_rules<S, Make, Made>(peers: Make) -> Result<()>
where
    S: PeerSpace,
    Make: Fn() -> Made,
    Made: Future<Output = Result<(Peer<S, Session>, Peer<S>)>>,
{
    let bounds = [(30, 4), (200, 5)];
    let queries = bounds.map(|(limit, _)| below(limit, the!("made/a")));
    let queries = queries.into_iter().collect::<Result<Vec<_>>>()?;
    let rule = derives("made/a", "card/a")?;
    let counts = counted(peers, cards()?, rule, &queries, &Order::ALL).await?;
    for ((limit, trips), counts) in bounds.into_iter().zip(counts) {
        for (ahead, counts) in [true, false].into_iter().zip(counts) {
            for (order, (rows, rounds)) in Order::ALL.into_iter().zip(counts) {
                assert_eq!(rows as u128, limit);
                assert!(
                    rounds.len() <= trips,
                    "below {limit}, ahead {ahead}, {order:?}: {rounds:?}, where {trips} trips do"
                );
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_on_while_it_waits_for_rules_on_a_volatile_replica() -> Result<()> {
    assert_reads_on_while_it_waits_for_rules(|| async { Ok(test_session_with_peer().await) }).await
}

/// Native only, as
/// `it_joins_in_the_trips_its_ranges_take_on_a_filesystem_replica` is: the
/// web run of `it_reads_on_while_it_waits_for_rules_on_a_volatile_replica`
/// pins the same in the browser.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_on_while_it_waits_for_rules_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    assert_reads_on_while_it_waits_for_rules(replicas(root.path())).await
}

/// A join from each card to another, fetched on demand, looks up the cards of
/// many rows together, as a peer whose fetch budget is zero does (#2340).
/// Where the first lookup offered ahead is refused instead, each row waits for
/// the one before it.
#[dialog_common::test]
async fn it_looks_up_many_rows_together_on_demand() -> Result<()> {
    let looked_up = AttributeQuery::new(
        Term::from(the!("card/a")),
        Term::<Entity>::var("far"),
        Term::var("a"),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    );
    let premises = vec![
        required(the!("card/far"), "far"),
        Premise::Assert(Proposition::Attribute(Box::new(looked_up))),
    ];
    let query = PremiseQuery::new(premises, ["this", "a"])?;
    let rule = derives("made/a", "card/a")?;
    let peers = || async { Ok(test_session_with_peer().await) };
    let counts = counted(peers, cards()?, rule, &[query], &[Order::Together]).await?;
    for (rows, rounds) in counts.into_iter().flatten().flatten() {
        assert_eq!(rows, CARDS);
        assert!(rounds.len() <= 9, "{rounds:?}");
    }
    Ok(())
}

/// A concept of two fields and a comparison that most cards pass reads the
/// fields side by side, as without the comparison, and not one card after
/// another by its number (#2265). One that few pass reads those few, also where
/// another relation holds a value of the range for every card. So does one
/// beside a field that few cards hold.
#[dialog_common::test]
async fn it_waits_for_a_filtered_concept_no_longer_than_for_the_whole() -> Result<()> {
    const MANY: u32 = 6_000;
    let mut facts = Vec::new();
    for at in 0..MANY {
        let of: Entity = format!("id:{at:08x}").parse()?;
        let sale = (at % 60 == 0).then_some(("deal/sale", at));
        let every = [
            ("deal/price", at),
            ("deal/stock", at * 13 % 977),
            ("deal/closed", 0),
        ];
        for (the, is) in every.into_iter().chain(sale) {
            let (the, is) = (the.parse()?, Value::UnsignedInt(is.into()));
            let of = of.clone();
            facts.push(Instruction::Assert(Fact { the, of, is }, Cardinality::One));
        }
    }
    let below = |other: &str, most: Option<u32>| -> Result<PremiseQuery> {
        let predicate = serde_json::from_value(json!({ "with": {
            "price": { "the": "deal/price", "as": "natural:" },
            "other": { "the": other, "as": "natural:" }
        }}))?;
        let mut terms = Parameters::new();
        // The fields under names of the query's own.
        for (field, name) in [("this", "deal"), ("price", "cost"), ("other", "left")] {
            terms.insert(field.into(), Term::var(name));
        }
        let concept = ConceptQuery { predicate, terms };
        let mut premises = vec![Premise::Assert(Proposition::Concept(concept))];
        if let Some(most) = most {
            let passes = LessThan::new(Term::var("cost"), Term::constant(most));
            premises.push(Premise::Assert(Proposition::Constraint(
                Constraint::LessThan(passes),
            )));
        }
        Ok(PremiseQuery::new(premises, ["deal", "cost", "left"])?)
    };
    let peers = || async { Ok(test_session_with_peer().await) };
    let queries = [
        below("deal/stock", None)?,
        below("deal/stock", Some(4_800))?,
        below("deal/stock", Some(60))?,
        below("deal/sale", Some(4_800))?,
        below("deal/sale", None)?,
    ];
    let rule = derives("made/price", "deal/price")?;
    let held = facts.into_iter().collect();
    let counts = counted(peers, held, rule, &queries, &[Order::Together]).await?;
    let requests = |rounds: &[usize]| rounds.iter().sum::<usize>();
    for ahead in [0, 1] {
        let [
            (rows, whole),
            (passed, wide),
            (left, narrow),
            (sold, sparse),
            (_, sales),
        ] = [0, 1, 2, 3, 4].map(|query: usize| &counts[query][ahead][0]);
        assert_eq!([*rows, *passed, *left, *sold], [6_000, 4_800, 60, 80]);
        assert!(wide.len() <= whole.len() + 1, "{wide:?} for {whole:?}");
        assert!(narrow.len() <= whole.len() + 1, "{narrow:?} for {whole:?}");
        assert!(
            2 * requests(narrow) < requests(whole),
            "{narrow:?} for {whole:?}"
        );
        assert!(sparse.len() <= sales.len(), "{sparse:?} for {sales:?}");
    }
    Ok(())
}
