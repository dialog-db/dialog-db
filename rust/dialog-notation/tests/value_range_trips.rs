//! What a range of the values of a one-valued relation costs a replica that
//! holds none of the database, beside what reading the whole relation costs
//! it: the round trips it waits for one after another and the blocks it asks
//! for.
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of. What the reads answer on either
//! platform is pinned in `dialog-query` (`attribute/query/only/way_tests.rs`).
#![cfg(not(target_arch = "wasm32"))]

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Cardinality, Changes, Entity, FetchBudget, Speculation, Statement as _, Update as _, Value,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::{Analyzer, Step, StoredRules, answer, apply, check};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_peer::{Peer, Session};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{
    Branch, Download, LayerDeclaration, LayerType, Repository, RepositoryExt as _, SiteAddress,
    Stack, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};
use futures_util::StreamExt as _;
use std::pin::pin;

/// How many entities each relation has, over every layer.
const SIZE: usize = 6_000;

/// `:v/near` numbers the entities in their own order, `:v/far` in another,
/// and `:v/state` holds one of two texts. The others are there where a site
/// is made with them.
const CLAIMS: &str = "
(concept :v/near :the eg.v/near :as natural)
(concept :v/far :the eg.v/far :as natural)
(concept :v/state :the eg.v/state :as text)
(concept :v/a :the eg.v/a :as natural)
(concept :v/b :the eg.v/b :as natural)
(concept :v/c :the eg.v/c :as natural)
(concept :v/d :the eg.v/d :as natural)
(concept :v/e :the eg.v/e :as natural)
(concept :v/f :the eg.v/f :as natural)
";

/// The relations a site may have beside the three.
const MORE: [&str; 6] = ["a", "b", "c", "d", "e", "f"];

type Operator = Peer<VolatileSpace, Session>;

struct Site {
    claims: &'static str,
    address: SiteAddress,
    vault: Did,
    repository: Repository<dialog_credentials::SignerCredential>,
    operator: Operator,
}

fn layer(at: usize) -> Result<Entity> {
    Ok(match at {
        0 => "memory:".parse()?,
        at => format!("memory:layer-{at}").parse()?,
    })
}

/// The place of the entity that `:v/far` gives the number `at`.
fn far(at: usize) -> usize {
    (at * 7_919) % SIZE
}

fn entity(at: usize) -> Result<Entity> {
    Ok(format!("p:{}", 1_000_000 + at).parse()?)
}

/// The facts of layer `at` of `layers`, which hold the numbers in turn.
fn entries(changes: &mut Changes, at: usize, layers: usize) -> Result<()> {
    for number in (at..SIZE).step_by(layers) {
        let state = if number % 2 == 0 { "open" } else { "done" };
        for (the, of, is) in [
            ("eg.v/near", number, Value::UnsignedInt(number as u128)),
            ("eg.v/far", far(number), Value::UnsignedInt(number as u128)),
            ("eg.v/state", number, Value::String(state.into())),
        ] {
            changes.associate_in(layer(at)?, the.parse()?, entity(of)?, is, Cardinality::One);
        }
    }
    Ok(())
}

/// A served repository of `layers` layers, which hold the facts between them.
async fn site(layers: usize) -> Result<Site> {
    site_with(layers, &[]).await
}

/// So is this, the first layer holding the relations of `more` too.
async fn site_with(layers: usize, more: &[&str]) -> Result<Site> {
    let seed = Seed::new(1_694 + layers as u64);
    site_of(seed, CLAIMS, layers, |own, at| {
        entries(own, at, layers)?;
        for name in more.iter().filter(|_| at == 0) {
            for at in 0..SIZE {
                let (the, is) = (format!("eg.v/{name}"), Value::UnsignedInt(at as u128));
                own.associate_in(layer(0)?, the.parse()?, entity(at)?, is, Cardinality::One);
            }
        }
        Ok(())
    })
    .await
}

/// A served repository of `seed` that says `claims`, each of its `layers`
/// layers holding the facts that `entries` gives for it.
async fn site_of(
    seed: Seed,
    claims: &'static str,
    layers: usize,
    entries: impl Fn(&mut Changes, usize) -> Result<()>,
) -> Result<Site> {
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("value-range-trips"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("value-range-trips"));
    let files = FileSystem::open(&location).await?;
    repository
        .did()
        .credential()
        .key("self")
        .save(dialog_credentials::Credential::Signer(
            repository.credential().clone(),
        ))
        .perform(&files)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let vault = seed.signer("vault").await?.did();
    let origin = contact(vault.clone());
    origin
        .clone()
        .add_address(address.clone())
        .name("origin")
        .perform(&operator)
        .await?;
    let remote = origin
        .connect()
        .repository(repository.did())
        .open()
        .perform(&operator)
        .await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;

    let mut author = Analyzer::new()?;
    let checked = check(&author, &upstream, claims, &operator).await?;
    assert_eq!(checked.refusals().next(), None);
    apply(&mut author, &upstream, &checked, &operator).await?;
    let mut own = Changes::new();
    for at in 1..layers {
        LayerDeclaration::new(layer(at)?, LayerType::Branch).assert(&mut own);
    }
    entries(&mut own, 0)?;
    upstream
        .transact(async |transaction| {
            Ok::<_, dialog_repository::CommitError>(transaction.integrate(own.clone()))
        })
        .perform(&operator)
        .await?;
    upstream.refresh(&operator).await?;
    let stack = upstream.stack().perform(&operator).await?;
    if layers > 1 {
        let mut changes = Changes::new();
        for at in 1..layers {
            entries(&mut changes, at)?;
        }
        stack.assert(changes).perform(&operator).await?;
    }
    stack
        .sync(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    Ok(Site {
        claims,
        address,
        vault,
        repository,
        operator,
    })
}

/// What a read costs: the round trips it waits for one after another, and the
/// blocks it asks for.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Cost {
    trips: u64,
    blocks: u64,
}

const NOTHING: Cost = Cost {
    trips: 0,
    blocks: 0,
};

/// A replica that has pulled the head of `site`, and nothing else of it.
struct Replica {
    branch: Branch,
    stack: Stack,
    session: Operator,
    analyzer: Analyzer,
}

impl Replica {
    async fn of(site: &Site, ahead: bool) -> Result<Self> {
        let joiner = Seed::new(9_380);
        let _entropy: entropy::Seeded = joiner.entropy();
        let (session, peer) = joiner.session_with_peer().await;
        if !ahead {
            let queue = Provider::<Speculation>::execute(&session, ()).await;
            queue.set_budget(FetchBudget::ZERO);
        }
        peer.access()
            .save(
                site.repository
                    .access()
                    .claim(&site.repository)
                    .delegate(peer.did())
                    .perform(&site.operator)
                    .await?,
            )
            .perform(&session)
            .await?;
        let replica = peer
            .space(joiner.name("replica"))
            .open()
            .perform(&session)
            .await?;
        let origin = contact(site.vault.clone());
        origin
            .clone()
            .add_address(site.address.clone())
            .name("origin")
            .perform(&session)
            .await?;
        let remote = origin
            .connect()
            .repository(site.repository.did())
            .open()
            .perform(&session)
            .await?;
        let branch = replica.branch("main").open().perform(&session).await?;
        let tracked = remote.branch("main").open().perform(&session).await?;
        branch.set_upstream(tracked).perform(&session).await?;
        branch
            .pull(Download::MinimalRanges)
            .perform(&session)
            .await?
            .context("the replica adopts the head")?;
        let stack = branch.stack().perform(&session).await?;
        let mut analyzer = Analyzer::new()?;
        let told = check(&analyzer, StoredRules::None, site.claims, &session).await?;
        analyzer.applied(&told);
        Ok(Self {
            branch,
            stack,
            session,
            analyzer,
        })
    }

    /// How many rows `asked` answers, and what it costs.
    async fn read(&self, asked: &str) -> Result<(usize, Cost)> {
        let checked = check(&self.analyzer, StoredRules::None, asked, &self.session).await?;
        assert_eq!(checked.refusals().next(), None, "{asked}");
        simulation::lockstep(true);
        simulation::reset_tally();
        let (chain, gets) = (simulation::longest_chain(), simulation::get_ledger());
        let answers = answer(&self.stack, &checked, &self.session).await;
        let cost = Cost {
            trips: simulation::longest_chain() - chain,
            blocks: simulation::get_ledger().since(&gets).unique_blocks(),
        };
        simulation::lockstep(false);
        let answered = answers.forms.into_iter().next().context("one form")?;
        let rows = answered
            .answered
            .map_err(|error| anyhow::anyhow!("{asked}: {error:?}"))?;
        Ok((rows.len(), cost))
    }
}

impl Replica {
    /// What the first `wanted` rows of `asked` cost a reader that stops there.
    async fn read_first(&self, asked: &str, wanted: usize) -> Result<Cost> {
        let checked = check(&self.analyzer, StoredRules::None, asked, &self.session).await?;
        assert_eq!(checked.refusals().next(), None, "{asked}");
        let query = checked.steps().iter().find_map(|step| match step {
            Step::Query(query) => Some(query),
            _ => None,
        });
        let query = query.context("a query")?;
        let mut layer = self.stack.query();
        for rule in query.rules().iter() {
            layer = layer.with(rule.clone());
        }
        simulation::lockstep(true);
        simulation::reset_tally();
        let (chain, gets) = (simulation::longest_chain(), simulation::get_ledger());
        {
            let read = layer.select(query.select.clone()).perform(&self.session);
            let mut read = pin!(read);
            for _ in 0..wanted {
                read.next().await.context("a row")??;
            }
        }
        let cost = Cost {
            trips: simulation::longest_chain() - chain,
            blocks: simulation::get_ledger().since(&gets).unique_blocks(),
        };
        simulation::lockstep(false);
        Ok(cost)
    }
}

/// A reader that takes the first row of a value that many entities have, and
/// stops, has not fetched the relation for it. Nor has one that asks for few
/// rows whose cells lie side by side: it reads the leaves they are in, and
/// the index over the relation.
#[tokio::test(start_paused = true)]
async fn few_rows_do_not_fetch_the_relation() -> Result<()> {
    let _alone = simulation::counting().await;
    let site = site(1).await?;
    for ahead in [false, true] {
        for asked in [
            "(select (?p :v/state \"open\"))",
            "(select (?p :v/state ?s))",
        ] {
            let replica = Replica::of(&site, ahead).await?;
            let first = replica.read_first(asked, 1).await?;
            assert!(first.trips <= 2 && first.blocks <= 3, "{asked} {first:?}");
        }
        for rows in [1, 10, 50] {
            let to = SIZE / 2 + rows;
            let asked = format!("(select (?p :v/near ?v) (?v >= {}) (?v < {to}))", SIZE / 2);
            let cost = cold(&site, ahead, &asked, rows).await?;
            assert!(cost.trips <= 3 && cost.blocks <= 5, "{asked} {cost:?}");
        }
    }
    Ok(())
}

/// So it is however large the relation, and whatever of it is held. A replica
/// that has read its first and its last entity holds both ends of it and
/// nothing between, which is not the relation.
#[tokio::test(start_paused = true)]
async fn one_row_of_a_large_relation_fetches_only_its_own_leaves() -> Result<()> {
    const FACTS: usize = 20_000;
    let _alone = simulation::counting().await;
    let site = site_of(Seed::new(1_831), CLAIMS, 1, |own, _| {
        for number in 0..FACTS {
            let (the, of) = ("eg.v/a".parse()?, entity((number * 7_919) % FACTS)?);
            let is = Value::UnsignedInt(number as u128);
            own.associate_in(layer(0)?, the, of, is, Cardinality::One);
        }
        Ok(())
    })
    .await?;
    let from = FACTS / 2;
    let one = format!("(select (?p :v/a ?v) (?v >= {from}) (?v < {}))", from + 1);
    for ahead in [false, true] {
        let cost = cold(&site, ahead, &one, 1).await?;
        assert!(cost.trips <= 3 && cost.blocks <= 3, "{ahead} {cost:?}");
        let replica = Replica::of(&site, ahead).await?;
        for at in [0, FACTS - 1] {
            let ends = format!("(select ({} :v/a ?v))", entity(at)?);
            assert_eq!(replica.read(&ends).await?.0, 1);
        }
        let (rows, cost) = replica.read(&one).await?;
        assert_eq!(rows, 1);
        assert!(cost.trips <= 3 && cost.blocks <= 3, "{ahead} {cost:?}");
    }
    Ok(())
}

/// The rows of a value whose cells are at hand beside what else their
/// entities have are read by them, however many there are, and the relation is
/// not fetched for its own order.
#[tokio::test(start_paused = true)]
async fn many_rows_whose_cells_are_held_fetch_nothing() -> Result<()> {
    const FACTS: usize = 3_000;
    let _alone = simulation::counting().await;
    let site = site_of(Seed::new(1_833), CLAIMS, 1, |own, _| {
        for number in 0..FACTS {
            for (the, is) in [("eg.v/a", number), ("eg.v/b", number % 4)] {
                let is = Value::UnsignedInt(is as u128);
                let of = entity((number * 7_919) % FACTS)?;
                own.associate_in(layer(0)?, the.parse()?, of, is, Cardinality::One);
            }
        }
        Ok(())
    })
    .await?;
    let replica = Replica::of(&site, false).await?;
    // Reads more of each entity, so the cells of `b` come beside the rest.
    let (rows, _) = replica.read("(select (?p :v/b 3) (?p :v/a ?v))").await?;
    assert_eq!(rows, FACTS / 4);
    let (rows, cost) = replica.read("(select (?p :v/b 3))").await?;
    assert_eq!(rows, FACTS / 4);
    assert_eq!((cost.trips, cost.blocks), (0, 0));
    Ok(())
}

/// A relation read by a value that each row before it bound asks for the
/// values of many rows at once, and for their cells: it waits a few round
/// trips and not one for each row.
#[tokio::test(start_paused = true)]
async fn a_value_bound_by_each_row_is_asked_for_ahead() -> Result<()> {
    let _alone = simulation::counting().await;
    let site = site(1).await?;
    for ahead in [false, true] {
        for (from, other) in [(":v/near", ":v/far"), (":v/far", ":v/near")] {
            for (rows, most) in [(1, 5), (10, 5), (300, 7), (1_200, 10)] {
                let to = 100 + rows;
                let asked =
                    format!("(select (?p {from} ?v) (?v >= 100) (?v < {to}) (?q {other} ?v))");
                let cost = cold(&site, ahead, &asked, rows).await?;
                assert!(cost.trips <= most, "{ahead} {asked} {cost:?}");
            }
        }
    }
    Ok(())
}

/// What `asked` costs a replica of `site` that holds nothing, which answers
/// `rows` rows. Asked again it costs nothing.
async fn cold(site: &Site, ahead: bool, asked: &str, rows: usize) -> Result<Cost> {
    let replica = Replica::of(site, ahead).await?;
    let (found, cost) = replica.read(asked).await?;
    assert_eq!(found, rows, "{asked}");
    assert_eq!(replica.read(asked).await?, (rows, NOTHING), "{asked}");
    Ok(cost)
}

/// However much of a relation a range holds, wherever the entities of its
/// rows lie, in one layer and in three, with reads made ahead and without:
/// one that holds much of the relation waits for no more round trips than
/// reading the relation whole, and asks for no more blocks. One that holds
/// little of it waits for the index, its rows, and their cells: three round
/// trips for one row, and at most two more for a few. The cells of the first
/// rows are asked for before those of the rest, once the reader has gone on,
/// and where reads are guessed at, one layer after another.
#[tokio::test(start_paused = true)]
async fn a_range_waits_for_no_more_than_the_relation() -> Result<()> {
    let _alone = simulation::counting().await;
    for layers in [1, 3] {
        let site = site(layers).await?;
        for ahead in [false, true] {
            for the in [":v/near", ":v/far"] {
                let whole = format!("(select (?p {the} ?v :in _))");
                let whole = cold(&site, ahead, &whole, SIZE).await?;
                for (from, rows) in [
                    (0, SIZE - 50),
                    (100, SIZE / 2),
                    (SIZE / 2, 50),
                    (SIZE / 2, 10),
                    (SIZE / 2, 1),
                ] {
                    let asked = format!(
                        "(select (?p {the} ?v :in _) (?v >= {from}) (?v < {}))",
                        from + rows
                    );
                    let cost = cold(&site, ahead, &asked, rows).await?;
                    let said = format!("{layers} {ahead} {asked} {cost:?} {whole:?}");
                    if rows > 50 {
                        assert!(cost.trips <= whole.trips, "{said}");
                        assert!(cost.blocks <= whole.blocks, "{said}");
                    } else {
                        let most = if rows > 1 { 5 } else { 3 };
                        assert!(cost.trips <= most, "{said}");
                        // The range's own leaves, at most two to a layer.
                        assert!(cost.blocks <= whole.blocks + 2 * layers as u64, "{said}");
                    }
                    // Its three blocks, and the one that says whether a rule
                    // derives the relation too.
                    if rows == 1 {
                        assert!(cost.blocks <= 4 * layers as u64, "{said}");
                    }
                }
            }
        }
    }
    Ok(())
}

/// So it is for one value that many entities have, but that the first of them
/// are asked for before the rest: a round trip more, and at most a block of
/// the value's own.
#[tokio::test(start_paused = true)]
async fn a_value_of_many_waits_for_no_more_than_the_relation() -> Result<()> {
    let _alone = simulation::counting().await;
    let site = site(1).await?;
    for ahead in [false, true] {
        let whole = cold(&site, ahead, "(select (?p :v/state ?s))", SIZE).await?;
        let open = "(select (?p :v/state \"open\"))";
        let open = cold(&site, ahead, open, SIZE / 2).await?;
        assert!(
            open.trips <= whole.trips + 1 && open.blocks <= whole.blocks + 1,
            "{open:?} {whole:?}"
        );
    }
    Ok(())
}

/// Where a later step reads more of each entity a range finds, the cells are
/// looked up by entity, since that step reads the same blocks. A few rows wait
/// for no more than they do alone, and many for a few round trips and not for
/// one for each block: the lookups of the rows first in line are never lost
/// to those of the steps after them, however many ask at once.
#[tokio::test(start_paused = true)]
async fn a_range_read_with_other_fields_asks_for_them_together() -> Result<()> {
    let _alone = simulation::counting().await;
    let site = site(1).await?;
    for ahead in [false, true] {
        for the in [":v/near", ":v/far"] {
            for fields in [
                "(?p :v/state ?s)",
                "(?p :v/state ?s) (?p :v/near ?n) (?p :v/far ?f)",
            ] {
                for (from, rows, most) in [
                    (0, SIZE - 50, 12),
                    (100, SIZE / 2, 11),
                    (SIZE / 2, 50, 5),
                    (SIZE / 2, 10, 3),
                    (SIZE / 2, 1, 3),
                ] {
                    let asked = format!(
                        "(select (?p {the} ?v) (?v >= {from}) (?v < {}) {fields})",
                        from + rows
                    );
                    let cost = cold(&site, ahead, &asked, rows).await?;
                    assert!(cost.trips <= most, "{ahead} {asked} {cost:?}");
                }
            }
        }
        let open = "(select (?p :v/state \"open\") (?p :v/far ?f))";
        let open = cold(&site, ahead, open, SIZE / 2).await?;
        assert!(open.trips <= 8, "{ahead} {open:?}");
    }
    Ok(())
}

/// A step under an `unless` reads the entities of a range as one outside it
/// does: the read waits for no more round trips.
#[tokio::test(start_paused = true)]
async fn a_range_read_with_an_absence_costs_what_the_presence_does() -> Result<()> {
    let _alone = simulation::counting().await;
    for layers in [1, 3] {
        let site = site(layers).await?;
        for ahead in [false, true] {
            for the in [":v/near", ":v/far"] {
                for rows in [2, 10, 300] {
                    let from = SIZE / 2;
                    let to = from + rows;
                    let range = format!("(?p {the} ?v :in _) (?v >= {from}) (?v < {to})");
                    let state = "(?p :v/state \"open\" :in _)";
                    let open = Replica::of(&site, ahead).await?;
                    let (open, held) = open.read(&format!("(select {range} {state})")).await?;
                    let done = Replica::of(&site, ahead).await?;
                    let asked = format!("(select {range} (unless {state}))");
                    let (done, cost) = done.read(&asked).await?;
                    assert_eq!(open + done, rows, "{asked}");
                    assert!(
                        cost.trips <= held.trips,
                        "{layers} {ahead} {asked} {cost:?} {held:?}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// `:m/size` numbers three hundred entities, and a rule derives `:m/made*` of
/// what is written as `:m/told*`.
const DERIVED: &str = "
(concept :m/size :the eg.m/size :as natural)
(concept :m/told :the eg.m/told :as natural)
(concept :m/made :the eg.m/made :as natural)
(rule (deduce (?x :m/made* ?a)) (?x :m/told* ?a))
";

/// Which leaves of an index a new replica holds, and where a range is cut into
/// leaves, differs from one database to the next. So a few rows are read of
/// eight, whose keys and names are others, each with the round trips it takes.
/// Where the first leaf of the range is held already, its rows are not kept
/// waiting for the leaves after it, and a relation a rule derives is read of
/// each row, or found absent, as soon as the row is there.
#[tokio::test(start_paused = true)]
async fn a_range_read_with_a_derived_relation_waits_for_no_leaf_it_can_do_without() -> Result<()> {
    let _alone = simulation::counting().await;
    let present = "(select (?x :m/size ?k) (?k < 30) (?x :m/made* ?a))";
    let absent = "(select (?x :m/size ?k) (?k < 30) (unless (?x :m/made* 3)))";
    for (layers, asked, most) in [
        (1, present, [1, 2, 2, 1, 2, 2, 2, 2]),
        (1, absent, [1, 3, 3, 1, 2, 2, 3, 3]),
        (3, present, [1, 2, 1, 1, 1, 1, 2, 2]),
        (3, absent, [1, 2, 1, 1, 1, 1, 2, 2]),
    ] {
        let mut trips = Vec::new();
        for database in 0..8 {
            let seed = Seed::new(1_744 + 10 * database as u64 + layers as u64);
            let site = site_of(seed, DERIVED, layers, |own, at| {
                for number in (at..300).step_by(layers) {
                    let of = entity(database * 10_007 + number)?;
                    for (the, is) in [("eg.m/size", number), ("eg.m/told", number % 7)] {
                        let is = Value::UnsignedInt(is as u128);
                        let (layer, the) = (layer(at)?, the.parse()?);
                        own.associate_in(layer, the, of.clone(), is, Cardinality::Many);
                    }
                }
                Ok(())
            })
            .await?;
            let replica = Replica::of(&site, false).await?;
            trips.push(replica.read(asked).await?.1.trips);
        }
        assert_eq!(trips, most, "{layers} {asked}");
    }
    Ok(())
}

/// `:m/size` numbers two thousand entities, and a rule derives `:m/kind` of
/// what is written as `:m/sort`, one of seven.
const KINDS: &str = "
(concept :m/size :the eg.m/size :as natural)
(concept :m/sort :the eg.m/sort :as natural)
(concept :m/kind :the eg.m/kind :as natural)
(rule (deduce (?x :m/kind ?a)) (?x :m/sort ?a))
";

/// A read of the main layer of three looks its rows up there. The other
/// layers are not asked for each of them at the same time, which would fetch
/// what all three hold of the entities, thrice the blocks, and wait for it.
#[tokio::test(start_paused = true)]
async fn a_read_of_one_layer_asks_little_of_the_others() -> Result<()> {
    const FACTS: usize = 2_000;
    let _alone = simulation::counting().await;
    let site = site_of(Seed::new(1_697), KINDS, 3, |own, at| {
        for number in (at..FACTS).step_by(3) {
            for (the, is) in [("eg.m/size", number), ("eg.m/sort", number % 7)] {
                let is = Value::UnsignedInt(is as u128);
                let (layer, the) = (layer(at)?, the.parse()?);
                own.associate_in(layer, the, entity(number)?, is, Cardinality::Many);
            }
            // Other facts of the entity, so that few entities share a leaf.
            for text in 0..8 {
                let (layer, the) = (layer(at)?, format!("eg.m/text{text}").parse()?);
                let is = Value::String(format!("{number} {}", "x".repeat(200)));
                own.associate_in(layer, the, entity(number)?, is, Cardinality::Many);
            }
        }
        Ok(())
    })
    .await?;
    let asked = "(select (?x :m/size ?k) (?k < 200) (?x :m/kind 3))";
    let rows = (0..200).step_by(3).filter(|number| number % 7 == 3).count();
    let cost = cold(&site, false, asked, rows).await?;
    assert!(cost.trips <= 5 && cost.blocks <= 45, "{cost:?}");
    Ok(())
}

/// A wide comparison beside a second value of the same card waits as often as
/// the two values alone and asks for no more blocks, whatever the order of the
/// values. One that few cards pass is read by its own leaves (#2265).
#[tokio::test(start_paused = true)]
async fn a_comparison_beside_a_second_value_waits_for_no_more_than_the_values() -> Result<()> {
    const CARDS: usize = 6_000;
    let _alone = simulation::counting().await;
    for (layers, step) in [(1, 1), (1, 1_009), (3, 1)] {
        let site = site_of(Seed::new(1_698), CLAIMS, layers, |own, at| {
            for number in (at..CARDS).step_by(layers) {
                for (the, is) in [("eg.v/a", number * step % CARDS), ("eg.v/b", number % 977)] {
                    let is = Value::UnsignedInt(is as u128);
                    let (layer, the) = (layer(at)?, the.parse()?);
                    own.associate_in(layer, the, entity(number)?, is, Cardinality::One);
                }
            }
            Ok(())
        })
        .await?;
        let both = "(?p :v/a ?a :in _) (?p :v/b ?b :in _)";
        // The main layer alone is read another way than every layer is.
        let both = [both.to_string(), both.replace(" :in _", "")];
        for (both, every) in both.iter().zip([CARDS, CARDS / layers]) {
            for ahead in [false, true] {
                let whole = cold(&site, ahead, &format!("(select {both})"), every).await?;
                let below = |most: usize| format!("(select {both} (?a < {most}))");
                let rows = |most: usize| {
                    (0..CARDS)
                        .step_by(CARDS / every)
                        .filter(|number| number * step % CARDS < most)
                        .count()
                };
                let wide = cold(&site, ahead, &below(5_000), rows(5_000)).await?;
                assert!(
                    wide.trips <= whole.trips && wide.blocks <= whole.blocks,
                    "{layers} {step} {ahead} {both}: {wide:?} for {whole:?}"
                );
                let few = cold(&site, ahead, &below(6), rows(6)).await?;
                assert!(
                    few.trips <= whole.trips && few.blocks < whole.blocks,
                    "{layers} {step} {ahead} {both}: {few:?} for {whole:?}"
                );
            }
        }
    }
    Ok(())
}

/// A comparison that few things pass is read by the values whatever else the
/// database holds. Other relations move where the nodes of the index begin and
/// end, and nothing more is read for it.
#[tokio::test(start_paused = true)]
async fn a_comparison_few_pass_reads_little_whatever_else_is_held() -> Result<()> {
    const CARDS: usize = 6_000;
    let _alone = simulation::counting().await;
    let both = "(?p :v/a ?a) (?p :v/b ?b)";
    for others in [&[][..], &["eg.v/c"], &["eg.v/c", "eg.v/d"]] {
        let site = site_of(Seed::new(1_698), CLAIMS, 1, |own, _| {
            for number in 0..CARDS {
                for the in ["eg.v/a", "eg.v/b"].iter().chain(others) {
                    let is = Value::UnsignedInt(number as u128);
                    let (layer, the) = (layer(0)?, the.parse()?);
                    own.associate_in(layer, the, entity(number)?, is, Cardinality::One);
                }
            }
            Ok(())
        })
        .await?;
        let whole = cold(&site, false, &format!("(select {both})"), CARDS).await?;
        for passing in [30, 60, 200] {
            let asked = format!("(select {both} (?a < {passing}))");
            let few = cold(&site, false, &asked, passing).await?;
            assert!(
                few.trips <= whole.trips && 2 * few.blocks < whole.blocks,
                "{passing} beside {others:?}: {few:?} for {whole:?}"
            );
        }
    }
    Ok(())
}

/// `:m/card` is what a rule gathers of two values of a thing.
const GATHERED: &str = "
(concept :m/size :the eg.m/size :as natural)
(concept :m/sort :the eg.m/sort :as natural)
(concept :m/card :the eg.m/card :as {:size natural :sort natural})
(rule (deduce (?p :m/card {:size ?a :sort ?b})) (?p :m/size ?a) (?p :m/sort ?b))
";

/// Where the values lie on a few leaves, all of them are asked for once the
/// index is read, however it is cut: the leaves at the edges first and then
/// those between would be a round trip more.
#[tokio::test(start_paused = true)]
async fn values_of_a_few_leaves_are_asked_for_together() -> Result<()> {
    let _alone = simulation::counting().await;
    for things in (1_000..1_500).step_by(100) {
        let size = |number: usize| number * 7_919 % 5_000;
        let site = site_of(Seed::new(1_699), GATHERED, 1, |own, _| {
            for number in 0..things {
                for (the, is) in [("eg.m/size", size(number)), ("eg.m/sort", number % 977)] {
                    let is = Value::UnsignedInt(is as u128);
                    let (layer, the) = (layer(0)?, the.parse()?);
                    own.associate_in(layer, the, entity(number)?, is, Cardinality::One);
                }
            }
            Ok(())
        })
        .await?;
        let few = (0..things).filter(|number| size(*number) < 1_000).count();
        for (asked, rows) in [
            ("(select (?p :m/card {:size ?a :sort ?b}))", things),
            ("(select (?p :m/card {:size ?a :sort ?b}) (?a < 1000))", few),
            ("(select (?p :m/size ?a) (?p :m/sort ?b) (?a < 1000))", few),
        ] {
            for ahead in [false, true] {
                let cost = cold(&site, ahead, asked, rows).await?;
                assert!(cost.trips <= 2, "{things} {ahead} {asked}: {cost:?}");
            }
        }
    }
    Ok(())
}

/// A value that nothing holds is known to be missing once the leaf it would
/// be in is read, however the relation would be read for one that is there.
#[tokio::test(start_paused = true)]
async fn a_value_nothing_holds_waits_for_its_leaf_alone() -> Result<()> {
    let _alone = simulation::counting().await;
    for layers in [1, 3] {
        let site = site(layers).await?;
        for ahead in [false, true] {
            let asked = format!("(select (?p :v/far {} :in _))", SIZE * 2);
            let cost = cold(&site, ahead, &asked, 0).await?;
            assert!(cost.trips <= 1, "{layers} {ahead} {cost:?}");
        }
    }
    Ok(())
}

/// A page that has opened the first few entities, and read their cells, asks
/// for every entity of their value after it. What it holds says nothing of the
/// rows after them: they are found the way a page that holds nothing finds
/// them, in no more round trips and blocks, alone and with another field.
#[tokio::test(start_paused = true)]
async fn what_is_held_of_the_first_rows_misleads_no_read_of_the_rest() -> Result<()> {
    let _alone = simulation::counting().await;
    let site = site(1).await?;
    for ahead in [false, true] {
        for fields in ["", "(?p :v/far ?f)"] {
            let open = format!("(select (?p :v/state \"open\") {fields})");
            let anew = cold(&site, ahead, &open, SIZE / 2).await?;
            let replica = Replica::of(&site, ahead).await?;
            for at in 0..20 {
                let one = format!("(select ({} :v/state ?s))", entity(at)?);
                assert_eq!(replica.read(&one).await?.0, 1);
            }
            // The index of the values is held too, and the rows of the first.
            let done = "(select (?p :v/state \"done\") (?p :v/near 1))";
            assert_eq!(replica.read(done).await?.0, 1);
            let (rows, cost) = replica.read(&open).await?;
            assert_eq!(rows, SIZE / 2);
            assert!(
                cost.trips <= anew.trips && cost.blocks <= anew.blocks,
                "{ahead} {open} {cost:?} {anew:?}"
            );
        }
    }
    Ok(())
}

/// The more fields a wide range is read with, the more lookups wait at once,
/// here some seven thousand. None that its next rows need is dropped for the
/// others, so seven fields wait for about as many round trips as two do, and
/// not for one for each block of the range.
#[tokio::test(start_paused = true)]
async fn a_wide_range_loses_no_lookup_to_the_fields_beside_it() -> Result<()> {
    let _alone = simulation::counting().await;
    let site = site_with(1, &MORE).await?;
    let all = MORE.map(|name| format!("(?p :v/{name} ?{name})"));
    for ahead in [false, true] {
        for the in [":v/near", ":v/far"] {
            for (rows, most) in [(SIZE - 50, 20), (SIZE / 2, 16)] {
                let mut costs = Vec::new();
                for more in [1, MORE.len()] {
                    let fields = all[..more].join(" ");
                    let asked = format!("(select (?p {the} ?v) (?v < {rows}) {fields})");
                    let cost = cold(&site, ahead, &asked, rows).await?;
                    assert!(cost.trips <= most, "{ahead} {asked} {cost:?}");
                    costs.push(cost.trips);
                }
                assert!(costs[1] <= costs[0] + 5, "{ahead} {the} {rows} {costs:?}");
            }
        }
    }
    Ok(())
}

/// A range joined with another read, on the entity, answers what the two
/// hold together, whichever way its rows were found.
#[tokio::test(start_paused = true)]
async fn a_range_joins_whichever_way_it_is_read() -> Result<()> {
    let _alone = simulation::counting().await;
    let site = site(1).await?;
    for to in [30, SIZE / 2, SIZE - 1] {
        let expected = (0..to)
            .filter(|number| far(*number).is_multiple_of(2))
            .count();
        let replica = Replica::of(&site, false).await?;
        for asked in [
            format!("(select (?p :v/far ?v) (?v < {to}) (?p :v/state \"open\"))"),
            format!("(select (?p :v/state \"open\") (?v < {to}) (?p :v/far ?v))"),
        ] {
            assert_eq!(replica.read(&asked).await?.0, expected, "{asked}");
        }
    }
    Ok(())
}

/// A page asks a range again after each write of a peer into the relation,
/// in the range and beside it. It then waits for what the write changed, and
/// never reads anew what it holds: what was read for the first way of
/// finding the rows serves the other, so it costs nothing when the relation
/// grows past where the choice between them turns.
#[tokio::test(start_paused = true)]
async fn a_range_asked_again_fetches_what_was_written() -> Result<()> {
    let _alone = simulation::counting().await;
    let site = site(1).await?;
    let upstream = site
        .repository
        .branch("main")
        .open()
        .perform(&site.operator)
        .await?;
    // The range holds about as many rows as the relation has leaves, and
    // more with every fourth write.
    for span in [10, 20] {
        let mut replica = Replica::of(&site, false).await?;
        let from = SIZE / 2;
        let asked = format!(
            "(select (?p :v/far ?v) (?v >= {from}) (?v < {}))",
            from + span
        );
        let (mut rows, _) = replica.read(&asked).await?;
        for write in 0..16 {
            // New entities, each write another part of the relation.
            let of = format!("p:{}{span}{write}", 1_000_000 + write * 353);
            let within = write % 4 == 0;
            let number = if within {
                from + write % span
            } else {
                SIZE + write
            };
            rows += usize::from(within);
            let mut changes = Changes::new();
            changes.associate_in(
                layer(0)?,
                "eg.v/far".parse()?,
                of.parse()?,
                Value::UnsignedInt(number as u128),
                Cardinality::One,
            );
            upstream
                .transact(async |transaction| {
                    Ok::<_, dialog_repository::CommitError>(transaction.integrate(changes.clone()))
                })
                .perform(&site.operator)
                .await?;
            upstream.push().perform(&site.operator).await?;
            replica
                .branch
                .pull(Download::MinimalRanges)
                .perform(&replica.session)
                .await?;
            replica.stack = replica.branch.stack().perform(&replica.session).await?;
            let (found, cost) = replica.read(&asked).await?;
            assert_eq!(found, rows, "write {write} of {span}");
            assert!(
                cost.trips <= 3 && cost.blocks <= 6,
                "write {write} of {span}: {cost:?}"
            );
        }
    }
    Ok(())
}
