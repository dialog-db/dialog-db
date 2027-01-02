//! What a read of one entry of a collection costs a replica that holds none
//! of the database (#1949): what the read of the relation of that entry's
//! name costs, however many entries the entity has. And what the entry of a
//! name costs of every entity: no more than the whole collection.
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of. What the reads answer is held on
//! both by the tests of `keyed_entries`.
#![cfg(not(target_arch = "wasm32"))]

use anyhow::{Context as _, Result, ensure};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Cardinality, Changes, Entity, FetchBudget, Speculation, Statement as _, Update as _, Value,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::syntax_rules::StoredRules;
use dialog_notation::{Analyzer, Step, answer, apply, check};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_peer::{Peer, Session};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{
    Download, LayerDeclaration, LayerType, Repository, RepositoryExt as _, SiteAddress, Stack,
    contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};
use futures_util::{StreamExt as _, TryStreamExt as _};

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

/// The entries of `big:0`. Its other relations, and `few:0`, hold few.
const ENTRIES: usize = 20_000;

const CLAIMS: &str = "
(concept :m/e :the xyz.m.e :as {keyword natural})
(concept :m/k7 :the xyz.m.e/k7 :as natural)
(concept :m/k8 :the xyz.m.e/k8 :as natural)
(concept :m/none :the xyz.m.e/none :as natural)
(concept :m/p :the xyz.m.p :as {keyword natural})
(concept :m/pa :the xyz.m.p/a :as natural)
(concept :m/b :the xyz.m/b :as natural)
(concept :c/by-key :the xyz.c/by-key :as {:b natural :v natural})
(rule (deduce (?x :c/by-key* {:b ?b :v ?v})) (?x :m/b* ?b) (?x :m/e* {:k7 ?v}))
(concept :c/by-name :the xyz.c/by-name :as {:b natural :v natural})
(rule (deduce (?x :c/by-name* {:b ?b :v ?v})) (?x :m/b* ?b) (?x :m/k7* ?v))
(concept :c/both :the xyz.c/both :as {:v natural :w natural})
(rule (deduce (?x :c/both* {:v ?v :w ?w})) (?x :m/k7* ?v) (?x :m/k8* ?w))
(concept :c/many :the xyz.c/many :as natural)
(rule (deduce (big:0 :c/many* (count ?v))) (?x :m/k7* ?v) (?x :m/k8* ?w))
";

/// The same read by the entry's key and by the relation of its name, of the
/// entity `X` and of every layer, with how many rows it answers.
const READS: [(&str, &str, usize); 9] = [
    ("(X :m/e* {:k7 ?v} IN)", "(X :m/k7* ?v IN)", 1),
    ("(X :m/e* {:k7 7} IN)", "(X :m/k7* 7 IN)", 1),
    ("(X :m/e* {:none ?v} IN)", "(X :m/none* ?v IN)", 0),
    (
        "(X :m/b* ?b IN) (X :m/e* {:k7 ?v} IN)",
        "(X :m/b* ?b IN) (X :m/k7* ?v IN)",
        1,
    ),
    (
        "(X :m/b* ?b IN) (unless (X :m/e* {:k7 7} IN))",
        "(X :m/b* ?b IN) (unless (X :m/k7* 7 IN))",
        0,
    ),
    (
        "(X :m/b* ?b IN) (unless (X :m/e* {:none 7} IN))",
        "(X :m/b* ?b IN) (unless (X :m/none* 7 IN))",
        1,
    ),
    ("(X :c/by-key* {:v ?v} IN)", "(X :c/by-name* {:v ?v} IN)", 1),
    (
        "(?x :m/b* 1 IN) (?x :m/e* {:k7 ?v} IN)",
        "(?x :m/b* 1 IN) (?x :m/k7* ?v IN)",
        2,
    ),
    (
        "(?x :m/e* {:k7 ?v} IN) (?x :m/e* {:k8 ?w} IN)",
        "(?x :m/k7* ?v IN) (?x :m/k8* ?w IN)",
        2,
    ),
];

type Operator = Peer<VolatileSpace, Session>;

struct Site {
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

/// What a site holds: `entries` entries of `big:0`, and as many between
/// entities that `database` names, so that each has blocks of its own.
#[derive(Clone, Copy)]
struct Held {
    entries: usize,
    database: usize,
}

/// The facts that the layer `at` of `layers` holds.
fn facts(changes: &mut Changes, at: usize, layers: usize, site: Held) -> Result<()> {
    let Held { entries, database } = site;
    let mut held = Vec::new();
    for (of, many) in [("big:0", entries), ("few:0", 20)] {
        held.push(("xyz.m/b".to_string(), of.to_string(), 1));
        held.extend((0..many).map(|key| (format!("xyz.m.e/k{key}"), of.to_string(), key)));
    }
    held.extend((0..entries).map(|of| {
        (
            format!("xyz.m.e/k{}", of % 20),
            format!("other{database}:{of}"),
            of,
        )
    }));
    // Two entries that every one of these entities holds.
    held.extend((0..2 * entries).map(|at| {
        let (key, of) = (["a", "z"][at / entries], at % entries);
        (
            format!("xyz.m.p/{key}"),
            format!("other{database}:{of}"),
            of,
        )
    }));
    // What a rule of two premises joins lies in one layer.
    let joined = |the: &str| ["xyz.m/b", "xyz.m.e/k7", "xyz.m.e/k8"].contains(&the);
    for (place, (the, of, is)) in held.into_iter().enumerate() {
        let holds = if joined(&the) { 0 } else { place % layers };
        if holds != at {
            continue;
        }
        changes.associate_in(
            layer(at)?,
            the.parse()?,
            of.parse()?,
            Value::from(is as u32),
            Cardinality::Many,
        );
    }
    Ok(())
}

/// A served repository of `layers` layers, which hold the facts between them.
async fn site(layers: usize, held: Held) -> Result<Site> {
    let seed = Seed::new((1_949 + layers + 10 * held.database) as u64);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("entry-trips"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("entry-trips"));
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
    let checked = check(&author, &upstream, CLAIMS, &operator).await?;
    assert_eq!(checked.refusals().next(), None);
    apply(&mut author, &upstream, &checked, &operator).await?;
    let mut own = Changes::new();
    for at in 1..layers {
        LayerDeclaration::new(layer(at)?, LayerType::Branch).assert(&mut own);
    }
    facts(&mut own, 0, layers, held)?;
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
            facts(&mut changes, at, layers, held)?;
        }
        stack.assert(changes).perform(&operator).await?;
    }
    stack
        .sync(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    Ok(Site {
        address,
        vault,
        repository,
        operator,
    })
}

/// What a read costs: the round trips it waits for one after another, the
/// requests and the blocks they are for.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Cost {
    trips: u64,
    requests: u64,
    blocks: u64,
}

/// A replica that pulled the head of `site`, with its stack open and nothing
/// else of the site held, and what it reads the site's claims by.
async fn joined(site: &Site, layers: usize, ahead: bool) -> Result<(Operator, Stack, Analyzer)> {
    let joiner = Seed::new(9_949);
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
    ensure!(stack.layers().len() >= layers, "{:?}", stack.layers());

    let mut analyzer = Analyzer::new()?;
    // The document writes no rule about syntax, and a look for one would read
    // blocks the select is to be counted for.
    let told = check(&analyzer, StoredRules::None, CLAIMS, &session).await?;
    analyzer.applied(&told);
    Ok((session, stack, analyzer))
}

/// What `read` costs a replica that pulled the head of `site` and opened its
/// stack, and what the same read then costs. It answers `rows` rows.
async fn cost(
    site: &Site,
    layers: usize,
    read: &str,
    rows: usize,
    ahead: bool,
) -> Result<[Cost; 2]> {
    cost_of(site, layers, &asking(read), rows, ahead).await
}

/// [`cost`] of a select as written.
async fn cost_of(
    site: &Site,
    layers: usize,
    select: &str,
    rows: usize,
    ahead: bool,
) -> Result<[Cost; 2]> {
    let (session, stack, analyzer) = joined(site, layers, ahead).await?;
    let checked = check(&analyzer, StoredRules::None, select, &session).await?;
    assert_eq!(checked.refusals().next(), None);
    let mut costs = Vec::new();
    for _ in 0..2 {
        simulation::lockstep(true);
        simulation::reset_tally();
        let (chain, tally, gets) = (
            simulation::longest_chain(),
            simulation::tally(),
            simulation::get_ledger(),
        );
        let answers = answer(&stack, &checked, &session).await;
        costs.push(Cost {
            trips: simulation::longest_chain() - chain,
            requests: simulation::tally().since(&tally).total().0,
            blocks: simulation::get_ledger().since(&gets).unique_blocks(),
        });
        simulation::lockstep(false);
        let answered = answers.forms.into_iter().next().context("one form")?;
        let answered = answered
            .answered
            .map_err(|error| anyhow::anyhow!("{error:?}"))?;
        ensure!(answered.len() == rows, "{select}: {answered:?}");
    }
    Ok([costs[0], costs[1]])
}

/// Two conditions of one entity, each met by some thousand entities and both
/// by two, are read side by side where a row puts a record or a list together
/// of them, and where it gathers what they find: in a select as in a stored
/// rule, and however the row is made. They take the waves of the one that
/// takes more alone, and one more where the row is gathered or a stored rule is
/// looked up first, and the blocks that hold both.
#[tokio::test(start_paused = true)]
async fn it_reads_the_conditions_of_a_record_side_by_side() -> Result<()> {
    let _counted = simulation::counting().await;
    let held = Held {
        entries: ENTRIES,
        database: 0,
    };
    let site = site(1, held).await?;
    let each = 2 + ENTRIES / 20;
    for ahead in [false, true] {
        let [alone, _] = cost(&site, 1, "(?x :m/k7* ?v)", each, ahead).await?;
        let [other, _] = cost(&site, 1, "(?x :m/k8* ?w)", each, ahead).await?;
        for (select, rows, more) in [
            (
                "(query (deduce (my:row :my/row* [?x ?v])) (?x :m/e* {:k7 ?v}) (?x :m/e* {:k8 ?w}))",
                2,
                0,
            ),
            (
                "(query (deduce (my:row :my/row* [?x ?v ?w])) (?x :m/k7* ?v) (?x :m/k8* ?w))",
                2,
                0,
            ),
            (
                "(query (deduce (my:row :my/row* {:v ?v})) (?x :m/k7* ?v) (?x :m/k8* ?w))",
                1,
                0,
            ),
            (
                "(query (deduce (my:row :my/row* {:n (count ?v)})) (?x :m/k7* ?v) (?x :m/k8* ?w))",
                1,
                1,
            ),
            ("(?x :c/both* {:v ?v :w ?w})", 2, 1),
            ("(big:0 :c/many* ?n)", 1, 2),
        ] {
            let [both, again] = cost_of(&site, 1, select, rows, ahead).await?;
            assert!(
                both.trips <= alone.trips.max(other.trips) + more,
                "{select}: {both:?}, alone {alone:?} and {other:?}"
            );
            assert!(
                both.blocks <= alone.blocks + other.blocks,
                "{select}: {both:?}, alone {alone:?} and {other:?}"
            );
            assert_eq!(again.requests, 0, "{select}");
        }
        // Of another entity the rule says nothing, which is known before its
        // conditions are read.
        let [none, _] = cost(&site, 1, "(few:0 :c/many* ?n)", 0, ahead).await?;
        // The five are those of the rule.
        assert!(none.blocks <= 5, "{none:?}");
    }
    Ok(())
}

/// A read that names the entry by its key waits and asks for no more than the
/// one that names its relation, of an entity with 20,000 entries as of one
/// with 20, over one layer and over three.
#[tokio::test(start_paused = true)]
async fn it_reads_the_one_entry_a_key_names() -> Result<()> {
    let _counted = simulation::counting().await;
    let mut over = Vec::new();
    for layers in [1, 3] {
        let held = Held {
            entries: ENTRIES,
            database: 0,
        };
        let site = site(layers, held).await?;
        for of in ["few:0", "big:0"] {
            for (keyed, named, rows) in READS {
                for ahead in [false, true] {
                    let within = if layers > 1 { " :in _" } else { "" };
                    let [keyed, named] =
                        [keyed, named].map(|read| read.replace('X', of).replace(" IN", within));
                    let [cold, warm] = cost(&site, layers, &keyed, rows, ahead).await?;
                    let [as_relation, _] = cost(&site, layers, &named, rows, ahead).await?;
                    if cold.trips > as_relation.trips
                        || cold.requests > as_relation.requests
                        || warm.trips > 0
                    {
                        over.push(format!(
                            "{layers} layers, {keyed}, ahead {ahead}: {cold:?}, then {warm:?}, \
                             and {as_relation:?} by its relation"
                        ));
                    }
                }
            }
        }
    }
    assert!(over.is_empty(), "{over:#?}");
    Ok(())
}

/// How many entries each of the databases of the test below holds.
const EACH: usize = 5_000;

/// A read of one entry of every entity waits no longer and asks for no more
/// than a read of the whole collection, in each of a few databases: where the
/// blocks begin differs, and the entry's range begins at a block that is held
/// in one and has yet to be fetched in another (#1996).
#[tokio::test(start_paused = true)]
async fn it_reads_the_entry_a_key_names_of_every_entity() -> Result<()> {
    let _counted = simulation::counting().await;
    let mut over = Vec::new();
    for database in 0..4 {
        for layers in [1, 3] {
            let held = Held {
                entries: EACH,
                database,
            };
            let site = site(layers, held).await?;
            let within = if layers > 1 { " :in _" } else { "" };
            for ahead in [false, true] {
                let whole = format!("(?x :m/e* {{?k ?v}}{within})");
                let [whole, _] = cost(&site, layers, &whole, 2 * EACH + 20, ahead).await?;
                for (key, rows) in [("k7", 2 + EACH / 20), ("k19", 2 + EACH / 20), ("none", 0)] {
                    let read = format!("(?x :m/e* {{:{key} ?v}}{within})");
                    let [cold, warm] = cost(&site, layers, &read, rows, ahead).await?;
                    if cold.trips > whole.trips || cold.requests >= whole.requests || warm.trips > 0
                    {
                        over.push(format!(
                            "database {database}, {layers} layers, {read}, ahead {ahead}: \
                             {cold:?}, then {warm:?}, and {whole:?} for the whole collection"
                        ));
                    }
                }
            }
        }
    }
    assert!(over.is_empty(), "{over:#?}");
    Ok(())
}

/// A join with one entry of every entity waits no longer than the join with
/// the relation of its name, and asks for at most the last block of the
/// entry's range beside it, one of each layer: it may end after a few rows,
/// and what it fetches doesn't grow with how many entities hold the entry.
#[tokio::test(start_paused = true)]
async fn it_joins_the_entry_a_key_names_as_its_relation() -> Result<()> {
    const JOINS: [(&str, &str, usize); 3] = [
        (
            "(?x :m/b* ?b IN) (?x :m/e* {:k7 ?v} IN)",
            "(?x :m/b* ?b IN) (?x :m/k7* ?v IN)",
            2,
        ),
        (
            "(?x :m/e* {:k7 ?v} IN) (?x :m/e* {:k8 ?w} IN)",
            "(?x :m/k7* ?v IN) (?x :m/k8* ?w IN)",
            2,
        ),
        (
            "(?x :m/e* {:none ?v} IN) (?x :m/e* {:k7 ?w} IN)",
            "(?x :m/none* ?v IN) (?x :m/k7* ?w IN)",
            0,
        ),
    ];
    let _counted = simulation::counting().await;
    let mut over = Vec::new();
    for (database, entries) in [2_000, EACH, ENTRIES].into_iter().enumerate() {
        for layers in [1, 3] {
            let site = site(layers, Held { entries, database }).await?;
            let within: &[&str] = if layers > 1 { &["", " :in _"] } else { &[""] };
            for within in within {
                for (keyed, named, rows) in JOINS {
                    let [keyed, named] = [keyed, named].map(|read| read.replace(" IN", within));
                    for ahead in [false, true] {
                        let [cold, warm] = cost(&site, layers, &keyed, rows, ahead).await?;
                        let [as_relation, _] = cost(&site, layers, &named, rows, ahead).await?;
                        let most = as_relation.blocks + layers as u64 + 1;
                        if cold.trips > as_relation.trips || cold.blocks > most || warm.trips > 0 {
                            over.push(format!(
                                "{entries} entries, {layers} layers, {keyed}, ahead {ahead}: \
                                 {cold:?}, then {warm:?}, and {as_relation:?} by its relation"
                            ));
                        }
                    }
                }
            }
        }
    }
    assert!(over.is_empty(), "{over:#?}");
    Ok(())
}

/// What a reader pays that takes the first `rows` rows of `read` and leaves,
/// or all of them, and what the next small read then costs.
async fn left(
    site: &Site,
    layers: usize,
    read: &str,
    rows: usize,
    ahead: bool,
) -> Result<[Cost; 2]> {
    let (session, stack, analyzer) = joined(site, layers, ahead).await?;
    let select = asking(read);
    let checked = check(&analyzer, StoredRules::None, &select, &session).await?;
    let query = checked.steps().iter().find_map(|step| match step {
        Step::Query(query) => Some(query.select.clone()),
        _ => None,
    });
    let query = query.context("a select")?;
    let after = "(few:0 :m/b* ?b)";
    let after = check(&analyzer, StoredRules::None, after, &session).await?;
    let mut costs = Vec::new();
    for leaves in [true, false] {
        simulation::lockstep(true);
        simulation::reset_tally();
        let (chain, tally, gets) = (
            simulation::longest_chain(),
            simulation::tally(),
            simulation::get_ledger(),
        );
        if leaves {
            let asked = stack.query();
            let answers = asked.select(query.clone()).perform(&session);
            let taken: Vec<_> = answers.take(rows).try_collect().await?;
            ensure!(rows == usize::MAX || taken.len() == rows, "{read}: ends");
        } else {
            answer(&stack, &after, &session).await;
        }
        costs.push(Cost {
            trips: simulation::longest_chain() - chain,
            requests: simulation::tally().since(&tally).total().0,
            blocks: simulation::get_ledger().since(&gets).unique_blocks(),
        });
        simulation::lockstep(false);
    }
    Ok([costs[0], costs[1]])
}

/// A reader that takes the first rows of an entry pays what it pays for the
/// relation of its name, where the entry begins the collection, and never more
/// than for the whole collection. What it left unread is not fetched by the
/// next read.
#[tokio::test(start_paused = true)]
async fn it_fetches_no_more_for_the_first_rows_of_an_entry() -> Result<()> {
    let _counted = simulation::counting().await;
    let mut over = Vec::new();
    for layers in [1, 3] {
        let held = Held {
            entries: ENTRIES,
            database: 7,
        };
        let site = site(layers, held).await?;
        let within = if layers > 1 { " :in _" } else { "" };
        for ahead in [false, true] {
            // What that next read costs where nothing was read before it.
            let read = format!("(few:0 :m/b* ?b{within})");
            let [plain, _] = left(&site, layers, &read, 1, ahead).await?;
            for (entry, relation) in [
                ("(?x :m/p* {:a ?v} IN)", "(?x :m/pa* ?v IN)"),
                ("(?x :m/p* {:z ?v} IN)", "(?x :m/p* {?k ?v} IN)"),
            ] {
                for rows in [1, 100] {
                    let [entry_read, relation_read] =
                        [entry, relation].map(|read| read.replace(" IN", within));
                    let [first, next] = left(&site, layers, &entry_read, rows, ahead).await?;
                    // The first row of the whole collection may come sooner:
                    // it is not the first of the entry.
                    let rows = if relation.contains("?k") {
                        usize::MAX
                    } else {
                        rows
                    };
                    let [other, _] = left(&site, layers, &relation_read, rows, ahead).await?;
                    if first.trips > other.trips
                        || first.blocks > other.blocks
                        || next.blocks > plain.blocks
                    {
                        over.push(format!(
                            "{layers} layers, ahead {ahead}, {rows} rows of {entry}: {first:?}, \
                             then {next:?}; {relation}: {other:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(over.is_empty(), "{over:#?}");
    Ok(())
}
