//! What a join over a relation that a rule derives costs a replica that holds
//! none of the database: the round trips it waits for one after another and
//! the blocks it asks for, beside the same join over a stored relation.
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of. What the reads answer does not
//! depend on the platform.
#![cfg(not(target_arch = "wasm32"))]

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Cardinality, Changes, Entity, FetchBudget, Speculation, Statement as _, Update as _, Value,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, answer, apply};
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

/// How many entities hold each relation.
const SIZE: usize = 2_000;

/// How many entities the ranges here find.
const BELOW: usize = 200;

const CLAIMS: &str = "
(concept :c/k :the eg.c/k :as natural)
(concept :c/a :the eg.c/a :as natural)
(concept :c/b :the eg.c/b :as natural)
(concept :c/far :the eg.c/far :as entity)
(concept :m/a :the eg.m/a :as natural)
(concept :m/b :the eg.m/b :as natural)
(rule (deduce (?x :m/a* ?a)) (?x :c/a* ?a))
(rule (deduce (?x :m/b* ?b)) (?x :c/b* ?b))
";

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

fn entity(at: usize) -> Result<Entity> {
    Ok(format!("p:{}", 1_000_000 + at).parse()?)
}

/// The facts of layer `at`: the primary's, every entity's, or, of another
/// layer, a hundred more facts of each fortieth entity, which no read here
/// asks for.
fn entries(changes: &mut Changes, at: usize) -> Result<()> {
    let number = |n: usize| Value::UnsignedInt(n as u128);
    let mut put = |the: &str, n: usize, is: Value| -> Result<()> {
        changes.associate_in(layer(at)?, the.parse()?, entity(n)?, is, Cardinality::Many);
        Ok(())
    };
    if at > 0 {
        for n in (0..SIZE).step_by(40) {
            for more in 0..100 {
                put("eg.c/a", n, number(1_000 + more))?;
                put("eg.c/b", n, number(1_000 + more))?;
            }
        }
        return Ok(());
    }
    for n in 0..SIZE {
        put("eg.c/k", n, number(n))?;
        put("eg.c/a", n, number(n % 7))?;
        put("eg.c/b", n, number(n % 7))?;
        put("eg.c/far", n, Value::Entity(entity(n * 7_919 % SIZE)?))?;
    }
    Ok(())
}

/// A served repository of [`CLAIMS`] and `layers` layers of [`entries`].
async fn site(layers: usize) -> Result<Site> {
    let held = (0..layers)
        .map(|at| {
            let mut changes = Changes::new();
            entries(&mut changes, at)?;
            Ok(changes)
        })
        .collect::<Result<Vec<_>>>()?;
    served(CLAIMS, held).await
}

/// How many messages the lists here hold, and the trips each of the three
/// reads of one may wait for, on demand and ahead.
const LISTS: [(usize, [[u64; 2]; 3]); 2] = [
    (600, [[3, 2], [7, 6], [7, 6]]),
    (2_500, [[6, 5], [9, 8], [9, 8]]),
];

const LIST_CLAIMS: &str = "
(concept :l/at :the eg.l/at :as natural)
(concept :l/mood :the eg.l/mood :as natural)
(concept :l/text :the eg.l/text :as text)
(concept :l/answers :the eg.l/answers :as entity)
(concept :l/from :the eg.l/from :as natural)
(concept :l/to :the eg.l/to :as natural)
(concept :d/mood :the eg.d/mood :as natural)
(concept :page/mood :the eg.page/mood :as natural)
(rule (deduce (?m :d/mood ?x)) (?m :l/mood ?x))
(rule (deduce (page:0 :page/mood (max ?x)))
  (window:0 :l/from ?from) (window:0 :l/to ?to)
  (?m :l/at ?at) (?at >= ?from) (?at < ?to) (?m :l/mood ?x))
";

/// A served list of `messages`, each with a mood and answering any other, and
/// a window over six of them.
async fn list(messages: usize) -> Result<Site> {
    let mut changes = Changes::new();
    let mut put = |the: &str, of: Entity, is: Value| -> Result<()> {
        changes.associate_in(layer(0)?, the.parse()?, of, is, Cardinality::One);
        Ok(())
    };
    let number = |n: usize| Value::UnsignedInt(n as u128);
    let message = |at: usize| format!("m:{at}").parse::<Entity>();
    put("eg.l/from", "window:0".parse()?, number(2))?;
    put("eg.l/to", "window:0".parse()?, number(8))?;
    for at in 0..messages {
        let answered = message(at * 7_919 % messages)?;
        put("eg.l/at", message(at)?, number(at))?;
        put("eg.l/mood", message(at)?, number(at * 31 % 6))?;
        put("eg.l/answers", message(at)?, Value::Entity(answered))?;
        put(
            "eg.l/text",
            message(at)?,
            Value::String(format!("{at:.<200}")),
        )?;
    }
    served(LIST_CLAIMS, vec![changes]).await
}

/// A served repository of `claims` and what each layer holds.
async fn served(claims: &'static str, held: Vec<Changes>) -> Result<Site> {
    let layers = held.len();
    let seed = Seed::new(1_842 + layers as u64);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("derived-join-trips"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("derived-join-trips"));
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
    let checked = check(&author, claims);
    assert_eq!(checked.refusals().next(), None);
    apply(&mut author, &upstream, &checked, &operator).await?;
    let mut own = Changes::new();
    for at in 1..layers {
        LayerDeclaration::new(layer(at)?, LayerType::Branch).assert(&mut own);
    }
    let mut held = held.into_iter();
    held.next()
        .context("what the primary holds")?
        .assert(&mut own);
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
        for more in held {
            more.assert(&mut changes);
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
        let told = check(&analyzer, site.claims);
        analyzer.applied(&told);
        Ok(Self {
            stack,
            session,
            analyzer,
        })
    }

    /// How many rows `asked` answers, and what it costs.
    async fn read(&self, asked: &str) -> Result<(usize, Cost)> {
        let checked = check(&self.analyzer, asked);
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

/// What `asked` costs a replica of `site` that holds nothing, which answers
/// `rows` rows. Asked again it costs nothing.
async fn cold(site: &Site, ahead: bool, asked: &str, rows: usize) -> Result<Cost> {
    let replica = Replica::of(site, ahead).await?;
    let (found, cost) = replica.read(asked).await?;
    assert_eq!(found, rows, "{asked}");
    assert_eq!(replica.read(asked).await?, (rows, NOTHING), "{asked}");
    Ok(cost)
}

/// A join over a derived relation waits for few trips, on demand and ahead,
/// over one layer and three. Over one it asks for the blocks the same join
/// over the stored relation asks for, and ahead for at most one more, as how
/// much a rule derives is not known. Over three both ask ahead in every
/// layer, the derived one for few blocks more. Read one entity after another, the second would
/// wait for 26 trips. The first finds its entities by a range, which goes on
/// past its first rows once the read beside it has asked for them.
#[tokio::test(start_paused = true)]
async fn it_joins_a_derived_relation_in_few_trips() -> Result<()> {
    let _alone = simulation::counting().await;
    let range =
        format!("(query (deduce (my:row :my/row* [?x ?k])) (?x :c/k ?k) (?k < {BELOW}) (?x % ?a))");
    let mut dearer = Vec::new();
    for layers in [1, 3] {
        let site = site(layers).await?;
        for (asked, rows, limits) in [
            (range.as_str(), BELOW, [5, 4]),
            (
                "(query (deduce (my:row :my/row* [?x ?y])) (?x :c/far ?y) (?y % ?a))",
                SIZE,
                [6, 5],
            ),
            (
                "(query (deduce (my:row :my/row* [?x ?b])) (?x :c/b* ?b) (?x % ?a))",
                SIZE,
                [4, 4],
            ),
            (
                "(query (deduce (my:row :my/row* [?x ?b])) (?x :m/b* ?b) (?x % ?a))",
                SIZE,
                [4, 4],
            ),
        ] {
            for (ahead, limit) in [false, true].into_iter().zip(limits) {
                let derived = cold(&site, ahead, &asked.replace('%', ":m/a*"), rows).await?;
                let stored = cold(&site, ahead, &asked.replace('%', ":c/a*"), rows).await?;
                let more = match layers {
                    1 => u64::from(ahead),
                    _ => stored.blocks / 3,
                };
                if derived.trips.max(stored.trips) > limit || derived.blocks > stored.blocks + more
                {
                    dearer.push((layers, asked, ahead, derived, stored));
                }
            }
        }
    }
    assert!(dearer.is_empty(), "{dearer:#?}");
    Ok(())
}

/// Relations of [`CLAIMS`]'s kind, over which rules derive others.
const LAYERED_CLAIMS: &str = "
(concept :c/a :the eg.c/a :as natural)
(concept :c/t :the eg.c/t :as natural)
(concept :c/far :the eg.c/far :as entity)
(concept :m/a :the eg.m/a :as natural)
(concept :m/far :the eg.m/far :as entity)
(rule (deduce (?x :m/a* ?a)) (?x :c/a* ?a))
(rule (deduce (?x :m/far* ?y)) (?x :c/far* ?y))
";

/// A served repository of three layers, each of which holds every relation of
/// every entity.
async fn layered() -> Result<Site> {
    let mut held = Vec::new();
    for at in 0..3 {
        let mut changes = Changes::new();
        for n in 0..SIZE {
            for (the, is) in [
                ("eg.c/a", Value::UnsignedInt(n as u128 % 7)),
                ("eg.c/t", Value::UnsignedInt(n as u128 * 31 % 1_000)),
                ("eg.c/far", Value::Entity(entity(n * 7_919 % SIZE)?)),
            ] {
                changes.associate_in(layer(at)?, the.parse()?, entity(n)?, is, Cardinality::Many);
            }
        }
        held.push(changes);
    }
    served(LAYERED_CLAIMS, held).await
}

/// A join in which one premise names a layer waits for no more trips than
/// before a derived relation looked ahead. What the read of one premise asks
/// for ahead in the other layers, the premises beside it read next: asked for
/// in the layer it names alone, the first read here waits for some trips more.
/// Before, the first took the trips it takes now and the second 15.
#[tokio::test(start_paused = true)]
async fn it_joins_a_read_of_one_layer_in_no_more_trips() -> Result<()> {
    let _alone = simulation::counting().await;
    let site = layered().await?;
    let mut dearer = Vec::new();
    for (asked, rows, limits) in [
        (
            "(query (deduce (my:row :my/row* [?x ?w])) (?x :c/a* ?w) (?x :m/far ?y) (?y :c/a* ?a :in memory:layer-1))",
            SIZE,
            [9, 7],
        ),
        (
            "(query (deduce (my:row :my/row* [?y ?a])) (?y :m/a* ?a :in memory:) (?x :c/far ?y) (?x :c/t ?t))",
            SIZE,
            [7, 8],
        ),
    ] {
        for (ahead, limit) in [false, true].into_iter().zip(limits) {
            let cost = cold(&site, ahead, asked, rows).await?;
            if cost.trips > limit {
                dearer.push((asked, ahead, cost));
            }
        }
    }
    assert!(dearer.is_empty(), "{dearer:#?}");
    Ok(())
}

/// A list that shows a field of what each row points at, where a rule derives
/// the field, waits for no more trips than the same list of the stored field,
/// however long it is. The second and third read a page that gathers the moods
/// of a window, beside every message. Read one row after another they waited
/// for nearly each leaf: 43 trips, 40 and 40 over 2,500 messages.
#[tokio::test(start_paused = true)]
async fn it_reads_a_list_of_a_derived_field_in_few_trips() -> Result<()> {
    let _alone = simulation::counting().await;
    let mut dearer = Vec::new();
    for (messages, limits) in LISTS {
        let site = list(messages).await?;
        for ((asked, rows), limits) in [
            (
                "(query (deduce (my:row :my/row* [?m ?p])) (?m :l/answers ?p) (?p :d/mood ?x))",
                messages,
            ),
            (
                "(query (deduce (my:row :my/row* [?p ?any])) (?p :page/mood ?any) (?m :l/answers ?p))",
                0,
            ),
            ("(query (deduce (my:row :my/row* [?m ?p])) (?m :l/answers ?p) (?p :page/mood ?x))", 0),
        ]
        .into_iter()
        .zip(limits)
        {
            for (ahead, limit) in [false, true].into_iter().zip(limits) {
                let cost = cold(&site, ahead, asked, rows).await?;
                if cost.trips > limit {
                    dearer.push((messages, asked, ahead, cost));
                }
            }
        }
    }
    assert!(dearer.is_empty(), "{dearer:#?}");
    Ok(())
}

/// One relation read as a choice, whose cases have the order written, and as
/// any entity, which has the alphabet's.
/// The cases of `:s/state` and their places, written out.
const PLACES: &str = "{:of [[0 :open] [1 :doing] [2 :done]]}";

const RANKED_CLAIMS: &str = "
(concept :s/state :the eg.s/state :as #[:open :doing :done])
(concept :s/word :the eg.s/state :as entity)
(concept :s/goal :the eg.s/goal :as #[:open :doing :done])
(concept :s/aim :the eg.s/goal :as entity)
(concept :s/team :the eg.s/team :as entity)
(concept :s/title :the eg.s/title :as natural)
(concept :g/most-0 :the eg.g/most-0 :as #[:open :doing :done])
(rule (deduce (?g :g/most-0 (max ?s))) (?x :s/team ?g) (?x :s/state ?s))
(concept :g/last-0 :the eg.g/last-0 :as entity)
(rule (deduce (?g :g/last-0 (max ?s))) (?x :s/team ?g) (?x :s/word ?s))
(concept :g/most-1 :the eg.g/most-1 :as #[:open :doing :done])
(rule (deduce (?g :g/most-1 (max ?s))) (?x :s/team ?g) (?x :s/state ?s))
(concept :g/last-1 :the eg.g/last-1 :as entity)
(rule (deduce (?g :g/last-1 (max ?s))) (?x :s/team ?g) (?x :s/word ?s))
(concept :g/most-2 :the eg.g/most-2 :as #[:open :doing :done])
(rule (deduce (?g :g/most-2 (max ?s))) (?x :s/team ?g) (?x :s/state ?s))
(concept :g/last-2 :the eg.g/last-2 :as entity)
(rule (deduce (?g :g/last-2 (max ?s))) (?x :s/team ?g) (?x :s/word ?s))
";

/// What ranks a choice waits for no more trips, and asks for no more blocks,
/// than what goes by the alphabet: the order is in the question or the rule.
///
/// A rule is read by its name, a hash, and which block that is in is chance:
/// a block and a trip more or less. So each rule is there under three names,
/// and the least of them is compared.
#[tokio::test(start_paused = true)]
async fn it_ranks_a_choice_in_as_many_trips_as_any_entity() -> Result<()> {
    let _alone = simulation::counting().await;
    let mut changes = Changes::new();
    for n in 0..SIZE {
        let state = |n: usize| ["open:", "doing:", "done:"][n % 3].parse();
        for (the, is) in [
            ("eg.s/state", Value::Entity(state(n)?)),
            ("eg.s/goal", Value::Entity(state(n / 3)?)),
            ("eg.s/team", Value::Entity(entity(SIZE + n % 9)?)),
            ("eg.s/title", Value::UnsignedInt(n as u128)),
        ] {
            changes.associate_in(layer(0)?, the.parse()?, entity(n)?, is, Cardinality::One);
        }
    }
    let site = served(RANKED_CLAIMS, vec![changes]).await?;
    let team = entity(SIZE)?;
    let mut dearer = Vec::new();
    for (ranked, plain) in [
        (
            "(query (deduce (my:row :my/row* [?x ?n])) (?x :s/state ?s) (?x :s/title ?n) (?s > :doing))".to_string(),
            "(query (deduce (my:row :my/row* [?x ?n])) (?x :s/word ?s) (?x :s/title ?n) (?s > :doing))".to_string(),
        ),
        (
            format!("(query (deduce (my:row :my/row* [?x ?s])) (?x :s/team {team}) (?x :s/state ?s) (?s >= :done))"),
            format!("(query (deduce (my:row :my/row* [?x ?s])) (?x :s/team {team}) (?x :s/word ?s) (?s >= :done))"),
        ),
        (
            "(query (deduce (my:row :my/row* [?x ?n])) (?x :s/state ?s) (?x :s/title ?n) (unless (?s > :doing)))".to_string(),
            "(query (deduce (my:row :my/row* [?x ?n])) (?x :s/word ?s) (?x :s/title ?n) (unless (?s > :doing)))".to_string(),
        ),
        (
            "(query (deduce (my:row :my/row* [?x])) (?x :s/state ?s) (?x :s/goal ?g) (?s < ?g))".to_string(),
            "(query (deduce (my:row :my/row* [?x])) (?x :s/word ?s) (?x :s/aim ?g) (?s < ?g))".to_string(),
        ),
        (
            format!("(query (deduce (my:row :my/row* [?x])) (?x :s/team {team}) (?x :s/state ?s) (?x :s/goal ?g) (?s < ?g))"),
            format!("(query (deduce (my:row :my/row* [?x])) (?x :s/team {team}) (?x :s/word ?s) (?x :s/aim ?g) (?s < ?g))"),
        ),
        (
            format!("(query (deduce (my:row :my/row* [?x])) ({team} :s/goal ?g) (?x :s/state ?s) (?s < ?g))"),
            format!("(query (deduce (my:row :my/row* [?x])) ({team} :s/aim ?g) (?x :s/word ?s) (?s < ?g))"),
        ),
        // A table asked for one of its rows says which facts are asked for.
        (
            format!(
                "(query (deduce (my:row :my/row* [?x ?n])) ({PLACES} collection-member [2 ?s]) (?x :s/state ?s) (?x :s/title ?n))"
            ),
            "(query (deduce (my:row :my/row* [?x ?n])) (?x :s/word ?s) (?x :s/title ?n) (?s > :doing))".to_string(),
        ),
        (
            format!(
                "(query (deduce (my:row :my/row* [?x ?n])) ({PLACES} collection-member [?r ?s]) (?r = 2) (?x :s/state ?s) (?x :s/title ?n))"
            ),
            "(query (deduce (my:row :my/row* [?x ?n])) (?x :s/word ?s) (?x :s/title ?n) (?s > :doing))".to_string(),
        ),
        (
            "(query (deduce (my:row :my/row* [... (list ?n :by ?s)])) (?x :s/state ?s) (?x :s/title ?n))".to_string(),
            "(query (deduce (my:row :my/row* [... (list ?s :by ?n)])) (?x :s/state ?s) (?x :s/title ?n))".to_string(),
        ),
        (
            "(query (deduce (my:row :my/row* {:m (max ?s)})) (?x :s/state ?s))".to_string(),
            "(query (deduce (my:row :my/row* {:m (distinct ?s)})) (?x :s/state ?s))".to_string(),
        ),
    ] {
        for ahead in [false, true] {
            let (_, one) = Replica::of(&site, ahead).await?.read(&ranked).await?;
            let (_, other) = Replica::of(&site, ahead).await?.read(&plain).await?;
            if one.trips > other.trips || one.blocks > other.blocks {
                dearer.push((ranked.clone(), ahead, one, other));
            }
        }
    }
    assert!(dearer.is_empty(), "{dearer:#?}");

    for subject in ["?g".to_string(), team.to_string()] {
        for ahead in [false, true] {
            let mut least = [u64::MAX; 2];
            for n in 0..3 {
                for (least, name) in least.iter_mut().zip(["most", "last"]) {
                    let asked = format!("({subject} :g/{name}-{n} ?s)");
                    let (_, cost) = Replica::of(&site, ahead).await?.read(&asked).await?;
                    *least = cost.trips.min(*least);
                }
            }
            let [ranked, plain] = least;
            assert!(ranked <= plain, "{subject}, {ahead}: {ranked} > {plain}");
        }
    }
    Ok(())
}
