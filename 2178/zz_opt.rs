#![cfg(not(target_arch = "wasm32"))]
#![allow(dead_code, unused_imports)]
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
use futures_util::{StreamExt as _, TryStreamExt as _};
use dialog_query::{ConceptDescriptor, ConceptQuery, Parameters, Term};
use serde_json::json;
use std::hash::{Hash as _, Hasher as _};
use std::pin::pin;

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



/// One field in how many things.
const RATES: [usize; 9] = [1, 1, 2, 3, 7, 50, 400, 5_000_000, 1];

fn mixed(a: u64, b: u64) -> u64 {
    let mut x = a.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ b.wrapping_mul(0xC2B2_AE3D_27D4_EB4F);
    x ^= x >> 31;
    x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x ^ (x >> 29)
}

fn setting(name: &str, or: u64) -> u64 {
    std::env::var(name).ok().and_then(|it| it.parse().ok()).unwrap_or(or)
}

/// The fields of a concept, `name` required and `name?` not.
fn concept(fields: &[String]) -> Result<ConceptQuery> {
    let mut with = serde_json::Map::new();
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    for field in fields {
        let name = field.trim_end_matches('?');
        let mut read = json!({ "the": format!("t/{name}"), "as": "natural:", "cardinality": "one" });
        if name != field {
            read["optional"] = json!(true);
        }
        with.insert(name.into(), read);
        terms.insert(name.into(), Term::var(name));
    }
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": with }))?;
    Ok(ConceptQuery { predicate, terms })
}

/// Random concepts with optional fields, or those of `ZZ_FIELDS`, each read by
/// a replica that holds nothing: a line for each with its trips and blocks.
#[tokio::test(start_paused = true)]
async fn concepts() -> Result<()> {
    let _alone = simulation::counting().await;
    let names: Vec<String> = ('a'..='r').map(String::from).collect();
    for db in setting("ZZ_FROM", 0)..setting("ZZ_TO", 1) {
        let things = [300usize, 1_500, 2_000, 5_000][(db % 4) as usize];
        let layers = [1usize, 3][(db / 4 % 2) as usize];
        // Facts of a thing in one layer, or each field in one.
        let by_field = db / 8 % 2 == 1;
        let rate = |at: usize| RATES[at % RATES.len()];
        let site = site_of(Seed::new(21_780 + db), "", layers, |own, layer_at| {
            for of in 0..things {
                let e: Entity = format!("t:{of}").parse()?;
                for (at, name) in names.iter().enumerate() {
                    let put = if by_field { at % layers } else { mixed(of as u64, 7 + db) as usize % layers };
                    // The second nine fields are held by the same things as one another.
                    let salt = if at < 9 { at as u64 } else { 99 };
                    if put == layer_at && mixed(of as u64, salt + 31 * db) as usize % rate(at) == 0 {
                        own.associate_in(layer(put)?, format!("t/{name}").parse()?, e.clone(), Value::UnsignedInt((mixed(of as u64, 1000 + at as u64) % 40) as u128), Cardinality::One);
                    }
                }
                if layer_at == 0 {
                    own.associate_in(layer(0)?, "z/pad".parse()?, e, Value::String(format!("{of:0>120}")), Cardinality::One);
                }
            }
            Ok(())
        }).await?;
        let mut reads: Vec<Vec<String>> = Vec::new();
        if let Ok(asked) = std::env::var("ZZ_FIELDS") {
            reads.extend(asked.split(',').map(|it| it.split(' ').map(String::from).collect()));
        } else {
            for nth in 0..setting("ZZ_READS", 30) {
                let mut dice = mixed(db, 5_000 + nth);
                let mut roll = |of: u64| { dice = mixed(dice, 3); (dice >> 7) % of };
                // One in six is as tonk's: one field required, twelve not.
                let (must, may) = if nth % 6 == 5 { (1, 12) } else { (1 + roll(3) as usize, 1 + roll(4) as usize) };
                let mut left = names.clone();
                let mut fields = Vec::new();
                for at in 0..must + may {
                    let name = left.remove(roll(left.len() as u64) as usize);
                    fields.push(if at < must { name } else { format!("{name}?") });
                }
                reads.push(fields);
            }
        }
        for fields in reads {
            let query = concept(&fields)?;
            for ahead in [false, true] {
                let cold = Replica::of(&site, ahead).await?;
                simulation::lockstep(true);
                simulation::reset_tally();
                let (chain, gets) = (simulation::longest_chain(), simulation::get_ledger());
                let rows = cold.stack.query().select(query.clone()).perform(&cold.session).try_collect::<Vec<_>>().await;
                let (trips, blocks) = (simulation::longest_chain() - chain, simulation::get_ledger().since(&gets).unique_blocks());
                simulation::lockstep(false);
                let mut told: Vec<String> = rows?.iter().map(|row| format!("{} {:?}", row.this_uri(), fields.iter().map(|it| row.view(it.trim_end_matches('?'))).collect::<Vec<_>>())).collect();
                told.sort();
                let mut hash = std::hash::DefaultHasher::new();
                told.hash(&mut hash);
                println!("OPT {db}|{things}|{layers}|{by_field}|{ahead}|{}|{}|{:x}|{trips}|{blocks}", fields.join(" "), told.len(), hash.finish());
            }
        }
    }
    Ok(())
}
