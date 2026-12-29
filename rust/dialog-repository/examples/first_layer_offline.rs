//! Not to be merged. Saves with the remote away after a first pull (#2322).
//!
//! ZN=600 ZLAYER=1 cargo run -p dialog-repository --features helpers --example first_layer_offline
use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Statement as _, Value};
use dialog_credentials::{Credential, SignerCredential};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::{Output as _, Term};
use dialog_remote_fs::FsAddress;
use dialog_repository::helpers::{Counting, Order};
use dialog_repository::*;
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
pub async fn connect<Env: PeersEnv>(
    name: &str,
    address: impl Into<SiteAddress>,
    subject: dialog_varsig::Did,
    env: &Env,
) -> anyhow::Result<ConnectedReplica> {
    let address = address.into();
    let did = "did:web:origin.example".parse::<dialog_varsig::Did>()?;
    contact(&did)
        .add_address(address)
        .name(name)
        .perform(env)
        .await?;
    Ok(contact(&did)
        .connect()
        .repository(subject)
        .open()
        .perform(env)
        .await?)
}
/// Commit `changes` to `branch` and push it.
async fn commit<S: PeerSpace>(
    branch: &Branch,
    changes: Changes,
    operator: &Peer<S, Session>,
) -> Result<()> {
    branch
        .transaction()
        .integrate(changes)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    branch.push().perform(operator).await?.context("push")?;
    Ok(())
}

/// A repository served by one remote, with the session that writes it.
struct Served {
    repository: Repository<SignerCredential>,
    operator: Peer<VolatileSpace, Session>,
    address: SiteAddress,
    remote: ConnectedReplica,
}

impl Served {
    async fn new(seed: &Seed) -> Result<Self> {
        let (operator, profile) = seed.session_with_peer().await;
        let repository = profile
            .space(seed.name("cold-layer"))
            .create()
            .with_credential(seed.signer("space").await?)
            .perform(&operator)
            .await?;
        let location = Location::new(Directory::Temp, unique_name("cold-layer"));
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
        Ok(Self {
            repository,
            operator,
            address,
            remote,
        })
    }

    /// A branch of the repository, pushing to the remote's of its name.
    async fn branch(&self, name: &str) -> Result<Branch> {
        let branch = self
            .repository
            .branch(name)
            .open()
            .perform(&self.operator)
            .await?;
        let served = self
            .remote
            .branch(name)
            .open()
            .perform(&self.operator)
            .await?;
        branch.set_upstream(served).perform(&self.operator).await?;
        Ok(branch)
    }

    /// Let `peer` reach the repository, and answer its `main` branch, which
    /// tracks the remote's and holds nothing.
    async fn joined<S: PeerSpace>(
        &self,
        session: &Peer<S, Session>,
        peer: &Peer<S>,
    ) -> Result<Branch> {
        peer.access()
            .save(
                self.repository
                    .access()
                    .claim(&self.repository)
                    .delegate(peer.did())
                    .perform(&self.operator)
                    .await?,
            )
            .perform(session)
            .await?;
        let replica = peer
            .space(unique_name("replica"))
            .open()
            .perform(session)
            .await?;
        let did = self.repository.did();
        let origin = connect("origin", self.address.clone(), did, session).await?;
        let branch = replica.branch("main").open().perform(session).await?;
        let tracked = origin.branch("main").open().perform(session).await?;
        branch.set_upstream(tracked).perform(session).await?;
        Ok(branch)
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    use futures_util::future::join_all;
    let asks = |fields: serde_json::Value| -> dialog_query::concept::query::ConceptQuery {
        let mut terms = dialog_query::Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        for name in fields.as_object().unwrap().keys() {
            terms.insert(name.clone(), Term::var(name.as_str()));
        }
        dialog_query::concept::query::ConceptQuery {
            predicate: serde_json::from_value(serde_json::json!({ "with": fields }))
                .expect("a concept"),
            terms,
        }
    };
    let text =
        |the: String| serde_json::json!({ "the": the, "as": "text:", "cardinality": "many" });
    for size in std::env::var("ZN").map_or(vec![600usize, 6_000, 20_000], |n| {
        vec![n.parse().expect("a size")]
    }) {
        let seed = Seed::new(2323);
        let _entropy: entropy::Seeded = seed.entropy();
        let served = Served::new(&seed).await?;
        let (upstream, operator) = (served.branch("main").await?, &served.operator);
        let mut changes = Changes::new();
        for at in 0..size {
            let of: Entity =
                format!("id:{:08x}", (at as u32).wrapping_mul(2_654_435_761)).parse()?;
            for name in [format!("a/k{:02}", at % 100), "n/w".to_string()] {
                AttributeStatement {
                    the: QueryRelation::from(name.parse::<Relation>()?),
                    of: of.clone(),
                    is: Value::String(format!("{at:0>60}")),
                    cardinality: Some(Cardinality::Many),
                }
                .assert(&mut changes);
            }
        }
        commit(&upstream, changes, operator).await?;
        if std::env::var("ZLAYER").is_ok() {
            let mut declared = Changes::new();
            LayerDeclaration::new("memory:notes".parse()?, LayerType::Branch).assert(&mut declared);
            let stack = upstream
                .stack()
                .declare(declared.clone())
                .perform(operator)
                .await?;
            let mut noted = declared;
            for at in 0..size / 4 {
                AttributeStatement {
                    the: QueryRelation::from(format!("a/k{:02}", at % 100).parse::<Relation>()?),
                    of: format!("noted:{at}").parse()?,
                    is: Value::String(format!("{at:0>60}")),
                    cardinality: Some(Cardinality::Many),
                }
                .at("memory:notes".parse::<Entity>()?)
                .assert(&mut noted);
            }
            stack
                .transaction()
                .integrate(noted)
                .commit()
                .publish()
                .perform(operator)
                .await?;
            upstream.refresh(operator).await?;
            upstream.push().perform(operator).await?.context("push")?;
        }
        let root = match &served.address {
            SiteAddress::Fs(address) => format!("{address:?}"),
            _ => unreachable!(),
        };
        if size == 600 {
            eprintln!("{root}");
        }
        let named = root
            .split('"')
            .find(|part| part.starts_with("cold-layer"))
            .expect("the directory")
            .to_string();
        let place = std::env::temp_dir().join(&named);
        assert!(place.exists(), "{place:?}");
        let away = std::env::temp_dir().join(format!("{named}-away"));
        for (mode, download) in [
            ("Minimal", Download::MinimalRanges),
            ("Queried", Download::QueriedRanges),
            ("Operational", Download::Operational),
            ("Everything", Download::Everything),
        ] {
            for page in [
                "read, no live",
                "live list",
                "read, then live list",
                "live none",
                "read none, then live none",
                "stack: live list",
                "stack: read, then live list",
                "stack: live join",
                "stack: read join, then live join",
            ] {
                let mut said = Vec::new();
                for save in ["new", "read", "other", "two", "layer"] {
                    if save == "layer"
                        && (std::env::var("ZLAYER").is_err() || !page.starts_with("stack"))
                    {
                        continue;
                    }
                    let keys = Seed::new(7);
                    let (session, peer) = keys.session_with_peer().await;
                    let branch = served.joined(&session, &peer).await?;
                    let env = Counting::new(session);
                    let query = || {
                        asks(if page.contains("none") {
                            serde_json::json!({ "v": text("z/k01".into()) })
                        } else if page.contains("join") {
                            serde_json::json!({ "v": text("a/k01".into()), "w": text("n/w".into()) })
                        } else {
                            serde_json::json!({ "v": text("a/k01".into()) })
                        })
                    };
                    let stack = match page.starts_with("stack") {
                        true => Some(branch.stack().perform(&env).await?),
                        false => None,
                    };
                    let mut live = match &stack {
                        Some(stack) => stack.subscription(query()),
                        None => branch.subscribe(query()),
                    };
                    let lives = !page.contains("no live");
                    if lives {
                        live.poll(&env).await?;
                    }
                    branch.pull(download.clone()).perform(&env).await?;
                    if page.contains("read") {
                        let _: Vec<dialog_query::ConceptConclusion> = match &stack {
                            Some(stack) => {
                                stack
                                    .query()
                                    .select(query())
                                    .perform(&env)
                                    .try_vec()
                                    .await?
                            }
                            None => {
                                branch
                                    .query()
                                    .select(query())
                                    .perform(&env)
                                    .try_vec()
                                    .await?
                            }
                        };
                    }
                    env.reset();
                    let mut rows = 0;
                    if lives {
                        rows = live
                            .poll(&env)
                            .await?
                            .map_or(0, |delta| delta.asserted.len());
                    }
                    let blocks = env.fetched_blocks().0;
                    // The network goes away.
                    std::fs::rename(&place, &away)?;
                    let fact = |at: usize, the: &str| -> Result<Changes> {
                        let mut changes = Changes::new();
                        let of = if at == usize::MAX {
                            "id:new".to_string()
                        } else {
                            format!("id:{:08x}", (at as u32).wrapping_mul(2_654_435_761))
                        };
                        AttributeStatement {
                            the: QueryRelation::from(the.parse::<Relation>()?),
                            of: of.parse()?,
                            is: Value::String("mine".into()),
                            cardinality: Some(Cardinality::Many),
                        }
                        .assert(&mut changes);
                        Ok(changes)
                    };
                    let mut saves = vec![match save {
                        "new" | "two" => fact(usize::MAX, "a/k01")?,
                        "read" => fact(1, "a/k01")?,
                        "layer" => {
                            let mut changes = Changes::new();
                            AttributeStatement {
                                the: QueryRelation::from("a/k05".parse::<Relation>()?),
                                of: "noted:new".parse()?,
                                is: Value::String("mine".into()),
                                cardinality: Some(Cardinality::Many),
                            }
                            .at("memory:notes".parse::<Entity>()?)
                            .assert(&mut changes);
                            changes
                        }
                        _ => fact(5, "a/k05")?,
                    }];
                    if save == "two" {
                        saves.push(fact(1, "n/w")?);
                    }
                    let mut ok = true;
                    let mut why = String::new();
                    for changes in saves {
                        let saved = match &stack {
                            Some(stack) => stack
                                .assert(changes)
                                .perform(&env)
                                .await
                                .map(|_| ())
                                .map_err(|error| format!("{error}")),
                            None => branch
                                .transaction()
                                .integrate(changes)
                                .commit()
                                .publish()
                                .perform(&env)
                                .await
                                .map(|_| ())
                                .map_err(|error| format!("{error}")),
                        };
                        if let Err(error) = saved {
                            ok = false;
                            why = error;
                        }
                        let _ = branch.refresh(&env).await;
                    }
                    std::fs::rename(&away, &place)?;
                    said.push(format!("{save} {}", if ok { "ok" } else { "REFUSED" }));
                    if save == "new" {
                        said.insert(0, format!("rows {rows}, poll fetched {blocks} |"));
                    }
                    if !ok && std::env::var("WHY").is_ok() {
                        eprintln!("{mode} {page} {save}: {why}");
                    }
                }
                println!("ZO {size} {mode} | {page} | {}", said.join(", "));
            }
        }
    }
    Ok(())
}
