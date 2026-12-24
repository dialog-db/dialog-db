#![cfg(not(target_arch = "wasm32"))]
use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Fact, FetchBudget, Instruction, Speculation, Value};
use dialog_credentials::Credential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_query::{ConceptDescriptor, ConceptQuery, Parameters, Term};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{Download, RepositoryExt as _, SiteAddress, contact};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;
use futures_util::TryStreamExt as _;

fn number(the: &str, of: &str, is: Value) -> Result<Instruction> {
    Ok(Instruction::Assert(
        Fact {
            the: the.parse()?,
            of: of.parse()?,
            is,
        },
        Cardinality::Many,
    ))
}

fn query(
    the: &str,
    declared: &str,
    asked: &Value,
    cardinality: &str,
    fields: usize,
) -> Result<ConceptQuery> {
    let mut with = serde_json::Map::new();
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    with.insert(
        "value".into(),
        serde_json::json!({"the":the,"as":declared,"cardinality":cardinality}),
    );
    terms.insert("value".into(), Term::Constant(asked.clone()));
    for name in ["width", "zone", "mod250"].iter().take(fields - 1) {
        with.insert((*name).into(), serde_json::json!({"the":format!("cell/{name}"),"as":if *name == "mod250" { "natural:" } else { "text:" },"cardinality":cardinality}));
        terms.insert((*name).to_string(), Term::var(*name));
    }
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({"with": with}))?;
    Ok(ConceptQuery { predicate, terms })
}

fn command(the: &str) -> Result<dialog_query::AttributeStatement> {
    Ok(dialog_query::AttributeStatement {
        the: dialog_query::Relation::from(the.parse::<dialog_corpus::Relation>()?),
        of: "id:command".parse()?,
        is: Value::Entity("id:target".parse()?),
        cardinality: Some(Cardinality::Many),
    })
}

fn var(name: &str) -> serde_json::Value {
    serde_json::json!({"?":{"name":name}})
}

/// The premises of a rule reading what `query` of two fields reads.
fn premises(the: &str, declared: &str, asked: &Value, cardinality: &str) -> Vec<serde_json::Value> {
    let is = match asked {
        Value::UnsignedInt(n) => serde_json::json!(*n as u64),
        Value::String(s) => serde_json::json!(s),
        _ => unreachable!(),
    };
    vec![
        serde_json::json!({"assert":{"with":{"value":{"the":the,"as":declared,"cardinality":cardinality}}},"where":{"this":var("e"),"value":is}}),
        serde_json::json!({"assert":{"with":{"value":{"the":"cell/width","as":"text:","cardinality":cardinality}}},"where":{"this":var("e"),"value":var("w")}}),
    ]
}

fn deduced(
    the: &str,
    declared: &str,
    asked: &Value,
    cardinality: &str,
) -> Result<(dialog_query::DeductiveRule, ConceptQuery)> {
    let rule: dialog_query::rule::DeductiveRuleDescriptor = serde_json::from_value(
        serde_json::json!({
            "deduce": {"with":{"value":{"the":"out/width","as":"text:","cardinality":cardinality}}},
            "when": premises(the, declared, asked, cardinality).into_iter().map(|p| serde_json::from_str::<serde_json::Value>(&p.to_string().replace("\"name\":\"e\"","\"name\":\"this\"").replace("\"name\":\"w\"","\"name\":\"value\"")).unwrap()).collect::<Vec<_>>(),
        }),
    )?;
    let predicate: ConceptDescriptor = serde_json::from_value(
        serde_json::json!({"with":{"value":{"the":"out/width","as":"text:","cardinality":cardinality}}}),
    )?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    Ok((rule.compile()?, ConceptQuery { predicate, terms }))
}

fn induced(
    command: &str,
    the: &str,
    declared: &str,
    asked: &Value,
    cardinality: &str,
) -> Result<dialog_query::InductiveRule> {
    let mut when = vec![
        serde_json::json!({"assert":{"with":{"target":{"the":command,"as":"entity:","in":"channel:"}}},"where":{"this":{"?":{}},"target":var("x")}}),
    ];
    when.extend(premises(the, declared, asked, cardinality));
    let rule: dialog_query::rule::InduceDescriptor = serde_json::from_value(serde_json::json!({
        "when": when,
        "induce": {"assert":[{"attribute":{"the":"log/width","as":"text:","cardinality":"many"},"of":var("e"),"is":var("w")}]}
    }))?;
    Ok(rule.compile()?)
}

#[tokio::test(start_paused = true)]
async fn probe() -> Result<()> {
    let root = std::env::temp_dir().join(unique_name("trips"));
    let list = |name: &str, default: &str| std::env::var(name).unwrap_or(default.into());
    let kinds = list("KINDS", "near natural text");
    let fields: Vec<usize> = list("FIELDS", "2")
        .split(' ')
        .map(|f| f.parse().unwrap())
        .collect();
    for total in list("TOTALS", "1000 2000 10000 30000").split(' ') {
        let total: usize = total.parse()?;
        {
            simulation::configure(None);
            simulation::lockstep(false);
            let seed = Seed::new(1120);
            let _entropy: entropy::Seeded = seed.entropy();
            let (operator, profile) = seed.session_with_peer().await;
            let server = profile
                .space(seed.name("server"))
                .create()
                .with_credential(seed.signer("server").await?)
                .perform(&operator)
                .await?;
            let chain = server
                .access()
                .claim(&server)
                .delegate(profile.did())
                .perform(&operator)
                .await?;
            profile
                .access()
                .save(chain.clone())
                .perform(&operator)
                .await?;
            let dir = root.join(total.to_string());
            std::fs::create_dir_all(&dir)?;
            let location =
                Location::new(Directory::At(dir.to_string_lossy().into_owned()), "space");
            let site = FileSystem::open(&location).await?;
            server
                .did()
                .credential()
                .key("self")
                .save(Credential::Signer(server.credential().clone()))
                .perform(&site)
                .await?;
            let address = FsAddress::new(location);
            let vault = seed.signer("vault").await?.did();
            let branch = server.branch("main").open().perform(&operator).await?;
            contact(&vault)
                .add_address(SiteAddress::Fs(address.clone()))
                .name("origin")
                .perform(&operator)
                .await?;
            let origin = contact("origin")
                .connect()
                .repository(server.did())
                .open()
                .perform(&operator)
                .await?;
            let up = origin.branch("main").open().perform(&operator).await?;
            branch.set_upstream(up).perform(&operator).await?;
            let mut facts = Vec::new();
            // Groups of entities that hold one number and one text each.
            let mut sizes = vec![
                total / 3,
                total / 4,
                total / 6,
                total / 10,
                total / 20,
                total / 40,
            ];
            if total >= 10_000 {
                sizes.extend([300, 30]);
            }
            let mut group = Vec::new();
            for (at, size) in sizes.iter().enumerate() {
                group.extend(std::iter::repeat_n(at, *size));
            }
            for at in 0..total {
                let of = format!("id:{:08x}", (at as u32).wrapping_mul(2_654_435_761));
                let held = group.get(at).copied().unwrap_or(1000 + at);
                facts.push(number("cell/value", &of, Value::UnsignedInt(held as u128))?);
                for m in [8usize, 16, 64, 250] {
                    facts.push(number(
                        &format!("cell/mod{m}"),
                        &of,
                        Value::UnsignedInt((at % m) as u128),
                    )?);
                }
                facts.push(number(
                    "cell/state",
                    &of,
                    Value::String(format!("state{held:0>6}")),
                )?);
                facts.push(number(
                    "cell/near",
                    &of,
                    [
                        Value::UnsignedInt(1),
                        if std::env::var("ALL").is_ok() {
                            Value::UnsignedInt(1)
                        } else {
                            Value::Float(1.25)
                        },
                        if std::env::var("ALL").is_ok() {
                            Value::UnsignedInt(1)
                        } else {
                            Value::Float(1.5)
                        },
                    ][at % 3]
                        .clone(),
                )?);
                facts.push(number(
                    "cell/width",
                    &of,
                    Value::String(format!("{at:0>60}")),
                )?);
                facts.push(number(
                    "cell/zone",
                    &of,
                    Value::String(format!("{at:0>60}")),
                )?);
            }
            branch
                .transaction()
                .integrate(facts.into_iter().collect::<Changes>())
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            println!("ROW-stage committed");
            let numbers = [("cell/mod8", 1u128), ("cell/mod64", 1), ("cell/mod250", 1)];
            if list("HOW", "concept").contains("commit") {
                let mut rules = branch.transaction();
                for (at, (the, n)) in numbers.iter().enumerate() {
                    for c in ["one", "many"] {
                        rules = rules.assert(&induced(
                            &format!("cmd/{c}{at}"),
                            the,
                            "natural:",
                            &Value::UnsignedInt(*n),
                            c,
                        )?);
                    }
                }
                rules.commit().publish().perform(&operator).await?;
            }
            branch.push().perform(&operator).await?.context("push")?;

            println!("ROW-stage pushed");
            let conns: Option<usize> = std::env::var("CONNS").ok().map(|c| c.parse().unwrap());
            simulation::lockstep(conns.is_none());
            simulation::configure(conns.map(|c| simulation::NetworkShape {
                latency: std::time::Duration::from_millis(50),
                auth_latency: std::time::Duration::ZERO,
                bandwidth: None,
                connections: Some(c),
            }));
            if std::env::var("REAL").is_ok() {
                tokio::time::resume();
            }
            let mut asks: Vec<(String, &str, &str, Value)> = Vec::new();
            if kinds.contains("near") {
                for declared in ["natural:", "integer:", "decimal:0"] {
                    asks.push((
                        format!("near {declared}"),
                        "cell/near",
                        declared,
                        Value::UnsignedInt(1),
                    ));
                }
            }
            if kinds.contains("mod") {
                for (m, the) in [
                    (8, "cell/mod8"),
                    (16, "cell/mod16"),
                    (64, "cell/mod64"),
                    (250, "cell/mod250"),
                ] {
                    for declared in ["natural:"] {
                        asks.push((
                            format!("mod{m} {declared}"),
                            the,
                            declared,
                            Value::UnsignedInt(
                                std::env::var("ASK").map_or(1, |a| a.parse().unwrap()),
                            ),
                        ));
                    }
                }
            }
            for (at, size) in sizes.iter().enumerate() {
                if kinds.contains("natural") {
                    asks.push((
                        format!("natural {size}"),
                        "cell/value",
                        "natural:",
                        Value::UnsignedInt(at as u128),
                    ));
                }
                if kinds.contains("text") {
                    asks.push((
                        format!("text {size}"),
                        "cell/state",
                        "text:",
                        Value::String(format!("state{at:0>6}")),
                    ));
                }
            }
            let single = 1000 + total - 1;
            if kinds.contains("natural") {
                asks.push((
                    "natural 1".into(),
                    "cell/value",
                    "natural:",
                    Value::UnsignedInt(single as u128),
                ));
            }
            if kinds.contains("text") {
                asks.push((
                    "text 1".into(),
                    "cell/state",
                    "text:",
                    Value::String(format!("state{single:0>6}")),
                ));
            }
            for (label, the, declared, asked) in asks {
                for cardinality in ["one", "many"] {
                    for how in list("HOW", "concept").split(' ') {
                        if how == "commit" && !numbers.iter().any(|n| n.0 == the) {
                            continue;
                        }
                        for &fields in &fields {
                            for ahead in [false, true] {
                                let (operator, profile) = seed.session_with_peer().await;
                                profile
                                    .access()
                                    .save(chain.clone())
                                    .perform(&operator)
                                    .await?;
                                if !ahead {
                                    Provider::<Speculation>::execute(&operator, ())
                                        .await
                                        .set_budget(FetchBudget::ZERO);
                                }
                                let name = seed.name("client");
                                let repo = profile
                                    .space(name.clone())
                                    .create()
                                    .with_credential(seed.signer(&name).await?)
                                    .perform(&operator)
                                    .await?;
                                contact(&vault)
                                    .add_address(SiteAddress::Fs(address.clone()))
                                    .name("origin")
                                    .perform(&operator)
                                    .await?;
                                let origin = contact("origin")
                                    .connect()
                                    .repository(server.did())
                                    .open()
                                    .perform(&operator)
                                    .await?;
                                let client = repo.branch("main").open().perform(&operator).await?;
                                let up = origin.branch("main").open().perform(&operator).await?;
                                client.set_upstream(up).perform(&operator).await?;
                                client
                                    .pull(Download::MinimalRanges)
                                    .perform(&operator)
                                    .await?;
                                println!("ROW-stage pulled {label} {cardinality} {ahead}");
                                let (tally, trips) =
                                    (simulation::tally(), simulation::longest_chain());
                                let waited = tokio::time::Instant::now();
                                macro_rules! read {
                                    () => {{
                                        use dialog_query::query::Output as _;
                                        use futures_util::StreamExt as _;
                                        let concept =
                                            query(the, declared, &asked, cardinality, fields)?;
                                        match how {
                                            "concept" => client
                                                .query()
                                                .select(concept)
                                                .perform(&operator)
                                                .try_collect::<Vec<_>>()
                                                .await?
                                                .len(),
                                            "first" => client
                                                .query()
                                                .select(concept)
                                                .perform(&operator)
                                                .take(1)
                                                .try_collect::<Vec<_>>()
                                                .await?
                                                .len(),
                                            "ten" => client
                                                .query()
                                                .select(concept)
                                                .perform(&operator)
                                                .take(10)
                                                .try_collect::<Vec<_>>()
                                                .await?
                                                .len(),
                                            "rule" => {
                                                let (rule, concept) =
                                                    deduced(the, declared, &asked, cardinality)?;
                                                client
                                                    .query()
                                                    .with(rule)
                                                    .select(concept)
                                                    .perform(&operator)
                                                    .try_vec()
                                                    .await?
                                                    .len()
                                            }
                                            "subscribe" => client
                                                .subscribe(concept)
                                                .poll(&operator)
                                                .await?
                                                .map_or(0, |d| d.asserted.len()),
                                            "commit" => {
                                                let at = numbers
                                                    .iter()
                                                    .position(|n| n.0 == the)
                                                    .unwrap();
                                                client
                                                    .transaction()
                                                    .dispatch(command(&format!(
                                                        "cmd/{cardinality}{at}"
                                                    ))?)
                                                    .commit()
                                                    .publish()
                                                    .perform(&operator)
                                                    .await?;
                                                0
                                            }
                                            _ => unreachable!(),
                                        }
                                    }};
                                }
                                let done = tokio::time::timeout(
                                    std::time::Duration::from_secs(36000),
                                    async { anyhow::Ok(read!()) },
                                )
                                .await;
                                let Ok(rows) = done else {
                                    println!(
                                        "STALL,{total},{label},{cardinality},{how}/{fields},{}",
                                        if ahead { "ahead" } else { "demand" }
                                    );
                                    continue;
                                };
                                let rows = rows?;
                                println!("ROW-stage read {rows}");
                                let trips = simulation::longest_chain() - trips;
                                let waited = waited.elapsed().as_millis();
                                let (requests, _) = simulation::tally().since(&tally).total();
                                let mut warm = Vec::new();
                                for _ in 0..(if conns.is_some() {
                                    0
                                } else if how == "commit" {
                                    1
                                } else {
                                    15
                                }) {
                                    let start = std::time::Instant::now();
                                    let again = read!();
                                    warm.push(start.elapsed().as_micros());
                                    if how != "subscribe" {
                                        assert_eq!(again, rows);
                                    }
                                }
                                warm.sort();
                                let warm = warm.get(warm.len() / 2).copied().unwrap_or(0);
                                println!(
                                    "ROW,{total},{label},{cardinality},{how}/{fields},{},{},{trips},{requests},{waited},{warm}",
                                    if ahead { "ahead" } else { "demand" },
                                    rows
                                );
                            }
                        }
                    }
                }
            }
        }
    }
    std::fs::remove_dir_all(&root)?;
    Ok(())
}
