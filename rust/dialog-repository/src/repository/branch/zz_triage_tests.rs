use anyhow::Result;
use dialog_corpus::{Cardinality, Fact, Instruction, Selector, Value, ValueDataType};
use dialog_peer::helpers::{test_session_with_peer, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use futures_util::{StreamExt as _, stream};
use std::collections::BTreeSet;

use crate::helpers::filesystem_session_with_peer;
use crate::{Branch, Download, RepositoryExt as _};

fn put(of: &str, is: u32, cardinality: Cardinality) -> Instruction {
    Instruction::Assert(
        Fact {
            the: "cell/n".parse().unwrap(),
            of: of.parse().unwrap(),
            is: Value::UnsignedInt(is.into()),
        },
        cardinality,
    )
}

async fn held<S: PeerSpace>(branch: &Branch, env: &Peer<S, Session>) -> Result<BTreeSet<String>> {
    Ok(branch
        .claims()
        .select(Selector::new().the("cell/n".parse()?))
        .to_owned()
        .perform(env)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|fact| fact.map(|f| format!("{}={:?}", f.of, f.is)))
        .collect::<Result<_, _>>()?)
}

/// #684
async fn race<S: PeerSpace>(env: &Peer<S, Session>, peer: &Peer<S>, name: &str) -> Result<()> {
    let (mut both, mut lost, mut refused) = (0, 0, 0);
    let mut errors = BTreeSet::new();
    let repo = peer.space(unique_name("t")).open().perform(env).await?;
    for round in 0..60 {
        let main = repo
            .branch(format!("main{round}"))
            .open()
            .perform(env)
            .await?;
        main.commit(stream::iter(vec![put("e:base", 0, Cardinality::Many)]))
            .perform(env)
            .await?;
        let a = repo.branch(format!("a{round}")).open().perform(env).await?;
        let b = repo.branch(format!("b{round}")).open().perform(env).await?;
        for (branch, of) in [(&a, "e:a"), (&b, "e:b")] {
            branch.set_upstream(&main).perform(env).await?;
            branch.pull(Download::MinimalRanges).perform(env).await?;
            branch
                .commit(stream::iter(vec![put(of, 1, Cardinality::Many)]))
                .perform(env)
                .await?;
        }
        let (x, y) = futures_util::join!(a.push().perform(env), b.push().perform(env));
        for error in [x.as_ref().err(), y.as_ref().err()].into_iter().flatten() {
            errors.insert(format!("{error:?}").chars().take(60).collect::<String>());
        }
        if x.is_ok() && y.is_ok() {
            both += 1;
        } else {
            refused += 1;
        }
        let main = repo
            .branch(format!("main{round}"))
            .open()
            .perform(env)
            .await?;
        let rows = held(&main, env).await?;
        let holds = |of: &str| rows.iter().any(|row| row.starts_with(of));
        if (x.is_ok() && !holds("e:a")) || (y.is_ok() && !holds("e:b")) {
            lost += 1;
        }
    }
    println!("#684 {name}: both ok {both}, one refused {refused}, lost {lost}, {errors:?}");
    Ok(())
}

#[tokio::test]
async fn t684_volatile() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    race(&env, &peer, "volatile").await
}

#[tokio::test]
async fn t684_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (env, peer) = filesystem_session_with_peer(root.path()).await?;
    race(&env, &peer, "filesystem").await
}

/// #759, at the level of claims
#[tokio::test]
async fn t759() -> Result<()> {
    for (first, second, third) in [(5, 7, 3), (7, 5, 3), (5, 7, 6)] {
        let (env, peer) = test_session_with_peer().await;
        let repo = peer.space(unique_name("t")).open().perform(&env).await?;
        let a = repo.branch("a").open().perform(&env).await?;
        let b = repo.branch("b").open().perform(&env).await?;
        for (branch, n) in [(&a, first), (&b, second)] {
            branch
                .commit(stream::iter(vec![put("e:1", n, Cardinality::One)]))
                .perform(&env)
                .await?;
        }
        a.pull(Download::MinimalRanges)
            .from(&b)
            .perform(&env)
            .await?;
        println!("#759 merged {first},{second}: {:?}", held(&a, &env).await?);
        a.commit(stream::iter(vec![put("e:1", third, Cardinality::One)]))
            .perform(&env)
            .await?;
        println!("#759 then wrote {third}: {:?}", held(&a, &env).await?);
    }
    Ok(())
}

/// #824
#[tokio::test]
async fn t824() -> Result<()> {
    let symbol = Value::Symbol("xyz.todo/open".parse()?);
    let mut bytes = symbol.to_bytes();
    println!("#824 length {}", bytes.len());
    *bytes.last_mut().unwrap() = 2;
    let read = Value::try_from((ValueDataType::Symbol, bytes.clone()));
    println!("#824 tail byte changed: {read:?}");
    if let Ok(read) = read {
        println!(
            "#824 equal {} bytes equal {}",
            read == symbol,
            read.to_bytes() == bytes
        );
    }
    Ok(())
}

/// #824: a peer's claim of a symbol whose bytes go on after its name.
#[tokio::test]
async fn t824_stored() -> Result<()> {
    use super::undecodable_tests::{ITEM, claim, next_version, undecodable};
    use dialog_corpus::State;
    let (env, peer) = test_session_with_peer().await;
    let repo = peer.space(unique_name("t")).open().perform(&env).await?;
    let branch = repo.branch("main").open().perform(&env).await?;
    let name = b"xyz.todo/open";
    let fact = claim("cell/n", Value::Symbol("xyz.todo/open".parse()?))?;
    let assert = || Instruction::Assert(fact.clone(), Cardinality::Many);
    branch
        .commit(stream::iter(vec![put("e:base", 0, Cardinality::Many)]))
        .perform(&env)
        .await?;
    let version = next_version(&branch)?;
    let _ = name;
    let text = claim("cell/n", Value::String("xyz.todo/open\0more".into()))?;
    let symbol = u8::from(ValueDataType::Symbol);
    let odd = undecodable(&text, b"\x03xyz", &[symbol, b'x', b'y', b'z'], &version)?;
    for (key, state) in &odd {
        let State::Added(datum) = state else { continue };
        println!(
            "#824 stored key reads as {:?}",
            Fact::from_key_datum_with_value(key, datum, None).map(|f| f == fact)
        );
    }
    branch
        .commit(stream::iter(vec![]))
        .with_entries(odd)
        .perform(&env)
        .await?;
    let all = async |when: &str| -> Result<()> {
        let rows = branch
            .claims()
            .select(Selector::new().the("cell/n".parse()?))
            .to_owned()
            .perform(&env)
            .await?
            .collect::<Vec<_>>()
            .await;
        let rows: Vec<String> = rows
            .into_iter()
            .map(|row| {
                row.map(|f| {
                    format!(
                        "{} {}",
                        f.of,
                        match f.is {
                            Value::Symbol(s) => s.to_string(),
                            other => format!("{other:?}"),
                        }
                    )
                })
            })
            .collect::<Result<_, _>>()?;
        println!("#824 {when}: {rows:?}");
        Ok(())
    };
    all("the peer's alone").await?;
    branch
        .commit(stream::iter(vec![assert()]))
        .perform(&env)
        .await?;
    all("asserted here too").await?;
    branch
        .commit(stream::iter(vec![Instruction::Retract(fact.clone())]))
        .perform(&env)
        .await?;
    all("retracted here").await?;
    let _ = ITEM;
    Ok(())
}
