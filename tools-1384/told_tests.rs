use std::collections::BTreeSet;
use anyhow::Result;
use dialog_corpus::history::{History as _, REVISION_ATTRIBUTE};
use dialog_corpus::{Entity, Fact, Instruction, Selector, Value};
use dialog_peer::helpers::test_session_with_peer;
use futures_util::{StreamExt, stream};
use crate::helpers::test_repo;

/// How many revisions have a record by the new name alone, by either, and how many there are.
async fn count(branch: &crate::Branch, env: &(impl crate::registry::RegistryEnv)) -> Result<(usize, usize, usize)> {
    let history = branch.history(env);
    let (mut next, mut seen, mut new, mut both) = (vec![branch.revision().unwrap().version()], BTreeSet::new(), 0, 0);
    while let Some(version) = next.pop() {
        if !seen.insert(version) { continue; }
        let mut found = [false; 2];
        for (at, name) in [version.entity(), version.legacy_entity()].into_iter().enumerate() {
            let name: Entity = name;
            let rows: Vec<_> = branch.claims().select(Selector::new().the(REVISION_ATTRIBUTE.parse()?).of(name)).perform(env).await?.collect().await;
            found[at] = !rows.is_empty();
        }
        new += found[0] as usize; both += (found[0] || found[1]) as usize;
        if let Some(record) = history.revision_record(&version).await? { next.extend(record.parents); }
    }
    Ok((new, both, seen.len()))
}

#[tokio::test]
async fn told_of_an_older_space() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let write = |n: usize| stream::iter(vec![Instruction::Assert(Fact { the: "x/n".parse().unwrap(), of: format!("id:{n}").parse().unwrap(), is: Value::String(n.to_string()), cause: None }, dialog_corpus::Pick::Last)]);
    let older = super::legacy::write();
    for n in 0..12 { branch.commit(write(n)).perform(&operator).await?; }
    println!("TOLD all older: {:?}", count(&branch, &operator).await?);
    drop(older);
    for n in 12..20 { branch.commit(write(n)).perform(&operator).await?; }
    println!("TOLD older then newer: {:?}", count(&branch, &operator).await?);
    Ok(())
}
