//! An effect that lacks a value for one document fires for every other, and
//! holds back that one alone (#2157).

use super::behind::commit_without;
use super::*;

/// The branch `name`, whose `memory:other` holds `large` as the title of
/// `doc:9`, with an effect on `cmd/done` and titles for the documents 1 to 4.
async fn titled<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    name: &str,
    minted: &Revision,
) -> Result<Branch> {
    let branch = repo.branch(name).open().perform(operator).await?;
    declare(&branch, operator).await?;
    let other = LayerDeclaration::new(OTHER.parse()?, LayerType::Branch);
    alone!(branch, operator, other);
    stacked!(branch, operator, effect(None, None)?);
    for of in ["doc:1", "doc:2", "doc:3", "doc:4"] {
        stacked!(branch, operator, write(PRIMARY, "doc/title", of, "a")?);
    }
    point_at(&branch, operator, OTHER, minted).await?;
    stacked!(branch, operator, note("doc:50")?);
    assert_eq!(fired(&branch, operator).await?, NONE, "{name}");
    Ok(branch)
}

/// The documents the effect fired for, each as often as it did.
async fn documents<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
) -> Result<Vec<String>> {
    HeldCaches::of(operator).clear();
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let rows = seen(&stack, operator, None).await?;
    let of = |row: &String| row.split(' ').next().unwrap_or_default().to_string();
    Ok(rows.iter().map(of).collect())
}

/// One document's large value is held by no store. The others that wake the
/// effect, in the same save and in later ones, fire with the save that wakes
/// them. The one fires once its value is there, and never where its fact was
/// taken back before.
async fn one_lacks_its_value<S: PeerSpace>(
    operator: Peer<S, Session>,
    peer: Peer<S>,
) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let large = "z".repeat(40_000);
    let rows = write(PRIMARY, "doc/title", "doc:9", &large)?;
    let minted = mint_apart(&repo, &operator, "rows", rows).await?;
    let away = [(Blake3Hash::hash(large.as_bytes()), Fault::Absent)];
    for taken_back in [false, true] {
        let name = if taken_back { "taken back" } else { "comes" };
        let branch = titled(&repo, &operator, name, &minted).await?;
        let mut fires = Vec::new();

        let woken = done(&["doc:1", "doc:2", "doc:9"])?;
        commit_without(&repo, &operator, name, &away, woken).await?;
        fires.push(("the same save", documents(&branch, &operator).await?));
        commit_without(&repo, &operator, name, &away, done(&["doc:3"])?).await?;
        fires.push(("a later save", documents(&branch, &operator).await?));
        if taken_back {
            let mut taken = Changes::new();
            let done = Value::String("a".into());
            taken.dissociate("cmd/done".parse()?, "doc:9".parse()?, done);
            commit_without(&repo, &operator, name, &away, taken).await?;
        }
        commit_without(&repo, &operator, name, &away, done(&["doc:4"])?).await?;
        fires.push(("the last save", documents(&branch, &operator).await?));
        for at in 0..2 {
            stacked!(branch, &operator, note(&format!("doc:6{at}"))?);
        }
        fires.push(("once it is there", documents(&branch, &operator).await?));

        let last = if taken_back { None } else { Some("doc:9") };
        let all = ["doc:1", "doc:2", "doc:3", "doc:4"];
        let expected = [
            ("the same save", all[..2].to_vec()),
            ("a later save", all[..3].to_vec()),
            ("the last save", all.to_vec()),
            ("once it is there", all.into_iter().chain(last).collect()),
        ]
        .map(|(when, of)| (when, of.into_iter().map(String::from).collect::<Vec<_>>()));
        assert_eq!(fires, expected, "{name}");
    }
    Ok(())
}

on_both_providers! {
    one_lacks_its_value:
        it_fires_for_every_document_but_the_one_whose_value_no_store_holds_on_a_volatile_replica,
        it_fires_for_every_document_but_the_one_whose_value_no_store_holds_on_a_filesystem_replica;
}
