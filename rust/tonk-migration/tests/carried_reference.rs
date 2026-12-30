//! Not to be merged. A reference that a move carries to a new name makes what
//! a rule concludes from it newer than what a person stored later.
//!
//! Each of the two spaces, written by tonk 0.5.1, holds 18 things with a
//! `nick` and a `model`. One rule concludes `label` from both, another `tag`
//! from `nick` alone. A person stored `label` and `tag` by hand: for `later*`
//! after the thing, for `earlier*` before it, for `same*` in one commit with
//! it. 0.5.1 reads the person's for `later*` and the rule's for `earlier*`.
//!
//! `model` names a concept: in `carried-by-hash` one that Dialog renames, in
//! `carried-by-id` one that the converter alone does.
#![cfg(not(target_arch = "wasm32"))]
#![allow(dead_code, unused_imports)]
include!("whole_helpers.in");

const BY_ID: &[u8] = include_bytes!("stores/carried-by-id.json.zst");
const BY_HASH: &[u8] = include_bytes!("stores/carried-by-hash.json.zst");

/// What is read of `of`, in the space `packed` after its move.
async fn read(packed: &[u8], alone: bool, of: &str) -> Result<Vec<String>> {
    let garden = Garden::of(packed).await?;
    let main = garden.branch("main").await?;
    if alone {
        main.migrate().perform(&garden.session).await?;
        main.refresh(&garden.session).await?;
    } else {
        garden.migrate(&main, LIBRARY).await?;
    }
    let concept = format!("(concept :read/{of} :the xyz.example.meet/{of} :as text)");
    garden.says(&main, &concept).await?;
    let select = format!("(select (?thing :read/{of} ?said))");
    garden.says(&main, &select).await
}

/// Asserts that the later one is read of each of the 12 things where one is.
async fn later_is_read(packed: &[u8], alone: bool) -> Result<()> {
    for of in ["tag", "label"] {
        let rows = read(packed, alone, of).await?;
        assert_eq!(rows.len(), 18);
        for at in 0..6 {
            for (thing, by) in [("later", "hand"), ("earlier", "rule")] {
                let row = format!(r#"(id:{thing}{at} :read/{of} "{by} {thing}{at}")"#);
                assert!(rows.contains(&row), "{row} is not in {rows:#?}");
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn it_reads_the_later_value_where_dialog_renames_nothing() -> Result<()> {
    later_is_read(BY_ID, true).await
}

#[tokio::test]
async fn it_reads_the_later_value_after_dialogs_own_move() -> Result<()> {
    later_is_read(BY_HASH, true).await
}

#[tokio::test]
async fn it_reads_the_later_value_after_the_converters_move() -> Result<()> {
    later_is_read(BY_ID, false).await?;
    later_is_read(BY_HASH, false).await
}
