//! A concept or a view that gathers the keys of a collection has each key,
//! also those under which one entity stands.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMED: &str = "
    (concept :z/title :the app.z/title :as text)
    (concept :z/log :the app.z.log :as {text entity})
    (concept :z/tag :the app.z/tag :as text)
    (concept :z/keys :the app.z/keys :as any)";

/// `page:1` holds `e:1` under two keys, and `e:2` under one.
const HELD: &str = "
    (assert (page:1 :z/title \"p\"))
    (assert (page:1 :z/log {\"a\" e:1}))
    (assert (page:1 :z/log {\"b\" e:1}))
    (assert (page:1 :z/log {\"c\" e:2}))
    (assert (e:1 :z/tag* \"x\"))
    (assert (e:1 :z/tag* \"y\"))
    (assert (e:2 :z/tag* \"x\"))";

/// What a concept whose field `:n` is `gathers`, over the log and `more`,
/// answers for the page: at first, and with the key `b` taken out.
async fn answers(gathers: &str, more: &str) -> Result<[Vec<String>; 2]> {
    read(&format!("{{:n {gathers}}}"), more, "{:n ?n}").await
}

/// The same, of a concept with `fields`, read by `asked`.
async fn read(fields: &str, more: &str, asked: &str) -> Result<[Vec<String>; 2]> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMED).await?;
    notebook.submit(HELD).await?;
    notebook
        .submit(&format!(
            "(rule (deduce (?p :z/keys {fields})) (?p :z/title _) (?p :z/log {{?k ?m}}) {more})"
        ))
        .await?;
    let select = &format!("(select (page:1 :z/keys {asked}))");
    let first = notebook.submit(select).await?.0;
    notebook
        .submit("(retract (page:1 :z/log {\"b\" e:1}))")
        .await?;
    Ok([first, notebook.submit(select).await?.0])
}

fn row(n: &str) -> Vec<String> {
    vec![format!("(page:1 :z/keys {{:n {n}}})")]
}

/// The entity is read beside the key, and stands under two of them. Each key
/// is in the set and counted. Before, an entity gave one key, the greatest.
#[dialog_common::test]
async fn it_gathers_each_key_of_an_entity_held_under_two() -> Result<()> {
    // Alone, and with what each entry's entity says, by which a key has
    // several rows.
    for more in ["", "(?m :z/tag* ?t)"] {
        assert_eq!(
            answers("(distinct ?k)", more).await?,
            [row(r##"#{"a" "b" "c"}"##), row(r##"#{"a" "c"}"##)],
            "the keys, {more:?}"
        );
        assert_eq!(
            answers("(count ?k)", more).await?,
            [row("3"), row("2")],
            "their count, {more:?}"
        );
    }
    Ok(())
}

/// An entity gathered from the same rows is one, whatever keys hold it.
#[dialog_common::test]
async fn it_gathers_an_entity_held_under_two_keys_once() -> Result<()> {
    let both = row("#{e:1 e:2}");
    assert_eq!(answers("(distinct ?m)", "").await?, [both.clone(), both]);
    assert_eq!(answers("(count ?m)", "").await?, [row("2"), row("2")]);
    Ok(())
}

/// Each field gathers from a read of its own, and a field that gathers
/// nothing stands beside them.
#[dialog_common::test]
async fn it_gathers_keys_beside_other_fields() -> Result<()> {
    let row = |fields: &str| vec![format!("(page:1 :z/keys {fields})")];
    assert_eq!(
        read(
            "{:keys (distinct ?k) :of (distinct ?o) :tags (distinct ?t) :title ?x}",
            "(?p :z/title ?x) (?p :z/log {?j ?o}) (?p :z/log {?i ?q}) (?q :z/tag* ?t)",
            "{:keys ?k :of ?o :tags ?t :title ?x}",
        )
        .await?,
        [
            row(r##"{:keys #{"a" "b" "c"} :of #{e:1 e:2} :tags #{"x" "y"} :title "p"}"##),
            row(r##"{:keys #{"a" "c"} :of #{e:1 e:2} :tags #{"x" "y"} :title "p"}"##),
        ]
    );
    assert_eq!(
        read(
            "{:keys (count ?k) :of (count ?o)}",
            "(?p :z/log {?j ?o})",
            "{:keys ?k :of ?o}"
        )
        .await?,
        [row("{:keys 3 :of 2}"), row("{:keys 2 :of 2}")]
    );
    Ok(())
}
