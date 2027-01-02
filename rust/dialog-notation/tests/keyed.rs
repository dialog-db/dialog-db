//! A keyed collection's key (the maintainer, 2026-12-01: "OK I love it
//! lets do it and call it a decision";
//! `design/macros/design-row-identity.md`). A collection is a claim
//! typed `{position entity}` or `{text text}`, and each of its facts is
//! one entry, `{key value}`: written with its key, read back by a key
//! variable or a key constant, retracted at its key. A concept reading
//! two collections at one key variable reads them at that key, never
//! crossed; a fact with no key is one value of the entity, beside each
//! of its rows.
//!
//! A key is a name: text, `"N1"` or `"tui"`, or, in a positional
//! collection, a position. A label, `:N1`, is an entity value, and a
//! label where a position goes is refused naming it, never read as a
//! name.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{ApplyError, Error};
use dialog_repository::{CommitError, Download};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The report of a document.
async fn report(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    Ok(notebook.submit(text).await?.0)
}

/// What a document is refused with.
async fn refused(notebook: &mut Notebook, text: &str) -> Error {
    match notebook.submit(text).await {
        Ok(answered) => panic!("{text} is answered: {answered:?}"),
        Err(error) => match error.downcast::<Error>() {
            Ok(error) => error,
            Err(error) => panic!("{text} fails with no notation error: {error:#}"),
        },
    }
}

/// A notebook's blocks, keyed by position.
const BLOCKS: &str = r#"
    (concept :nb/block :the xyz.nb :as {position entity})
"#;

async fn blocks() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(BLOCKS).await?;
    notebook
        .submit(
            r#"(assert (nb:1 :nb/block* {"N1" block:a}))
               (assert (nb:1 :nb/block* {"N2" block:b}))"#,
        )
        .await?;
    Ok(notebook)
}

/// The key is part of the entry: written with it, read back with it, by
/// a key variable and by a key constant.
#[dialog_common::test]
async fn it_writes_and_reads_a_collection_by_its_key_field() -> Result<()> {
    let mut notebook = blocks().await?;
    assert_eq!(
        report(&mut notebook, "(select (nb:1 :nb/block* {?k ?b}))").await?,
        vec![
            r#"(nb:1 :nb/block* {"N1" block:a})"#,
            r#"(nb:1 :nb/block* {"N2" block:b})"#
        ]
    );
    assert_eq!(
        report(&mut notebook, r#"(select (nb:1 :nb/block* {"N2" ?b}))"#).await?,
        vec![r#"(nb:1 :nb/block* {"N2" block:b})"#]
    );
    Ok(())
}

/// A retract takes back the entry at its key, and only that one.
#[dialog_common::test]
async fn it_retracts_the_entry_at_its_key() -> Result<()> {
    let mut notebook = blocks().await?;
    notebook
        .submit(r#"(retract (nb:1 :nb/block* {"N1" block:a}))"#)
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (nb:1 :nb/block* {?k ?b}))").await?,
        vec![r#"(nb:1 :nb/block* {"N2" block:b})"#]
    );
    Ok(())
}

/// An assert that does not give the key is refused, naming where the
/// entry stands, and writes nothing.
#[dialog_common::test]
async fn it_refuses_an_assert_without_the_key() -> Result<()> {
    let mut notebook = blocks().await?;
    let error = refused(&mut notebook, "(assert (nb:1 :nb/block* block:c))").await;
    assert!(
        matches!(&error, Error::Refused(why)
            if why.contains("block:c where a keyed collection's entry, `{key value}`, stands")),
        "{error:?}"
    );
    assert_eq!(
        report(&mut notebook, "(select (nb:1 :nb/block* {?k ?b}))")
            .await?
            .len(),
        2,
        "nothing was written"
    );
    Ok(())
}

/// A label is an entity value, not a position: where a position goes it
/// is refused naming it, in a write and in a read, and nothing is
/// written.
#[dialog_common::test]
async fn it_refuses_a_keyword_where_a_key_goes() -> Result<()> {
    let mut notebook = blocks().await?;
    let written = refused(&mut notebook, "(assert (nb:1 :nb/block* {:N3 block:c}))").await;
    assert!(
        matches!(&written, Error::Unpositioned(_, key) if key == "N3"),
        "{written:?}"
    );
    let read = refused(&mut notebook, "(select (nb:1 :nb/block* {:N1 ?b}))").await;
    assert!(
        matches!(&read, Error::Unpositioned(_, key) if key == "N1"),
        "{read:?}"
    );
    assert_eq!(
        report(&mut notebook, "(select (nb:1 :nb/block* {?k ?b}))")
            .await?
            .len(),
        2,
        "nothing was written"
    );
    Ok(())
}

/// A panel's markup and title, each a collection keyed by the variant.
const PANELS: &str = r#"
    (concept :panel/markup :the xyz.panel.markup :as {text text})
    (concept :panel/title :the xyz.panel.title :as {text text})
    (concept :panel/owner :the xyz.panel/owner :as text)
"#;

/// Two collections read by one concept at one key share it: a row is
/// one (entity, key), and its two fields are read at that key, never
/// crossed: the key given reads that key's markup and title alone.
#[dialog_common::test]
async fn it_joins_keyed_lines_that_share_a_key_without_crossing() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            r#"{PANELS}
               (concept :panel/variant :the xyz.panel/variant :as {{:markup text :title text :variant text}})
               (rule (deduce (?i :panel/variant* {{:variant ?d :markup ?m :title ?t}}))
                 (?i :panel/markup {{?d ?m}})
                 (?i :panel/title {{?d ?t}}))
               (assert (p:1 :panel/markup {{"tui" "[T]"}} :panel/title {{"tui" "Terminal"}}))
               (assert (p:1 :panel/markup {{"gui" "<G>"}} :panel/title {{"gui" "Browser"}}))"#
        ))
        .await?;
    assert_eq!(
        report(
            &mut notebook,
            r#"(select (p:1 :panel/variant* {:variant "tui" :markup ?m :title ?t}))"#
        )
        .await?,
        vec![r#"(p:1 :panel/variant* {:markup "[T]" :title "Terminal" :variant "tui"})"#]
    );
    assert_eq!(
        report(&mut notebook, "(select (p:1 :panel/variant* ?v))").await?,
        vec![
            r#"(p:1 :panel/variant* {:markup "<G>" :title "Browser" :variant "gui"})"#,
            r#"(p:1 :panel/variant* {:markup "[T]" :title "Terminal" :variant "tui"})"#,
        ]
    );
    Ok(())
}

/// A fact with no key is one value of the entity, beside each of its
/// rows.
#[dialog_common::test]
async fn it_repeats_an_unkeyed_line_beside_each_keyed_row() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            r#"{PANELS}
               (concept :panel/owned :the xyz.panel/owned :as {{:markup text :owner text :variant text}})
               (rule (deduce (?i :panel/owned* {{:variant ?d :markup ?m :owner ?o}}))
                 (?i :panel/markup {{?d ?m}})
                 (?i :panel/owner ?o))
               (assert (o:1 :panel/markup {{"tui" "[T]"}} :panel/owner "Ann"))
               (assert (o:1 :panel/markup {{"gui" "<G>"}}))"#
        ))
        .await?;
    for variant in ["gui", "tui"] {
        let markup = if variant == "gui" { "<G>" } else { "[T]" };
        assert_eq!(
            report(
                &mut notebook,
                &format!(
                    r#"(select (o:1 :panel/owned* {{:variant "{variant}" :markup ?m :owner ?o}}))"#
                )
            )
            .await?,
            vec![format!(
                r#"(o:1 :panel/owned* {{:markup "{markup}" :owner "Ann" :variant "{variant}"}})"#
            )]
        );
    }
    Ok(())
}

/// A thing's name and note, and its display, a collection keyed by the
/// variant, that two rules conclude into.
const DISPLAY: &str = r#"
    (concept :thing/name :the xyz.thing/name :as text)
    (concept :thing/note :the xyz.thing/note :as text)
    (concept :display/markup :the xyz.display :as {text text})
    (assert (thing:a :thing/name "A"))
    (assert (thing:a :thing/note "note A"))
    (rule (deduce (?i :display/markup {"tui" ?m})) (?i :thing/name ?m))
    (rule (deduce (?i :display/markup {"gui" ?m})) (?i :thing/note ?m))
"#;

/// Two rules for one entity, told apart by the key: a key constant reads
/// one rule's entry, a key variable both, never crossed.
#[dialog_common::test]
async fn it_tells_two_rules_for_one_entity_apart_by_their_key() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(DISPLAY).await?;
    assert_eq!(
        report(
            &mut notebook,
            r#"(select (thing:a :display/markup {"tui" ?m}))"#
        )
        .await?,
        vec![r#"(thing:a :display/markup {"tui" "A"})"#]
    );
    assert_eq!(
        report(&mut notebook, "(select (thing:a :display/markup {?d ?m}))").await?,
        vec![
            r#"(thing:a :display/markup {"gui" "note A"})"#,
            r#"(thing:a :display/markup {"tui" "A"})"#,
        ]
    );
    Ok(())
}

/// A concept reading the blocks, through a claim of their positions,
/// threads the key: a read giving `:key` reads the block at that key,
/// one leaving it free every block with its key.
const CARDS: &str = r#"
    (concept :nb/card :the xyz.nb/card :as {:block entity :key any})
    (rule (deduce (?n :nb/card* {:key ?k :block ?b}))
      (?n :nb/block* {?k ?b}))
"#;

/// A concept threads the key: the asker's `:key`, given, is the key the
/// read it makes reads at.
#[dialog_common::test]
async fn it_threads_a_key_through_a_concept() -> Result<()> {
    let mut notebook = blocks().await?;
    notebook.submit(CARDS).await?;
    assert_eq!(
        report(
            &mut notebook,
            r#"(select (nb:1 :nb/card* {:key "N1" :block ?b}))"#
        )
        .await?,
        vec![r#"(nb:1 :nb/card* {:block block:a :key "N1"})"#]
    );
    assert_eq!(
        report(&mut notebook, "(select (nb:1 :nb/card* ?c))").await?,
        vec![
            r#"(nb:1 :nb/card* {:block block:a :key "N1"})"#,
            r#"(nb:1 :nb/card* {:block block:b :key "N2"})"#,
        ]
    );
    Ok(())
}

/// A label given for a key by an ask of a concept no claim declares
/// answers nothing: `:N1` is an entity value and the keys are names, but
/// another definition may bind entities there (#1295).
#[dialog_common::test]
async fn it_answers_nothing_for_a_keyword_an_ask_gives_for_a_key() -> Result<()> {
    let mut notebook = blocks().await?;
    notebook.submit(CARDS).await?;
    for (key, found) in [(":N1", 0), (r#""N1""#, 1)] {
        let select = format!("(select (nb:1 :nb/card* {{:key {key} :block ?b}}))");
        assert_eq!(report(&mut notebook, &select).await?.len(), found, "{key}");
    }
    Ok(())
}

/// The entries `{?k ?b}` spread in the order of their keys, each a
/// record of its key and its block, as the notebook's outline reads its
/// blocks; a notebook with none spreads nothing.
#[dialog_common::test]
async fn it_spreads_entries_in_the_order_of_their_keys() -> Result<()> {
    let mut notebook = blocks().await?;
    notebook
        .submit(
            r#"(concept :nb/title :the xyz.nb/title :as text)
               (assert (nb:1 :nb/title "Field notes"))
               (assert (nb:2 :nb/title "Untitled"))
               (concept :nb/outline :the xyz.nb/outline :as {:blocks any :title text})
               (rule (deduce (?n :nb/outline {:title ?t :blocks (list {:key ?k :block ?b} :by ?k)}))
                 (?n :nb/title ?t)
                 (?n :nb/block* {?k ?b}))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?n :nb/outline ?o))").await?,
        vec![
            r#"(nb:1 :nb/outline {:blocks [{:block block:a :key "N1"} {:block block:b :key "N2"}] :title "Field notes"})"#,
            r#"(nb:2 :nb/outline {:blocks [] :title "Untitled"})"#,
        ]
    );
    Ok(())
}

/// Items listed by an integer index, and the collection their index is
/// meant to key: a rule taking that index for a key concludes from a
/// value whose type is known when the rule is defined.
const INDEXED: &str = r#"
    (concept :list/at :the xyz.list.index/at :as integer)
    (concept :list/member :the xyz.list.index/item :as entity)
    (concept :list/item :the xyz.list.item :as {text entity})
    (assert (list:x :list/at 7 :list/member item:a))
"#;

/// An integer where a key goes is refused in an assert, and in a rule
/// that concludes one, deduced or asserted on commit: the key's type is
/// known from the claim the rule reads, so it is refused when the rule
/// is defined, naming the key's variable, and nothing is installed.
#[dialog_common::test]
async fn it_refuses_a_rule_concluding_an_integer_key() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(INDEXED).await?;
    let written = refused(&mut notebook, "(assert (list:x :list/item {7 item:a}))").await;
    assert!(
        matches!(&written, Error::Refused(why) if why.contains("keys an entry by 7")),
        "{written:?}"
    );
    for rule in [
        "(rule (deduce (?l :list/item {?at ?i})) (?l :list/at ?at) (?l :list/member ?i))",
        "(induce {:when   #{(?l :list/at ?at)
                            (?l :list/member ?i)}
                  :assert #{(?l :list/item {?at ?i})}})",
    ] {
        let error = refused(&mut notebook, rule).await;
        assert!(
            matches!(&error, Error::Mistyped(mistyped)
                if mistyped.variable == "?at" && mistyped.bound == "integer"),
            "{rule}: {error:?}"
        );
    }
    assert_eq!(
        report(&mut notebook, "(select (list:x :list/item {?k ?i}))").await?,
        Vec::<String>::new(),
        "no rule was installed and nothing was written"
    );
    Ok(())
}

/// A concept reading two collections at two key variables reads every
/// pair of their entries, one row each.
#[dialog_common::test]
async fn it_reads_every_pair_of_entries_of_two_collections_at_two_keys() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept :two/source :the xyz.two.source :as {text text})
               (concept :two/block :the xyz.two.block :as {position entity})
               (concept :two/pair :the xyz.two/pair
                 :as {:name text :source text :at text :block entity})
               (rule (deduce (?e :two/pair* {:name ?n :source ?s :at ?p :block ?b}))
                 (?e :two/source {?n ?s})
                 (?e :two/block* {?p ?b}))
               (assert (e:1 :two/source {"a" "x"}))
               (assert (e:1 :two/source {"b" "y"}))
               (assert (e:1 :two/block* {"N1" block:a}))
               (assert (e:1 :two/block* {"N2" block:b}))"#,
        )
        .await?;
    let rows = report(&mut notebook, "(select (?e :two/pair* {:name ?n :at ?p}))").await?;
    assert_eq!(rows.len(), 4, "{rows:?}");
    for (name, at) in [("a", "N1"), ("a", "N2"), ("b", "N1"), ("b", "N2")] {
        assert!(
            rows.iter()
                .any(|row| row.contains(&format!(":name \"{name}\""))
                    && row.contains(&format!(":at \"{at}\""))),
            "{name} {at}: {rows:?}"
        );
    }
    Ok(())
}

/// Listings by position and by text, a value of any type to key by, and
/// the reports of what a commit set aside.
const LISTS: &str = "(concept :l/at :the xyz.l.at :as {position entity})
    (concept :l/named :the xyz.l.named :as {text entity})
    (concept :l/seen :the xyz.l/seen :as entity)
    (concept :r/key :the xyz.r/key :as any)
    (concept :e/add :the xyz.e/add :as {:item entity})
    (concept :rule/aside :the dialog.rule/set-aside :as text)";

/// Whether `error` refuses `key` as one a listing cannot hold: by
/// position [`Error::Unpositioned`], by text the refusal a write of the
/// entry meets.
fn unusable(error: &Error, key: &str) -> bool {
    match error {
        Error::Unpositioned(_, said) => said == &format!("{key:?}"),
        Error::Refused(said) => {
            said.contains("the key") && said.contains(&format!("key {key:?} is not a valid"))
        }
        _ => false,
    }
}

/// An `induce` whose own text shows that its key is one the listing
/// cannot hold is refused at the check, as an `assert` of the entry is:
/// every match of it would be set aside. Written in place or tied by
/// `=`, either way round and through another variable, asserted or
/// retracted, by an `induce` and by an effect. Nothing of the document is
/// written.
#[dialog_common::test]
async fn it_refuses_an_induce_keyed_by_a_constant_its_listing_cannot_hold() -> Result<()> {
    for (listing, key) in [(":l/at*", "zz"), (":l/at*", ""), (":l/named*", "a b")] {
        for (written, tie) in [
            (format!("{key:?}"), String::new()),
            ("?k".to_string(), format!("(?k = {key:?})")),
            ("?k".to_string(), format!("({key:?} = ?k)")),
            ("?k".to_string(), format!("(?k = ?j) (?j = {key:?})")),
            ("?k".to_string(), format!("(?t :r/key ?k) (?k = {key:?})")),
        ] {
            for write in ["assert", "retract"] {
                for rule in [
                    format!(
                        "(induce {{:when #{{(_ :e/add! {{:item ?t}}) {tie}}}
                                   :{write} #{{(l:1 {listing} {{{written} ?t}})}}}})"
                    ),
                    format!(
                        "(rule (_ :e/add! {{:item ?t}}) @name :app.l/file
                           {tie} ({write} (l:1 {listing} {{{written} ?t}})))"
                    ),
                ] {
                    let mut notebook = Notebook::open().await?;
                    notebook.submit(LISTS).await?;
                    let text = format!("(assert (t:9 :r/key \"kept\")) {rule}");
                    let error = refused(&mut notebook, &text).await;
                    assert!(unusable(&error, key), "{text}: {error:?}");
                    assert_eq!(
                        report(&mut notebook, "(select (?t :r/key ?k))").await?,
                        Vec::<String>::new(),
                        "{text}: nothing is written"
                    );
                }
            }
        }
    }
    Ok(())
}

/// A key tied to two constants is no value, in whatever order it is tied to
/// them, whether or not the listing could hold either.
#[dialog_common::test]
async fn it_refuses_a_key_tied_to_two_constants_in_every_order() -> Result<()> {
    let refusal = async |ties: &[&str]| -> Result<String> {
        let mut notebook = Notebook::open().await?;
        notebook.submit(LISTS).await?;
        let text = format!(
            "(induce {{:when #{{(_ :e/add! {{:item ?t}}) {}}} :assert #{{(l:1 :l/at* {{?k ?t}})}}}})",
            ties.join(" ")
        );
        let error = refused(&mut notebook, &text).await;
        assert!(
            matches!(&error, Error::Refused(why) if why.contains("?k is tied to both")),
            "{text}: {error:?}"
        );
        Ok(error.to_string())
    };
    for (one, other) in [("N1", "zz"), ("zz", "yy")] {
        let (one, other) = (format!("(?k = {one:?})"), format!("(?k = {other:?})"));
        assert_eq!(
            refusal(&[&one, &other]).await?,
            refusal(&[&other, &one]).await?
        );
    }
    Ok(())
}

/// Of several constants the text gives a key, one the listing cannot hold
/// refuses the rule, and the first by its text is named, whatever order the
/// premises are in; a fallback is one of them. The refusal says the write,
/// where it is written.
#[dialog_common::test]
async fn it_names_the_same_unusable_key_in_every_order() -> Result<()> {
    let coalesced = r#"({:source ?u :fallback "zz"} coalesce ?k)"#;
    let through = r#"({:source ?u :fallback ?f} coalesce ?k)"#;
    for (listing, key, ties) in [
        (":l/at*", "zz", vec![r#"(?k = "zz")"#]),
        (":l/named*", "a b", vec![r#"(?j = "a b")"#, "(?k = ?j)"]),
        (":l/at*", "zz", vec!["(?t :r/key (option ?u))", coalesced]),
        (
            ":l/at*",
            "zz",
            vec!["(?t :r/key (option ?u))", through, r#"(?f = "zz")"#],
        ),
    ] {
        for turned in [false, true] {
            let mut ties = ties.clone();
            if turned {
                ties.reverse();
            }
            for write in ["assert", "retract"] {
                let text = format!(
                    "(concept :r/other :the xyz.r/other :as text)\n(induce {{:when #{{(_ :e/add! {{:item ?t}}) {}}} :{write} #{{(l:1 {listing} {{?k ?t}})}}}})",
                    ties.join(" ")
                );
                let mut notebook = Notebook::open().await?;
                notebook.submit(LISTS).await?;
                let error = notebook.submit(&text).await.expect_err(&text);
                let said = format!("{error:#}");
                assert!(said.contains("line 2"), "{text}: {said}");
                let error = error.downcast::<Error>()?;
                assert!(unusable(&error, key), "{text}: {error:?}");
                if let Error::Unpositioned(write, _) = &error {
                    // A key tied to a constant is the constant.
                    let tied = !text.contains("coalesce");
                    let key = if tied {
                        format!("{key:?}")
                    } else {
                        "?k".into()
                    };
                    assert_eq!(write, &format!("(l:1 {listing} {{{key} ?t}})"));
                }
            }
        }
    }
    Ok(())
}

/// A key tied to a constant beside a `coalesce` that gives it is that
/// constant, and the `coalesce` is what must come to it: its fallback is no
/// key, and where it falls back nothing is written.
#[dialog_common::test]
async fn it_writes_the_constant_a_coalesced_key_is_tied_to() -> Result<()> {
    let coalesced = r#"({:source ?u :fallback "zz"} coalesce ?k)"#;
    let premises = [r#"(?k = "N1")"#, "(?t :r/key (option ?u))", coalesced];
    let forward = premises.join(" ");
    let backward = premises.iter().rev().copied().collect::<Vec<_>>().join(" ");
    for ties in [forward, backward] {
        for rule in [
            format!(
                "(induce {{:when #{{(_ :e/add! {{:item ?t}}) {ties}}} :assert #{{(l:1 :l/at* {{?k ?t}})}}}})"
            ),
            format!("(rule (_ :e/add! {{:item ?t}}) {ties} (assert (l:1 :l/at* {{?k ?t}})))"),
        ] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(LISTS).await?;
            notebook
                .submit(r#"(assert (t:1 :r/key "N1")) (assert (t:2 :r/key "N2"))"#)
                .await?;
            notebook.submit(&rule).await?;
            for item in ["t:1", "t:2", "t:3"] {
                notebook
                    .submit(&format!("(assert (e:1 :e/add! {{:item {item}}}))"))
                    .await?;
            }
            let written = notebook.submitted("(select (l:1 :l/at* {?k ?t}))").await?.0;
            assert_eq!(written, [r#"(l:1 :l/at* {"N1" t:1})"#], "{rule}");
        }
    }
    Ok(())
}

/// A source or a fallback that is no term is refused as that, and is not
/// taken for a key.
#[dialog_common::test]
async fn it_refuses_a_key_a_coalesce_cannot_give_for_what_it_is() -> Result<()> {
    for (listing, key) in [(":l/at*", "N1"), (":l/named*", "a")] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(LISTS).await?;
        let rule = format!(
            "(induce {{:when #{{(_ :e/add! {{:item ?t}}) (?t :r/key (option ?u))
                              ({{:source (text ?u) :fallback {key:?}}} coalesce ?k)}}
                       :assert #{{(l:1 {listing} {{?k ?t}})}}}})"
        );
        let error = notebook.submit(&rule).await.expect_err(&rule);
        assert!(
            format!("{error:#}").contains("(text ?u) is not a term"),
            "{rule}: {error:#}"
        );
    }
    Ok(())
}

/// A constant key the listing holds is taken and written, however it is
/// tied: the refusal is of the keys no write can use.
#[dialog_common::test]
async fn it_writes_an_induce_keyed_by_a_constant_its_listing_holds() -> Result<()> {
    for (listing, key) in [(":l/at*", "N1"), (":l/named*", "a")] {
        for (written, tie) in [
            (format!("{key:?}"), String::new()),
            ("?k".to_string(), format!("(?k = {key:?})")),
            ("?k".to_string(), format!("(?k = ?j) (?j = {key:?})")),
            (
                "?k".to_string(),
                format!("(?t :r/key (option ?u)) ({{:source ?u :fallback {key:?}}} coalesce ?k)"),
            ),
        ] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(LISTS).await?;
            notebook
                .submit(&format!(
                    "(induce {{:when #{{(_ :e/add! {{:item ?t}}) {tie}}}
                               :assert #{{(l:1 {listing} {{{written} ?t}})}}}})"
                ))
                .await?;
            notebook
                .submit("(assert (e:1 :e/add! {:item t:1}))")
                .await?;
            assert_eq!(
                report(
                    &mut notebook,
                    &format!("(select (l:1 {listing} {{?k ?t}}))")
                )
                .await?,
                [format!("(l:1 {listing} {{{key:?} t:1}})")],
                "{written} {tie}"
            );
        }
    }
    Ok(())
}

/// A key only the data gives is judged as the rule fires: a match whose
/// text the listing cannot hold is set aside whole and reported in
/// `:session`, naming the key, the commit lands, and the rule's other
/// match is written. Whatever carries the text to the key.
#[dialog_common::test]
async fn it_reports_a_match_keyed_by_a_text_its_listing_cannot_hold() -> Result<()> {
    for (listing, bad, good) in [(":l/at*", "zz", "N1"), (":l/named*", "a b", "a")] {
        for read in [
            "(?t :r/key ?k)",
            "(?t :r/derived* ?k)",
            "(?t :r/keyed {:k ?k})",
            "(?t :r/key ?m) ({:first ?m :second \"\"} text-concatenate ?k)",
        ] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(LISTS).await?;
            notebook
                .submit(&format!(
                    "(concept :r/derived :the xyz.r/derived :as any)
                     (rule (deduce (?t :r/derived* ?k)) (?t :r/key ?k))
                     (concept :r/keyed :the xyz.r/keyed :as {{:k any}})
                     (rule (deduce (?t :r/keyed {{:k ?k}})) (?t :r/key ?k))
                     (assert (t:1 :r/key {bad:?}))
                     (assert (t:2 :r/key {good:?}))
                     (induce {{:when #{{(_ :e/add! {{:item ?t}}) {read}}}
                               :assert #{{(l:1 {listing} {{?k ?t}}) (l:1 :l/seen* ?t)}}}})"
                ))
                .await?;
            notebook
                .submit("(assert (e:1 :e/add! {:item t:1})) (assert (e:2 :e/add! {:item t:2}))")
                .await?;
            assert_eq!(
                report(
                    &mut notebook,
                    &format!("(select (l:1 {listing} {{?k ?t}}))")
                )
                .await?,
                [format!("(l:1 {listing} {{{good:?} t:2}})")],
                "{read}"
            );
            assert_eq!(
                report(&mut notebook, "(select (l:1 :l/seen* ?t))").await?,
                ["(l:1 :l/seen* t:2)"],
                "{read}: a match is written whole or not at all"
            );
            let aside = report(
                &mut notebook,
                "(select (?r :rule/aside* ?why :in :session))",
            )
            .await?;
            assert_eq!(aside.len(), 1, "{read}: {aside:?}");
            assert!(
                aside[0].contains(bad) && aside[0].contains("a key its collection cannot hold"),
                "{read}: {aside:?}"
            );
        }
    }
    Ok(())
}

/// A key the command itself gives is its author's to correct: the command is
/// refused, naming the key and how to take the rule out, and nothing of the
/// document is stored. Without the rule it lands, and with a good key.
#[dialog_common::test]
async fn it_refuses_a_command_that_gives_a_key_its_listing_cannot_hold() -> Result<()> {
    for (listing, bad, good) in [(":l/at*", "zz", "N1"), (":l/named*", "a b", "a")] {
        for (key, tie) in [
            ("?k", ""),
            ("?m", "({:first ?m :second \"\"} text-concatenate ?k)"),
        ] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(LISTS).await?;
            notebook
                .submit(&format!(
                    "(concept :e/put :the xyz.e/put :as {{:item entity :key text}})
                     (induce {{:when #{{(_ :e/put! {{:item ?t}})}} :assert #{{(l:1 :l/seen* ?t)}}}})
                     (induce {{:when #{{(_ :e/put! {{:item ?t :key {key}}}) {tie}}}
                               :assert #{{(l:1 {listing} {{?k ?t}})}}}})"
                ))
                .await?;
            let put = |key: &str| format!("(assert (e:1 :e/put! {{:item t:1 :key {key:?}}}))");
            let (entries, seen) = (
                format!("(select (l:1 {listing} {{?k ?t}}))"),
                "(select (l:1 :l/seen* ?t))",
            );
            let error = notebook.submit(&put(bad)).await.expect_err("the command");
            let Some(ApplyError::Unanswered { rule, reason }) = error.downcast_ref() else {
                panic!("{listing} {tie}: {error:?}");
            };
            assert!(
                matches!(&**reason, CommitError::Key { rule: by, .. } if by == rule),
                "{reason:?}"
            );
            let (said, out) = (error.to_string(), format!("(uninstall {rule})"));
            assert!(
                said.contains(&format!("{bad:?}")) && said.contains(&out),
                "{said}"
            );
            let none: [&str; 0] = [];
            assert_eq!(report(&mut notebook, &entries).await?, none);
            assert_eq!(report(&mut notebook, seen).await?, none);
            notebook.submit(&put(good)).await?;
            assert_eq!(
                report(&mut notebook, &entries).await?,
                [format!("(l:1 {listing} {{{good:?} t:1}})")]
            );
            notebook.submit(&out).await?;
            notebook.submit(&put(bad)).await?;
        }
    }
    Ok(())
}

/// What the tests below write: a key or a layer kept on a note, and commands
/// over the notes.
const NOTES: &str = "(concept :r/where :the xyz.r/where :as entity)
    (concept :e/tidy :the xyz.e/tidy :as entity)
    (concept :e/place :the xyz.e/place :as {:item entity :key text})";

/// Why each rule's matches were set aside.
const ASIDE: &str = "(select (?r :rule/aside* ?why :in :session))";

/// A key that another replica stored, brought by a pull, refuses no command
/// over it: the rule files the notes whose key its list can hold, the other
/// rules of the command land, and the one note is reported. So it is of a
/// command over all the notes, and of one over the note at fault.
#[dialog_common::test]
async fn it_files_the_other_notes_beside_a_pulled_key_no_list_holds() -> Result<()> {
    for (files, asks) in [
        (
            "(rule (_ :e/tidy! _) (?t :r/key ?k) (assert (l:1 :l/at* {?k ?t})))
             (rule (_ :e/tidy! ?x) (assert (l:1 :l/seen* ?x)))",
            ["(assert (e:1 :e/tidy! x:1))", "(assert (e:2 :e/tidy! x:2))"],
        ),
        (
            "(rule (_ :e/add! {:item ?t}) (?t :r/key ?k) (assert (l:1 :l/at* {?k ?t})))
             (rule (_ :e/add! {:item ?t}) (assert (l:1 :l/seen* ?t)))",
            [
                "(assert (e:1 :e/add! {:item t:1}))",
                "(assert (e:2 :e/add! {:item t:2}))",
            ],
        ),
    ] {
        let (mut mine, mut theirs) = Notebook::open_two().await?;
        mine.submit(&format!("{LISTS} {NOTES}")).await?;
        mine.submit(&format!("{files} (assert (t:1 :r/key \"N1\"))"))
            .await?;
        theirs.submit(LISTS).await?;
        theirs.submit("(assert (t:2 :r/key \"zz\"))").await?;
        let (branch, operator) = (&mine.branch, &mine.operator);
        branch
            .set_upstream(&theirs.branch)
            .perform(operator)
            .await?;
        let pulled = branch
            .pull(Download::MinimalRanges)
            .perform(operator)
            .await?;
        assert!(pulled.is_some());
        for ask in asks {
            mine.submit(ask).await?;
        }
        assert_eq!(
            report(&mut mine, "(select (l:1 :l/at* {?k ?t}))").await?,
            ["(l:1 :l/at* {\"N1\" t:1})"],
            "{files}"
        );
        let seen = report(&mut mine, "(select (l:1 :l/seen* ?t))").await?;
        assert_eq!(seen.len(), 2, "{files}: {seen:?}");
        let aside = report(&mut mine, ASIDE).await?;
        assert!(
            matches!(&aside[..], [why] if why.contains("zz")),
            "{files}: {aside:?}"
        );
    }
    Ok(())
}

/// Where a key came from is followed through a record, and through a command
/// that a rule makes: a stored key stays one that refuses nothing, and the
/// command's own stays one that does.
#[dialog_common::test]
async fn it_tells_a_commands_key_from_a_stored_one_through_a_record() -> Result<()> {
    let claims = "(concept :r/keyed :the xyz.r/keyed :as {:k any})
        (concept :e/file :the xyz.e/file :as {:item entity :key text})
        (concept :e/box :the xyz.e/box :as any)";
    let puts = "(assert (l:1 :l/at* {?k ?t}))";
    for (name, rules, stored, own) in [
        (
            "handed on",
            format!(
                "(rule (?e :e/place! {{:item ?t :key ?k}}) (assert (?e :e/file! {{:item ?t :key ?k}})))
                 (rule (?e :e/add! {{:item ?t}}) (?t :r/key ?k)
                       (assert (?e :e/file! {{:item ?t :key ?k}})))
                 (rule (_ :e/file! {{:item ?t :key ?k}}) {puts})"
            ),
            "(assert (e:1 :e/add! {:item t:1}))",
            "(assert (e:2 :e/place! {:item t:2 :key \"zz\"}))",
        ),
        (
            "in a record",
            format!(
                "(rule (?e :e/place! {{:item ?t :key ?k}}) (assert (?e :e/box! {{:to {{:at ?k}} :item ?t}})))
                 (rule (?e :e/add! {{:item ?t}}) (?t :r/key ?k)
                       (assert (?e :e/box! {{:to {{:at ?k}} :item ?t}})))
                 (rule (_ :e/box! {{:to {{:at ?k}} :item ?t}}) {puts})"
            ),
            "(assert (e:1 :e/add! {:item t:1}))",
            "(assert (e:2 :e/place! {:item t:2 :key \"zz\"}))",
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(&format!("{LISTS} {NOTES} {claims}")).await?;
        notebook.submit(&rules).await?;
        notebook.submit("(assert (t:1 :r/key \"zz\"))").await?;
        notebook.submit(stored).await?;
        let aside = report(&mut notebook, ASIDE).await?;
        assert!(
            aside.iter().any(|why| why.contains("zz")),
            "{name}: {aside:?}"
        );
        let error = notebook.submit(own).await.expect_err(name);
        assert!(
            matches!(error.downcast_ref(), Some(ApplyError::Unanswered { .. })),
            "{name}: {error:?}"
        );
    }
    Ok(())
}

/// A relation that is concluded of a command and of a stored fact gives a key
/// of either, so none that comes of it refuses the command, whatever text the
/// two share.
#[dialog_common::test]
async fn it_lands_a_command_beside_a_stored_key_of_the_relation_it_leads_to() -> Result<()> {
    for (stored, said) in [("", ""), ("zz", "zz"), ("zz", "fine")] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(&format!(
                "{LISTS} (concept :p/key :the xyz.p/key :as any)
                 (concept :e/say :the xyz.e/say :as {{:item entity :key text :said text}})
                 (rule (deduce (?t :p/key* ?k)) (_ :e/say! {{:item ?t :key ?k}}))
                 (rule (_ :e/say! _) (?t :p/key* ?k) (assert (l:1 :l/at* {{?k ?t}})))"
            ))
            .await?;
        notebook
            .submit(&format!(
                "(rule (deduce (?t :p/key* ?k)) (?t :r/key ?k)) (assert (t:2 :r/key {stored:?}))"
            ))
            .await?;
        notebook
            .submit(&format!(
                r#"(:e/say! {{:item t:9 :key "N9" :said {said:?}}})"#
            ))
            .await?;
        assert_eq!(
            report(&mut notebook, "(select (l:1 :l/at* {?k ?t}))").await?,
            [r#"(l:1 :l/at* {"N9" t:9})"#],
            "{stored:?} {said:?}"
        );
        let aside = report(&mut notebook, ASIDE).await?;
        assert!(
            aside
                .iter()
                .any(|why| why.contains("a key its collection cannot hold")),
            "{stored:?} {said:?}: {aside:?}"
        );
    }
    Ok(())
}

/// The move and the placement of a block as Tonk's library writes them, two
/// rules each: one to a key that is no position is refused as it is sent and
/// leaves the block where it was, and one to a position moves it.
#[dialog_common::test]
async fn it_leaves_a_block_where_it_was_for_a_move_to_no_position() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(concept :notebook/at :the xyz.tonk.notebook.at :as {position entity})
             (concept :block/place :the xyz.tonk.block/place
               :as {:subject entity :notebook entity :key text})
             (concept :block/move :the xyz.tonk.block/move
               :as {:subject entity :notebook entity :from text :key text})
             (induce {:when #{(_ :block/place! {:subject ?b :notebook ?n :key ?k})}
                      :assert #{(?n :notebook/at* {?k ?b})}})
             (induce {:when #{(_ :block/place! {:subject ?b :notebook ?n :key ?k})
                              (?n :notebook/at* {?old ?b})
                              (unless (?old = ?k))}
                      :retract #{(?n :notebook/at* {?old ?b})}})
             (induce {:when #{(_ :block/move! {:subject ?b :notebook ?n :key ?k})}
                      :assert #{(?n :notebook/at* {?k ?b})}})
             (induce {:when #{(_ :block/move! {:subject ?b :notebook ?n :key ?k})
                              (?n :notebook/at* {?old ?b})
                              (unless (?old = ?k))}
                      :retract #{(?n :notebook/at* {?old ?b})}})",
        )
        .await?;
    notebook
        .submit(r#"(assert (id:nb :notebook/at* {"Z" id:block}))"#)
        .await?;
    let place = "(select (id:nb :notebook/at* {?k ?b}))";
    for sent in [
        r#"(:block/move! {:subject id:block :notebook id:nb :from "Z" :key "zz"})"#,
        r#"(:block/place! {:subject id:block :notebook id:nb :key "zz"})"#,
    ] {
        let error = notebook.submit(sent).await.expect_err(sent);
        assert!(
            matches!(error.downcast_ref(), Some(ApplyError::Unanswered { .. })),
            "{sent}: {error:?}"
        );
        assert_eq!(
            report(&mut notebook, place).await?,
            [r#"(id:nb :notebook/at* {"Z" id:block})"#],
            "{sent}"
        );
    }
    notebook
        .submit(r#"(:block/move! {:subject id:block :notebook id:nb :from "Z" :key "N3"})"#)
        .await?;
    assert_eq!(
        report(&mut notebook, place).await?,
        [r#"(id:nb :notebook/at* {"N3" id:block})"#]
    );
    Ok(())
}

/// A stored key refuses nothing for being a text that the command says too, as
/// its title: neither read straight, nor where a deduction joins the two.
#[dialog_common::test]
async fn it_lands_a_command_that_says_the_text_of_a_stored_key() -> Result<()> {
    for rules in [
        "(rule (_ :e/name! {:item ?t :title ?n}) (?t :r/key ?k)
               (assert (l:1 :l/at* {?k ?t})) (assert (?t :r/title ?n)))",
        "(rule (deduce (?t :r/keyed* {:k ?k :title ?n}))
               (_ :e/name! {:item ?t :title ?n}) (?t :r/key ?k))
         (rule (?t :r/keyed {:k ?k :title ?n})
               (assert (l:1 :l/at* {?k ?t})) (assert (?t :r/title ?n)))",
    ] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(&format!(
                "{LISTS} {NOTES} (concept :r/title :the xyz.r/title :as text)
                 (concept :r/keyed :the xyz.r/keyed :as {{:k any :title text}})
                 (concept :e/name :the xyz.e/name :as {{:item entity :title text}})"
            ))
            .await?;
        notebook.submit(rules).await?;
        notebook
            .submit(r#"(assert (t:1 :r/key "zz")) (assert (t:2 :r/key "N3"))"#)
            .await?;
        for (item, listed) in [("t:1", 0), ("t:2", 1)] {
            let named = format!("(assert (e:1 :e/name! {{:item {item} :title \"zz\"}}))");
            notebook.submit(&named).await?;
            let held = report(&mut notebook, "(select (l:1 :l/at* {?k ?t}))").await?;
            assert_eq!(held.len(), listed, "{item} {rules}: {held:?}");
        }
        let aside = report(&mut notebook, ASIDE).await?;
        assert!(
            aside.iter().any(|why| why.contains("zz")),
            "{rules}: {aside:?}"
        );
    }
    Ok(())
}

/// One rule that takes a note out of one place and puts it in another does
/// both or neither: where a stored fact gives a key the list cannot hold, or a
/// layer nobody declared or that is none, the note stays where it was.
#[dialog_common::test]
async fn it_takes_nothing_out_for_a_match_it_sets_aside() -> Result<()> {
    let asked = "(_ :e/tidy! _)";
    let saved = "(l:0 :l/seen _)";
    for (woken, wakes) in [
        (asked, "(assert (e:1 :e/tidy! x:1))"),
        (saved, "(assert (l:0 :l/seen x:1))"),
    ] {
        for (place, bad, writes) in [
            (":r/key", "\"zz\"", "(l:1 :l/at* {?at ?t})"),
            (":r/where", "memory:drafts", "(l:1 :l/seen* ?t :in ?at)"),
            (":r/where", "mail:box", "(l:1 :l/seen* ?t :in ?at)"),
        ] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(&format!("{LISTS} {NOTES}")).await?;
            notebook
                .submit(&format!(
                    "(rule {woken} (?t {place} ?at) (assert {writes}) (retract (?t {place} ?at)))"
                ))
                .await?;
            notebook
                .submit(&format!("(assert (t:2 {place} {bad}))"))
                .await?;
            notebook.submit(wakes).await?;
            assert_eq!(
                report(&mut notebook, &format!("(select (t:2 {place} ?at))")).await?,
                [format!("(t:2 {place} {bad})")],
                "{woken} {bad}"
            );
            let aside = report(&mut notebook, ASIDE).await?;
            let bad = bad.trim_matches('"');
            assert!(
                aside.iter().any(|why| why.contains(bad)),
                "{woken} {bad}: {aside:?}"
            );
        }
    }
    Ok(())
}

/// To take an entry out at a key the list cannot hold loses nothing, as there
/// is none there, so the command is not refused for it. It is where the same
/// rule is to put one at such a key.
#[dialog_common::test]
async fn it_refuses_no_command_for_taking_out_at_a_key_no_list_holds() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(&format!("{LISTS} {NOTES}")).await?;
    notebook
        .submit(
            "(rule (_ :e/place! {:item ?t :key ?k}) (retract (l:1 :l/at* {?k ?t})))
             (rule (_ :e/place! {:item ?t :key ?k}) (assert (l:1 :l/seen* ?t)))",
        )
        .await?;
    let place = "(assert (e:1 :e/place! {:item t:9 :key \"zz\"}))";
    notebook.submit(place).await?;
    assert_eq!(
        report(&mut notebook, "(select (l:1 :l/seen* ?t))").await?,
        ["(l:1 :l/seen* t:9)"]
    );
    notebook
        .submit(
            "(rule (_ :e/place! {:item ?t :key ?k})
                   (retract (l:2 :l/at* {?k ?t})) (assert (l:3 :l/at* {?k ?t})))",
        )
        .await?;
    let error = notebook.submit(place).await.expect_err("the command");
    assert!(
        matches!(error.downcast_ref(), Some(ApplyError::Unanswered { .. })),
        "{error:?}"
    );
    Ok(())
}

/// A rule that writes an entry at a key that is no text is refused, whatever
/// the entry's value is (#2112): with a constant it was accepted, and then
/// every read of the collection failed.
#[dialog_common::test]
async fn it_refuses_an_entry_at_a_key_that_is_no_text_whatever_its_value() -> Result<()> {
    const CLAIMS: &str =
        "(concept :k/kw :the app.k/kw :as keyword) (concept :k/one :the app.k/one :as integer)
         (concept :k/name :the app.k/name :as text) (concept :o/i :the app.o.i :as {keyword integer})
         (concept :o/s :the app.o.s :as {text integer}) (concept :o/t :the app.o/t :as integer)";
    // A listing by text says the type its key has, one by name what a key is.
    let names_the_key = |error: &Error| match error {
        Error::Refused(said) => {
            said.contains("?b is the key") && said.contains("bind the key from text")
        }
        Error::Mistyped(said) => said.variable == "?b" && said.declared == "text",
        _ => false,
    };
    for (listing, stored) in [(":o/i", "{:z 9}"), (":o/s", "{\"z\" 9}")] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook
            .submit(&format!(
                "(assert (n:1 :k/kw :a)) (assert (n:1 :k/one 2)) (assert (n:1 :k/name \"b\"))
                 (assert (n:1 {listing} {stored}))"
            ))
            .await?;
        let read = format!("(select (n:1 {listing} {{?k ?v}}))");
        for (value, tie) in [("?r", "(?p :k/one ?r)"), ("2", ""), ("?r", "(?r = 2)")] {
            for premises in [
                format!("(?p :k/kw ?b) {tie}"),
                format!("{tie} (?p :k/kw ?b)"),
            ] {
                let rule = format!("(rule (deduce (?p {listing} {{?b {value}}})) {premises})");
                let error = refused(&mut notebook, &rule).await;
                assert!(names_the_key(&error), "{rule}: {error:?}");
                assert_eq!(report(&mut notebook, &read).await?.len(), 1, "{rule}");
            }
        }
        // A retraction at such a key names no cell, and the match that holds
        // it would write nothing else either.
        let retracting = |from: &str| {
            format!(
                "(induce {{:when #{{(?p {from} ?b) (unless (?p :o/t 5))}} :assert #{{(?p :o/t 5)}} :retract #{{(?p {listing} {{?b 9}})}}}})"
            )
        };
        let error = refused(&mut notebook, &retracting(":k/kw")).await;
        assert!(names_the_key(&error), "{listing}: {error:?}");
        notebook.submit(&retracting(":k/name")).await?;
        notebook.submit("(assert (n:2 :k/name \"c\"))").await?;
        let taken = report(&mut notebook, "(select (n:2 :o/t ?t))").await?;
        assert_eq!(taken.len(), 1, "{listing}: {taken:?}");
        // At a text the constant is concluded.
        notebook
            .submit(&format!(
                "(rule (deduce (?p {listing} {{?b 2}})) (?p :k/name ?b))"
            ))
            .await?;
        assert_eq!(report(&mut notebook, &read).await?.len(), 2, "{listing}");
    }
    Ok(())
}
