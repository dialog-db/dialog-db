//! A read of a concept `:in` a layer evaluates the concept within that
//! layer (taken by agents 2026-12-19, to confirm): `:in ?layer`, the
//! layer free, answers a row a layer with `?layer` bound to each, as a
//! read of a relation does (R45); `:in :memory` answers what the primary
//! holds though the session holds a value too. A member of the concept's
//! body naming its own layer keeps it, a concept read in the body is read
//! in the layer too, and a member under `unless` is tested within it. A
//! member written `:in _` said it reads every layer, and does wherever the
//! concept is read (#1139). A concept read `:in _` elects across every
//! layer as before; a read naming no
//! layer, which elected so too, reads `:in :memory` since decision A'
//! (taken by agents 2026-12-20, to confirm), so the tests that read bare
//! for the election say `:in _`. A member reading a concept derived on a
//! cycle of rules reads every layer, as a recursive concept read `:in` a
//! layer does, as before.

#![allow(deprecated)]

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::live::Live;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The claims and concepts every test reads: a title, an unstarred claim,
/// and a flag, and concepts of the title, unstarred and starred.
const DECLARED: &str = r#"(claim (:todo/title text) :app.todo/title)
(claim (:todo/flag text) :app.todo/flag)
(concept (?t :todo/one {:title ?x}) (?t :todo/title ?x))
(concept (?t :todo/many* {:title ?x}) (?t :todo/title ?x))"#;

/// A notebook holding a title in the primary, `"memory"`, and one in the
/// session, `"session"`.
async fn titled() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            r#"{DECLARED}
               (assert (todo:1 :todo/title "memory"))
               (assert (todo:1 :todo/title "session" :in :session))"#
        ))
        .await?;
    Ok(notebook)
}

/// What `text`, beside [`DECLARED`], answers on `notebook`, sorted.
async fn answered_on(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    let mut rows = notebook.submit(&format!("{DECLARED} {text}")).await?.0;
    rows.sort();
    Ok(rows)
}

/// What `text` answers on a notebook made by [`titled`].
async fn answered(text: &str) -> Result<Vec<String>> {
    answered_on(&mut titled().await?, text).await
}

/// `:in ?layer`, the layer free, answers a row a layer, unstarred and
/// starred: before, the concept elected one title across every layer
/// before any reader asked, and answered the session's alone.
#[dialog_common::test]
async fn it_reads_a_concept_a_row_a_layer_where_the_layer_is_free() -> Result<()> {
    assert_eq!(
        answered("(select (?t :todo/one {:title ?x} :in ?layer))").await?,
        [
            r#"(todo:1 :todo/one {:title "memory"})"#,
            r#"(todo:1 :todo/one {:title "session"})"#
        ]
    );
    assert_eq!(
        answered("(select (?t :todo/many* {:title ?x} :in ?layer))").await?,
        [
            r#"(todo:1 :todo/many* {:title "memory"})"#,
            r#"(todo:1 :todo/many* {:title "session"})"#
        ]
    );
    Ok(())
}

/// `?layer` is bound to each row's layer, and selectable: a starred
/// concept of the read with the layer in its head answers each title
/// beside the layer it was read in.
#[dialog_common::test]
async fn it_binds_the_layer_each_row_was_read_in() -> Result<()> {
    assert_eq!(
        answered(
            "(concept (?t :todo/placed* {:title ?x :layer ?layer}) (?t :todo/one {:title ?x} :in ?layer))
             (select (?t :todo/placed* {:title ?x :layer ?l}))"
        )
        .await?,
        [
            r#"(todo:1 :todo/placed* {:layer :memory :title "memory"})"#,
            r#"(todo:1 :todo/placed* {:layer :session :title "session"})"#
        ]
    );
    Ok(())
}

/// A constant layer answers what that layer holds: `:in :memory` the
/// primary's title though the session holds one too, which answered
/// nothing before, and `:in :session` the session's.
#[dialog_common::test]
async fn it_reads_a_concept_in_the_layer_it_names() -> Result<()> {
    for concept in [":todo/one", ":todo/many*"] {
        assert_eq!(
            answered(&format!(
                "(select (?t {concept} {{:title ?x}} :in :memory))"
            ))
            .await?,
            [format!(r#"(todo:1 {concept} {{:title "memory"}})"#)]
        );
        assert_eq!(
            answered(&format!(
                "(select (?t {concept} {{:title ?x}} :in :session))"
            ))
            .await?,
            [format!(r#"(todo:1 {concept} {{:title "session"}})"#)]
        );
    }
    Ok(())
}

/// `:in _` elects one title across every layer, the newest write, as
/// before; a read naming no layer, which elected so too, reads the
/// primary now (decision A'), as `:in :memory` does.
#[dialog_common::test]
async fn it_elects_across_every_layer_where_no_layer_is_named() -> Result<()> {
    assert_eq!(
        answered("(select (?t :todo/one {:title ?x} :in _))").await?,
        [r#"(todo:1 :todo/one {:title "session"})"#]
    );
    assert_eq!(
        answered("(select (?t :todo/one {:title ?x}))").await?,
        [r#"(todo:1 :todo/one {:title "memory"})"#]
    );
    Ok(())
}

/// A member naming its own layer keeps it: a concept of the title and a
/// flag read `:in :session` answers, read `:in :memory`, the primary's
/// title beside the session's flag, and read in a free layer, a row a
/// layer, each with the session's flag.
#[dialog_common::test]
async fn it_keeps_the_layer_a_member_names() -> Result<()> {
    let mut notebook = titled().await?;
    notebook
        .submit(&format!(
            r#"{DECLARED} (assert (todo:1 :todo/flag "on" :in :session))"#
        ))
        .await?;
    let flagged = "(concept (?t :todo/flagged* {:title ?x :flag ?f})
                     (?t :todo/title ?x) (?t :todo/flag ?f :in :session))";
    assert_eq!(
        answered_on(
            &mut notebook,
            &format!("{flagged} (select (?t :todo/flagged* {{:title ?x :flag ?f}} :in :memory))")
        )
        .await?,
        [r#"(todo:1 :todo/flagged* {:flag "on" :title "memory"})"#]
    );
    assert_eq!(
        answered_on(
            &mut notebook,
            &format!("{flagged} (select (?t :todo/flagged* {{:title ?x :flag ?f}} :in ?layer))")
        )
        .await?,
        [
            r#"(todo:1 :todo/flagged* {:flag "on" :title "memory"})"#,
            r#"(todo:1 :todo/flagged* {:flag "on" :title "session"})"#
        ]
    );
    // A flag in no layer the concept names answers nothing, in any layer.
    let primary = "(concept (?t :todo/primary-flagged* {:title ?x :flag ?f})
                     (?t :todo/title ?x) (?t :todo/flag ?f :in :memory))";
    assert_eq!(
        answered_on(
            &mut notebook,
            &format!(
                "{primary} (select (?t :todo/primary-flagged* {{:title ?x :flag ?f}} :in ?layer))"
            )
        )
        .await?,
        Vec::<String>::new()
    );
    Ok(())
}

/// An optional member read in the layer the outer `:in` fills: where the
/// entity holds nothing of it in that layer, the read answers as the
/// concept does there, the member absent, and does not fail. With the
/// title `"memory"` in the primary and the title `"session"` and the flag
/// in the session, `:in :memory` answers the primary's title with no flag,
/// `:in :session` the session's title with its flag, and `:in ?layer`
/// both, what the two layers answer read each by name. The flag is
/// selected `(option ?f)`, as a select asking for a flag the entity may
/// not hold is written: `:flag ?f` asks for one, read bare too.
#[dialog_common::test]
async fn it_reads_an_optional_member_in_the_layer() -> Result<()> {
    let mut notebook = titled().await?;
    notebook
        .submit(&format!(
            r#"{DECLARED} (assert (todo:1 :todo/flag "on" :in :session))"#
        ))
        .await?;
    let optional = "(concept (?t :todo/maybe-flagged* {:title ?x :flag ?f})
                      (?t :todo/title ?x) (?t :todo/flag (option ?f)))";
    let primary = r#"(todo:1 :todo/maybe-flagged* {:title "memory"})"#;
    let session = r#"(todo:1 :todo/maybe-flagged* {:flag "on" :title "session"})"#;
    let read = |layer: &str| {
        format!(
            "{optional} (select (?t :todo/maybe-flagged* {{:title ?x :flag (option ?f)}} :in {layer}))"
        )
    };
    assert_eq!(
        answered_on(&mut notebook, &read(":memory")).await?,
        [primary]
    );
    assert_eq!(
        answered_on(&mut notebook, &read(":session")).await?,
        [session]
    );
    assert_eq!(
        answered_on(&mut notebook, &read("?layer")).await?,
        [session, primary]
    );
    Ok(())
}

/// An optional member is read in the layer the read names whatever the
/// order of the body and whatever the read binds: written before the
/// member that binds the layer, and with the entity bound by the read, it
/// answers as [`it_reads_an_optional_member_in_the_layer`] does, as it
/// runs once the layer is bound.
#[dialog_common::test]
async fn it_reads_an_optional_member_written_first_in_the_layer() -> Result<()> {
    let mut notebook = titled().await?;
    notebook
        .submit(&format!(
            r#"{DECLARED} (assert (todo:1 :todo/flag "on" :in :session))"#
        ))
        .await?;
    let optional = "(concept (?t :todo/mf* {:title ?x :flag ?f})
                      (?t :todo/flag (option ?f)) (?t :todo/title ?x))";
    // The entity bound by the read, the optional member could run first,
    // before the title binds the layer: it runs after.
    for entity in ["?t", "todo:1"] {
        let read = |layer: &str| {
            format!(
                "{optional} (select ({entity} :todo/mf* {{:title ?x :flag (option ?f)}} :in {layer}))"
            )
        };
        assert_eq!(
            answered_on(&mut notebook, &read(":memory")).await?,
            [r#"(todo:1 :todo/mf* {:title "memory"})"#],
            "{entity}"
        );
        assert_eq!(
            answered_on(&mut notebook, &read("?layer")).await?,
            [
                r#"(todo:1 :todo/mf* {:flag "on" :title "session"})"#,
                r#"(todo:1 :todo/mf* {:title "memory"})"#
            ],
            "{entity}"
        );
    }
    Ok(())
}

/// A body whose one positive member names its layer, beside an optional
/// member and a member negated naming none, the flag in the session alone.
/// Read `:in` a named layer, the layer is bound before any member runs,
/// and the optional and the negated members are read in it: `:in :memory`
/// answers the primary's title, as the primary holds no flag, and `:in
/// :session` nothing, as the session's flag hides it. `:in _` tests every
/// layer, and the session's flag hides the title. A read naming no layer
/// reads the primary, as `:in :memory` does (decision A').
///
/// Read `:in ?layer`, the layer free, no positive member binds it, so
/// the rule is not evaluated within a layer and answers as it did before
/// reads `:in` a layer were: its negated member tests every layer, and
/// nothing answers. That a free layer does not range over every layer
/// here, as SPARQL's `GRAPH ?g` would, is open.
#[dialog_common::test]
async fn it_reads_an_optional_member_beside_a_named_one_in_the_layer_named() -> Result<()> {
    let mut notebook = titled().await?;
    notebook
        .submit(&format!(
            r#"{DECLARED} (assert (todo:1 :todo/flag "on" :in :session))"#
        ))
        .await?;
    let named = "(concept (?t :todo/mn* {:title ?x :flag ?f})
                   (?t :todo/title ?x :in :memory) (?t :todo/flag (option ?f))
                   (unless (?t :todo/flag _)))";
    let read = |layer: &str| {
        format!("{named} (select (?t :todo/mn* {{:title ?x :flag (option ?f)}}{layer}))")
    };
    for layer in [" :in :memory", ""] {
        assert_eq!(
            answered_on(&mut notebook, &read(layer)).await?,
            [r#"(todo:1 :todo/mn* {:title "memory"})"#],
            "{layer}"
        );
    }
    for layer in [" :in :session", " :in _", " :in ?layer"] {
        assert_eq!(
            answered_on(&mut notebook, &read(layer)).await?,
            Vec::<String>::new(),
            "{layer}"
        );
    }
    Ok(())
}

/// A member negated with `unless` is tested within the layer the read
/// names, as `FILTER NOT EXISTS` inside a `GRAPH`: with the flag in the
/// session alone, the concept of an unflagged title answers the primary's
/// title read `:in :memory` and nothing `:in :session`, and read in a free
/// layer, the primary's row alone. `:in _` tests every layer, and the
/// session's flag hides the title, as a bare read did before decision A'.
/// A negated member naming its own layer keeps it.
#[dialog_common::test]
async fn it_tests_a_negated_member_within_the_layer() -> Result<()> {
    let mut notebook = titled().await?;
    notebook
        .submit(&format!(
            r#"{DECLARED} (assert (todo:1 :todo/flag "on" :in :session))"#
        ))
        .await?;
    let unflagged = "(concept (?t :todo/unflagged* {:title ?x})
                       (?t :todo/title ?x) (unless (?t :todo/flag _)))";
    let read = async |notebook: &mut Notebook, text: &str| {
        answered_on(notebook, &format!("{unflagged} {text}")).await
    };
    assert_eq!(
        read(
            &mut notebook,
            "(select (?t :todo/unflagged* {:title ?x} :in :memory))"
        )
        .await?,
        [r#"(todo:1 :todo/unflagged* {:title "memory"})"#]
    );
    assert_eq!(
        read(
            &mut notebook,
            "(select (?t :todo/unflagged* {:title ?x} :in :session))"
        )
        .await?,
        Vec::<String>::new()
    );
    assert_eq!(
        read(
            &mut notebook,
            "(select (?t :todo/unflagged* {:title ?x} :in ?layer))"
        )
        .await?,
        [r#"(todo:1 :todo/unflagged* {:title "memory"})"#]
    );
    assert_eq!(
        read(
            &mut notebook,
            "(select (?t :todo/unflagged* {:title ?x} :in _))"
        )
        .await?,
        Vec::<String>::new(),
        "`:in _` tests every layer"
    );
    let named = "(concept (?t :todo/session-unflagged* {:title ?x})
                   (?t :todo/title ?x) (unless (?t :todo/flag _ :in :session)))";
    assert_eq!(
        answered_on(
            &mut notebook,
            &format!("{named} (select (?t :todo/session-unflagged* {{:title ?x}} :in ?layer))")
        )
        .await?,
        Vec::<String>::new(),
        "a negated member naming its layer keeps it"
    );
    Ok(())
}

/// A member written `:in _` reads every layer in whatever layer the
/// concept is read, the primary where the read names none, so it answers
/// the title elected across them, the session's; one naming no layer is
/// filled by the layer read. The two were stored alike, and the outer
/// layer filled both (#1139).
#[dialog_common::test]
async fn it_reads_a_member_written_in_every_layer_across_them() -> Result<()> {
    let any = "(concept (?t :todo/any* {:title ?x}) (?t :todo/title ?x :in _))";
    for layer in [":in :memory", ":in :session", ":in _", ""] {
        assert_eq!(
            answered(&format!(
                "{any} (select (?t :todo/any* {{:title ?x}} {layer}))"
            ))
            .await?,
            [r#"(todo:1 :todo/any* {:title "session"})"#],
            "read {layer}"
        );
    }
    Ok(())
}

/// A member `:in _` under `unless` is tested against every layer, and one
/// that may be missing is looked for in every one, where the concept is
/// read in the primary: a title flagged in the session alone is not
/// unflagged, and has its flag. Either naming no layer sees the primary
/// alone, where it has none.
#[dialog_common::test]
async fn it_tests_and_joins_a_member_written_in_every_layer_across_them() -> Result<()> {
    let flagged = async |text: &str| {
        let mut notebook = titled().await?;
        notebook
            .submit(&format!(
                r#"{DECLARED} (assert (todo:1 :todo/flag "up" :in :session))"#
            ))
            .await?;
        answered_on(&mut notebook, text).await
    };
    let unless = |flag: &str| {
        format!(
            "(concept (?t :todo/plain* {{:title ?x}}) (?t :todo/title ?x) (unless (?t :todo/flag _ {flag})))
             (select (?t :todo/plain* {{:title ?x}} :in :memory))"
        )
    };
    assert_eq!(
        flagged(&unless("")).await?,
        [r#"(todo:1 :todo/plain* {:title "memory"})"#]
    );
    assert_eq!(flagged(&unless(":in _")).await?, Vec::<String>::new());
    let optional = |flag: &str| {
        format!(
            "(concept (?t :todo/shown* {{:title ?x :flag ?f}}) (?t :todo/title ?x) (?t :todo/flag (option ?f) {flag}))
             (select (?t :todo/shown* {{:title ?x :flag (option ?f)}} :in :memory))"
        )
    };
    assert_eq!(
        flagged(&optional("")).await?,
        [r#"(todo:1 :todo/shown* {:title "memory"})"#]
    );
    assert_eq!(
        flagged(&optional(":in _")).await?,
        [r#"(todo:1 :todo/shown* {:flag "up" :title "memory"})"#]
    );
    Ok(())
}

/// A concept read in the body of a concept is read in the outer layer
/// too, to any depth: a concept of `:todo/one`, and a concept of that,
/// read `:in ?layer` answer a row a layer, `:in :memory` the primary's,
/// as a read naming no layer does, and `:in _` the title elected across
/// every layer.
#[dialog_common::test]
async fn it_reads_a_nested_concept_in_the_outer_layer() -> Result<()> {
    let nested = "(concept (?t :todo/outer {:title ?x}) (?t :todo/one {:title ?x}))
                  (concept (?t :todo/outermost {:title ?x}) (?t :todo/outer {:title ?x}))";
    for concept in [":todo/outer", ":todo/outermost"] {
        assert_eq!(
            answered(&format!(
                "{nested} (select (?t {concept} {{:title ?x}} :in ?layer))"
            ))
            .await?,
            [
                format!(r#"(todo:1 {concept} {{:title "memory"}})"#),
                format!(r#"(todo:1 {concept} {{:title "session"}})"#)
            ]
        );
        assert_eq!(
            answered(&format!(
                "{nested} (select (?t {concept} {{:title ?x}} :in :memory))"
            ))
            .await?,
            [format!(r#"(todo:1 {concept} {{:title "memory"}})"#)]
        );
        assert_eq!(
            answered(&format!("{nested} (select (?t {concept} {{:title ?x}}))")).await?,
            [format!(r#"(todo:1 {concept} {{:title "memory"}})"#)]
        );
        assert_eq!(
            answered(&format!(
                "{nested} (select (?t {concept} {{:title ?x}} :in _))"
            ))
            .await?,
            [format!(r#"(todo:1 {concept} {{:title "session"}})"#)]
        );
    }
    Ok(())
}

/// The graph [`it_reads_a_recursive_member_across_layers`] reads: edges
/// from `node:a` to `node:b` and `node:c` in the primary and on to
/// `node:d` in the session, a recursive concept of what a node reaches,
/// and a concept of what it reaches beside its name, `"A"` in the primary
/// and `"A2"` in the session.
const GRAPH: &str = r#"(claim (:g/edge* entity) :xyz.g/edge)
(claim (:g/name text) :xyz.g/name)
(concept (?x :g/reach* {:to ?y}) (?x :g/edge* ?y))
(concept (?x :g/reach* {:to ?z}) (?x :g/reach* {:to ?y}) (?y :g/edge* ?z))
(concept (?x :g/named* {:to ?y :name ?n}) (?x :g/reach* {:to ?y}) (?x :g/name ?n))"#;

/// A notebook holding [`GRAPH`]'s facts.
async fn graphed() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            r#"{DECLARED} {GRAPH}
               (assert (node:a :g/edge* node:b))
               (assert (node:b :g/edge* node:c))
               (assert (node:c :g/edge* node:d :in :session))
               (assert (node:a :g/name "A"))
               (assert (node:a :g/name "A2" :in :session))"#
        ))
        .await?;
    Ok(notebook)
}

/// What a node reaches is derived on a cycle of rules, whose evaluation
/// keeps no layer: a member of a body reading it is not read in the
/// layer the outer read names, and reads every layer, as it did before
/// reads `:in` a layer evaluated the body within it. The body's other
/// members are read in the layer. So `:g/named*` read `:in :memory`, or
/// naming no layer, answers every node `node:a` reaches through either
/// layer beside the primary's name, `:in :session` and `:in _` beside the
/// session's, and `:in ?layer` both; nothing the check accepts fails when
/// it runs.
#[dialog_common::test]
async fn it_reads_a_recursive_member_across_layers() -> Result<()> {
    let mut notebook = graphed().await?;
    let rows = |name: &str| {
        ["node:b", "node:c", "node:d"]
            .map(|to| format!(r#"(node:a :g/named* {{:name "{name}" :to {to}}})"#))
            .to_vec()
    };
    let read = |layer: &str| format!("{GRAPH} (select (?x :g/named* {{:to ?y :name ?n}}{layer}))");
    assert_eq!(
        answered_on(&mut notebook, &read(" :in _")).await?,
        rows("A2")
    );
    assert_eq!(answered_on(&mut notebook, &read("")).await?, rows("A"));
    assert_eq!(
        answered_on(&mut notebook, &read(" :in :memory")).await?,
        rows("A")
    );
    assert_eq!(
        answered_on(&mut notebook, &read(" :in :session")).await?,
        rows("A2")
    );
    let mut both = rows("A");
    both.extend(rows("A2"));
    both.sort();
    assert_eq!(
        answered_on(&mut notebook, &read(" :in ?layer")).await?,
        both
    );
    Ok(())
}

/// A recursive concept read `:in` a layer directly keeps the behaviour
/// it had before reads `:in` a layer evaluated a body within the layer:
/// its rows keep no layer, so the layer is not read, and every read of
/// it answers what a bare read does, every node `node:a` reaches through
/// either layer. That a recursive concept is not evaluated within a
/// layer is open.
#[dialog_common::test]
async fn it_reads_a_recursive_concept_in_a_layer_as_before() -> Result<()> {
    let mut notebook = graphed().await?;
    for layer in ["", " :in :memory", " :in :session", " :in ?layer"] {
        assert_eq!(
            answered_on(
                &mut notebook,
                &format!("{GRAPH} (select (node:a :g/reach* {{:to ?y}}{layer}))"),
            )
            .await?,
            [
                "(node:a :g/reach* {:to node:b})",
                "(node:a :g/reach* {:to node:c})",
                "(node:a :g/reach* {:to node:d})"
            ],
            "{layer}"
        );
    }
    Ok(())
}

/// A read of the concept `:in ?layer` and a read of its relation `:in
/// ?layer` answer the same rows: joined on the layer, each concept row
/// meets the relation's row of its layer alone.
#[dialog_common::test]
async fn it_answers_as_the_relation_read_in_each_layer() -> Result<()> {
    let joined = "(concept (?t :todo/same* {:title ?x :relation ?y :layer ?layer})
                    (?t :todo/one {:title ?x} :in ?layer) (?t :todo/title ?y :in ?layer))
                  (select (?t :todo/same* {:title ?x :relation ?y :layer ?l}))";
    assert_eq!(
        answered(joined).await?,
        [
            r#"(todo:1 :todo/same* {:layer :memory :relation "memory" :title "memory"})"#,
            r#"(todo:1 :todo/same* {:layer :session :relation "session" :title "session"})"#
        ]
    );
    let titles: Vec<String> = answered("(select (?t :todo/title ?x :in ?layer))")
        .await?
        .iter()
        .map(|row| {
            row.replace(":todo/title ", ":todo/one {:title ")
                .replace("\")", "\"})")
        })
        .collect();
    assert_eq!(
        answered("(select (?t :todo/one {:title ?x} :in ?layer))").await?,
        titles
    );
    Ok(())
}

/// A select of a concept `:in ?layer` kept standing follows a change of
/// one layer's value: the session's title rewritten moves its row alone,
/// and the answers are what a select asked once answers.
#[dialog_common::test]
async fn it_keeps_a_concept_read_in_each_layer_standing() -> Result<()> {
    let mut notebook = titled().await?;
    let select = "(select (?t :todo/one {:title ?x} :in ?layer))";
    let live = Live::new(notebook.branch.clone());
    let mut standing = live.standing(notebook.select(&format!("{DECLARED} {select}"))?)?;
    let env = notebook.operator.clone();
    let first = standing.poll(&env).await?.unwrap_or_default();
    assert_eq!(
        sorted(first),
        [
            r#"(todo:1 :todo/one {:title "memory"})"#,
            r#"(todo:1 :todo/one {:title "session"})"#
        ]
    );
    notebook
        .submit(&format!(
            r#"{DECLARED} (assert (todo:1 :todo/title "rewritten" :in :session))"#
        ))
        .await?;
    let moved = standing
        .poll(&env)
        .await?
        .ok_or_else(|| anyhow::anyhow!("the session's write moved the select"))?;
    assert_eq!(
        sorted(moved),
        [
            r#"(todo:1 :todo/one {:title "memory"})"#,
            r#"(todo:1 :todo/one {:title "rewritten"})"#
        ]
    );
    assert_eq!(
        answered_on(&mut notebook, select).await?,
        [
            r#"(todo:1 :todo/one {:title "memory"})"#,
            r#"(todo:1 :todo/one {:title "rewritten"})"#
        ]
    );
    notebook
        .submit(&format!(
            r#"{DECLARED} (assert (todo:1 :todo/title "primary" :in :memory))"#
        ))
        .await?;
    let moved = standing
        .poll(&env)
        .await?
        .ok_or_else(|| anyhow::anyhow!("the primary's write moved the select"))?;
    assert_eq!(
        sorted(moved),
        [
            r#"(todo:1 :todo/one {:title "primary"})"#,
            r#"(todo:1 :todo/one {:title "rewritten"})"#
        ]
    );
    Ok(())
}

/// The answers a standing select gave, said and sorted.
fn sorted(answers: Vec<dialog_notation::Syntax>) -> Vec<String> {
    let mut said: Vec<String> = answers.iter().map(ToString::to_string).collect();
    said.sort();
    said
}

/// A one-valued read binding the layer to a variable nothing else reads
/// answers each layer's value, whether its value is taken whole or by a
/// record's members: the variable is not spelled as a blank, which would
/// elect one record across every layer.
#[dialog_common::test]
async fn it_reads_a_record_a_layer_where_nothing_else_names_the_layer() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let declared = "(claim (:rec/one {:a text :b text}) :app.rec/one)
        (claim (:rec/seen* text) :app.rec/seen)";
    notebook
        .submit(&format!(
            r#"{declared}
               (deduce (?t :rec/seen* ?x) (?t :rec/one {{:a ?x :b _}} :in ?layer))
               (assert (r:1 :rec/one {{:a "memory" :b "b"}}))
               (assert (r:1 :rec/one {{:a "session" :b "b"}} :in :session))"#
        ))
        .await?;
    let mut rows = notebook
        .submit("(select (?t :rec/seen* ?x :in _))")
        .await?
        .0;
    rows.sort();
    assert_eq!(
        rows,
        [
            r#"(r:1 :rec/seen* "memory")"#,
            r#"(r:1 :rec/seen* "session")"#
        ]
    );
    Ok(())
}

/// A member written `:in _` reads every layer in each form a definition
/// takes, read in the primary: a `deduce`, a view, a member that is a
/// concept, a record read by its members, and an entry of a keyed
/// relation. Each holds a value in the primary and a newer one in the
/// session.
#[dialog_common::test]
async fn it_reads_every_layer_in_each_form_of_a_definition() -> Result<()> {
    let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
    let declared = format!(
        "{DECLARED}
         (claim (:todo/seen text) :app.todo/seen)
         (claim (:todo/page {{:html any}}) :app.todo/page)
         (claim (:rec/one {{:a text :b text}}) :app.rec/one)
         (claim (:rec/keyed {{text text}}) :app.rec.keyed)"
    );
    notebook
        .submit(&format!(
            r#"{declared}
               (assert (todo:1 :todo/title "memory"))
               (assert (todo:1 :todo/title "session" :in :session))
               (assert (todo:1 :rec/one {{:a "memory" :b "b"}}))
               (assert (todo:1 :rec/one {{:a "session" :b "b"}} :in :session))
               (assert (todo:1 :rec/keyed {{"k" "memory"}}))
               (assert (todo:1 :rec/keyed {{"k" "session"}} :in :session))"#
        ))
        .await?;
    let mut wrong = Vec::new();
    for (definition, read) in [
        (
            "(deduce (?t :todo/seen ?x) (?t :todo/title ?x :in _))",
            "(?t :todo/seen ?x :in :memory)",
        ),
        (
            "(view/html (?t :todo/page [:p ?x]) (?t :todo/title ?x :in _))",
            "(?t :todo/page {:html ?x} :in :memory)",
        ),
        (
            "(concept (?t :todo/outer {:title ?x}) (?t :todo/one {:title ?x} :in _))",
            "(?t :todo/outer {:title ?x} :in :memory)",
        ),
        (
            "(concept (?t :rec/part {:part ?x}) (?t :rec/one {:a ?x :b _} :in _))",
            "(?t :rec/part {:part ?x} :in :memory)",
        ),
        (
            r#"(concept (?t :rec/entry {:entry ?x}) (?t :rec/keyed {"k" ?x} :in _))"#,
            "(?t :rec/entry {:entry ?x} :in :memory)",
        ),
    ] {
        notebook.submit(&format!("{declared} {definition}")).await?;
        let (rows, _) = notebook
            .submit(&format!("{declared} (select {read})"))
            .await?;
        if rows.len() != 1 || !rows[0].contains("\"session\"") {
            wrong.push(format!("{definition}: {rows:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A concept's declaration as data gives each line its layer as written:
/// `_` for a member of every layer, a layer's name, a variable, and none
/// where the member names none.
#[dialog_common::test]
fn it_declares_a_concepts_line_in_the_layer_it_is_written_in() -> Result<()> {
    use dialog_notation::{Analyzer, Declaration, check};
    let layer = |said: &str| -> Result<Option<String>> {
        let checked = check(
            &mut Analyzer::new()?,
            &format!(
                "{DECLARED} (concept (?t :todo/said* {{:title ?x}}) (?t :todo/title ?x{said}))"
            ),
        );
        anyhow::ensure!(checked.refusals().count() == 0, "{said}: refused");
        match checked.declarations().last() {
            Some(Declaration::Concept(concept)) => Ok(concept.lines[0].layer.clone()),
            other => Err(anyhow::anyhow!("a concept last: {other:?}")),
        }
    };
    assert_eq!(layer("")?, None);
    assert_eq!(layer(" :in _")?.as_deref(), Some("_"));
    assert_eq!(layer(" :in :session")?.as_deref(), Some("session"));
    assert_eq!(layer(" :in ?l")?.as_deref(), Some("?l"));
    Ok(())
}

/// A member folding in a layer it names folds what that layer holds,
/// whatever layer the definition is read in: `:in _` every layer's tags,
/// `:in :memory` and `:in :session` theirs, under `unless` too. It answered `0`, or no tags,
/// read in the session: the read of the fold's own relation named no
/// layer, so the layer read filled it, which holds no fold.
#[dialog_common::test]
async fn it_folds_a_members_named_layer_in_whatever_layer_is_read() -> Result<()> {
    let declared = "(claim (:todo/title text) :app.todo/title)
        (claim (:todo/tag* text) :app.todo/tag)
        (claim (:todo/goal natural) :app.todo/goal)";
    let mut wrong = Vec::new();
    for (named, count, tags) in [
        (":in _", 3, r#"#{"m" "s1" "s2"}"#),
        (":in :memory", 1, r#"#{"m"}"#),
        (":in :session", 2, r#"#{"s1" "s2"}"#),
    ] {
        let declared = format!(
            "{declared}
             (concept (?t :h/counted {{:n ?n}}) (?t :todo/title _) (?t :todo/tag* (count ?n) {named}))
             (concept (?t :h/tagged {{:s ?s}}) (?t :todo/title _) (?t :todo/tag* (distinct ?s) {named}))
             (concept (?t :h/alone {{:n ?n}}) (?t :todo/tag* (count ?n) {named}))
             (concept (?t :h/short* {{:n ?n}}) (?t :todo/goal ?n :in _)
               (unless (?t :todo/tag* (count ?n) {named})))"
        );
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(&format!(
                r#"{declared}
                   (assert (todo:1 :todo/title "memory"))
                   (assert (todo:1 :todo/title "session" :in :session))
                   (assert (todo:1 :todo/goal {count})) (assert (todo:3 :todo/goal 9))
                   (assert (todo:1 :todo/tag* "m"))
                   (assert (todo:1 :todo/tag* "s1" :in :session))
                   (assert (todo:1 :todo/tag* "s2" :in :session))"#
            ))
            .await?;
        for read in ["", ":in _", ":in :memory", ":in :session"] {
            for (select, expected) in [
                (
                    format!("(select (?t :h/counted {{:n ?n}} {read}))"),
                    vec![format!("(todo:1 :h/counted {{:n {count}}})")],
                ),
                (
                    format!("(select (?t :h/tagged {{:s ?s}} {read}))"),
                    vec![format!("(todo:1 :h/tagged {{:s {tags}}})")],
                ),
                (
                    format!("(select (?t :h/alone {{:n ?n}} {read}))"),
                    vec![format!("(todo:1 :h/alone {{:n {count}}})")],
                ),
                (
                    format!("(select (?t :h/short* {{:n ?n}} {read}))"),
                    vec!["(todo:3 :h/short* {:n 9})".to_string()],
                ),
            ] {
                let rows = notebook.submit(&format!("{declared} {select}")).await?.0;
                if rows != expected {
                    wrong.push(format!("{named}: {select}: {rows:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A member folding and naming no layer folds what the layer the
/// definition is read in holds (#1261): read in a layer it answers what
/// the definition naming that layer in its fold answers, beside another
/// member, alone and under `unless`, and read in a free layer, a fold for
/// each. It answered `0`, or no tags, read in the session: the fold was
/// made once a query, in no layer, and its relation holds nothing there.
#[dialog_common::test]
async fn it_folds_a_member_naming_no_layer_within_the_layer_read() -> Result<()> {
    let concepts = |tail: &str, within: &str| {
        format!(
            "(concept (?t :h/counted{tail}* {{:n ?n}}) (?t :todo/title _) (?t :todo/tag* (count ?n){within}))
             (concept (?t :h/tagged{tail}* {{:s ?s}}) (?t :todo/title _) (?t :todo/tag* (distinct ?s){within}))
             (concept (?t :h/alone{tail}* {{:n ?n}}) (?t :todo/tag* (count ?n){within}))
             (concept (?t :h/most{tail}* {{:n ?n}}) (?t :todo/num* (max ?n){within}))
             (concept (?t :h/least{tail}* {{:n ?n}}) (?t :todo/num* (min ?n){within}))
             (concept (?t :h/short{tail}* {{:n ?n}}) (?t :todo/goal ?n)
               (unless (?t :todo/tag* (count ?n){within})))"
        )
    };
    let declared = format!(
        "(claim (:todo/title text) :app.todo/title)
         (claim (:todo/tag* text) :app.todo/tag)
         (claim (:todo/goal natural) :app.todo/goal)
         (claim (:todo/num* natural) :app.todo/num)
         {} {} {}",
        concepts("", ""),
        concepts("-memory", " :in :memory"),
        concepts("-session", " :in :session"),
    );
    let mut notebook = Notebook::open().await?;
    // `both` is a tag each layer holds: it counts in each.
    notebook
        .submit(&format!(
            r#"{declared}
               (assert (todo:1 :todo/title "memory"))
               (assert (todo:1 :todo/title "session" :in :session))
               (assert (todo:1 :todo/goal 2))
               (assert (todo:1 :todo/goal 3 :in :session))
               (assert (todo:2 :todo/goal 9))
               (assert (todo:2 :todo/goal 9 :in :session))
               (assert (todo:1 :todo/num* 1))
               (assert (todo:1 :todo/num* 5))
               (assert (todo:1 :todo/num* 3 :in :session))
               (assert (todo:1 :todo/num* 9 :in :session))
               (assert (todo:1 :todo/tag* "m"))
               (assert (todo:1 :todo/tag* "both"))
               (assert (todo:1 :todo/tag* "both" :in :session))
               (assert (todo:1 :todo/tag* "s1" :in :session))
               (assert (todo:1 :todo/tag* "s2" :in :session))"#
        ))
        .await?;
    let mut wrong = Vec::new();
    for (concept, field, memory, session, every) in [
        ("counted", "n", "2", "3", "4"),
        (
            "tagged",
            "s",
            r#"#{"both" "m"}"#,
            r#"#{"both" "s1" "s2"}"#,
            r##"#{"both" "m" "s1" "s2"}"##,
        ),
        ("alone", "n", "2", "3", "4"),
        ("most", "n", "5", "9", "9"),
        ("least", "n", "1", "3", "1"),
    ] {
        let row = |value: &str| format!("(todo:1 :h/{concept}* {{:{field} {value}}})");
        for (read, expected) in [
            ("", vec![row(memory)]),
            (" :in :memory", vec![row(memory)]),
            (" :in :session", vec![row(session)]),
            (" :in ?layer", vec![row(memory), row(session)]),
            (" :in _", vec![row(every)]),
        ] {
            let mut rows = notebook
                .submit(&format!(
                    "{declared} (select (?t :h/{concept}* {{:{field} ?v}}{read}))"
                ))
                .await?
                .0;
            rows.sort();
            if rows != expected {
                wrong.push(format!("{concept}{read}: {rows:?}"));
            }
        }
        for layer in ["memory", "session"] {
            let mut answers = Vec::new();
            for tail in ["".to_string(), format!("-{layer}")] {
                let rows = notebook
                    .submit(&format!(
                        "{declared} (select (?t :h/{concept}{tail}* {{:{field} ?v}} :in :{layer}))"
                    ))
                    .await?
                    .0;
                answers.push(
                    rows.join(" ")
                        .replace(&format!("{concept}{tail}*"), concept),
                );
            }
            if answers[0] != answers[1] {
                wrong.push(format!("{concept} in {layer}: {answers:?}"));
            }
        }
    }
    // `todo:1`'s goal is its layer's count, so only `todo:2` is short.
    for (read, times) in [
        ("", 1),
        (" :in :memory", 1),
        (" :in :session", 1),
        (" :in ?layer", 2),
    ] {
        let rows = notebook
            .submit(&format!(
                "{declared} (select (?t :h/short* {{:n ?n}}{read}))"
            ))
            .await?
            .0;
        if rows != vec!["(todo:2 :h/short* {:n 9})".to_string(); times] {
            wrong.push(format!("short{read}: {rows:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A select of a fold read within a layer kept standing follows that
/// layer: a tag the session gains and loses moves the session's count and
/// leaves the primary's, as a select asked anew answers.
#[dialog_common::test]
async fn it_keeps_a_fold_read_within_a_layer_standing() -> Result<()> {
    let declared = "(claim (:todo/tag* text) :app.todo/tag)
        (concept (?t :h/alone* {:n ?n}) (?t :todo/tag* (count ?n)))";
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            r#"{declared} (assert (todo:1 :todo/tag* "m"))
               (assert (todo:1 :todo/tag* "s1" :in :session))"#
        ))
        .await?;
    let env = notebook.operator.clone();
    let live = Live::new(notebook.branch.clone());
    let row = |n: usize| format!("(todo:1 :h/alone* {{:n {n}}})");
    let mut kept = Vec::new();
    for read in ["", ":in :session", ":in ?layer"] {
        let select = format!("{declared} (select (?t :h/alone* {{:n ?n}} {read}))");
        let mut standing = live.standing(notebook.select(&select)?)?;
        let rows = sorted(standing.poll(&env).await?.unwrap_or_default());
        kept.push((read, select, standing, rows));
    }
    let mut wrong = Vec::new();
    for (write, session) in [
        (None, 1),
        (Some(r#"(assert (todo:1 :todo/tag* "s2" :in :session))"#), 2),
        (Some(r#"(assert (todo:1 :todo/tag* "s3" :in :session))"#), 3),
        (
            Some(r#"(retract (todo:1 :todo/tag* "s3" :in :session))"#),
            2,
        ),
        (
            Some(r#"(retract (todo:1 :todo/tag* "s2" :in :session))"#),
            1,
        ),
    ] {
        if let Some(write) = write {
            notebook.submit(&format!("{declared} {write}")).await?;
        }
        for (read, select, standing, rows) in &mut kept {
            if let Some(moved) = standing.poll(&env).await? {
                *rows = sorted(moved);
            }
            let expected = match *read {
                "" => vec![row(1)],
                ":in :session" => vec![row(session)],
                _ => vec![row(1), row(session)],
            };
            let mut anew = notebook.submit(select).await?.0;
            anew.sort();
            if *rows != expected || anew != expected {
                wrong.push(format!("{write:?} {read}: kept {rows:?}, anew {anew:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A rule's premise reading one value a subject `:in ?layer`, a record by
/// its members or an entry of a keyed relation, with `?layer` used
/// nowhere else, reads a row a layer, so an `induce` and an `effect` write
/// a fact for each: they wrote the session's alone, the variable being
/// spelled as every layer's.
#[dialog_common::test]
async fn it_fires_a_rule_for_each_layer_of_a_record_or_an_entry() -> Result<()> {
    let declared = r#"(claim (:rec/one {:a text :b text}) :app.rec/one)
        (claim (:rec/keyed {text text}) :app.rec.keyed)
        (claim (:todo/poke {:item entity}) :app.todo/poke)
        (claim (:todo/seen* text) :app.todo/seen)"#;
    let rule = |form: &str, premise: &str| match form {
        "induce" => format!(
            "(induce {{:when #{{(_ :todo/poke! {{:item ?t}}) {premise}}}
                       :assert #{{(?t :todo/seen* ?x)}}}})"
        ),
        _ => format!(
            "(effect (_ :todo/poke! {{:item ?t}}) :name :app.todo/seeing {premise}
               (assert (?t :todo/seen* ?x)))"
        ),
    };
    let both = [
        r#"(todo:1 :todo/seen* "memory")"#,
        r#"(todo:1 :todo/seen* "session")"#,
    ];
    let mut wrong = Vec::new();
    for form in ["induce", "effect"] {
        for (premise, expected) in [
            ("(?t :rec/one {:a ?x :b _} :in ?layer)", &both[..]),
            (r#"(?t :rec/keyed {"k" ?x} :in ?layer)"#, &both[..]),
            ("(?t :rec/one {:a ?x :b _} :in _)", &both[1..]),
            (r#"(?t :rec/keyed {"k" ?x} :in _)"#, &both[1..]),
        ] {
            let mut notebook = Notebook::open().await?;
            let declared = format!("{declared} {}", rule(form, premise));
            notebook
                .submit(&format!(
                    r#"{declared}
                       (assert (todo:1 :rec/one {{:a "memory" :b "b"}}))
                       (assert (todo:1 :rec/one {{:a "session" :b "b"}} :in :session))
                       (assert (todo:1 :rec/keyed {{"k" "memory"}}))
                       (assert (todo:1 :rec/keyed {{"k" "session"}} :in :session))"#
                ))
                .await?;
            notebook
                .submit(&format!("{declared} (:todo/poke! {{:item todo:1}})"))
                .await?;
            let rows = notebook
                .submit(&format!("{declared} (select (?t :todo/seen* ?x))"))
                .await?
                .0;
            if rows != expected {
                wrong.push(format!("{form} of {premise}: {rows:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A definition of members `:in _` answers what its twin writing every
/// layer out does, one rule for each choice of a layer a member, read in
/// each layer and across them, over facts placed in either layer by a
/// fixed sequence. An `unless` `:in _` is its twin's one a layer.
#[dialog_common::test]
async fn it_answers_as_its_twin_that_writes_out_every_layer() -> Result<()> {
    let layers = [":in :memory", ":in :session"];
    let mut declared = "(claim (:g/a* text) :app.g/a)
        (claim (:g/b* text) :app.g/b)
        (claim (:g/c* text) :app.g/c)
        (claim (:g/any* {:x text :y text}) :app.g/any)
        (claim (:g/twin* {:x text :y text}) :app.g/twin)
        (claim (:g/any-but* text) :app.g/any-but)
        (claim (:g/twin-but* text) :app.g/twin-but)
        (deduce (?t :g/any* {:x ?x :y ?y}) (?t :g/a* ?x :in _) (?t :g/b* ?y :in _))
        (deduce (?t :g/any-but* ?x) (?t :g/a* ?x :in _) (unless (?t :g/c* ?x :in _)))"
        .to_string();
    for a in layers {
        for b in layers {
            declared.push_str(&format!(
                "(deduce (?t :g/twin* {{:x ?x :y ?y}}) (?t :g/a* ?x {a}) (?t :g/b* ?y {b}))"
            ));
        }
        declared.push_str(&format!(
            "(deduce (?t :g/twin-but* ?x) (?t :g/a* ?x {a})
               (unless (?t :g/c* ?x :in :memory)) (unless (?t :g/c* ?x :in :session)))"
        ));
    }
    let mut seed = 0x2545_f491_4f6c_dd1d_u64;
    let mut next = |bound: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed % bound as u64) as usize
    };
    let mut answers = 0;
    for round in 0..6 {
        let mut notebook = Notebook::open().await?;
        let facts: String = (0..12)
            .map(|_| {
                format!(
                    "(assert (n:{} :g/{}* \"{}\" {}))",
                    next(3),
                    ["a", "b", "c"][next(3)],
                    next(3),
                    layers[next(2)]
                )
            })
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        notebook.submit(&format!("{declared} {facts}")).await?;
        for read in ["", ":in _", ":in :memory", ":in :session"] {
            for (relation, value) in [("", "{:x ?x :y ?y}"), ("-but", "?x")] {
                let mut rows = async |named: &str| -> Result<Vec<String>> {
                    let select = format!("(select (?t :g/{named}{relation}* {value} {read}))");
                    Ok(notebook.submit(&format!("{declared} {select}")).await?.0)
                };
                let twin: Vec<String> = rows("twin")
                    .await?
                    .iter()
                    .map(|row| row.replace(":g/twin", ":g/any"))
                    .collect();
                let any = rows("any").await?;
                assert_eq!(any, twin, "round {round}, {relation} read {read}: {facts}");
                answers += any.len();
            }
        }
    }
    assert!(answers > 50, "the facts join: {answers} rows");
    Ok(())
}
