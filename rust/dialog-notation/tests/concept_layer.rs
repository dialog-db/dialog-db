//! Which layers the members of a concept read, however the concept is read:
//! the primary where a member names no layer (the maintainer's rule, #1261),
//! the layer it names, and every layer where it says `:in _` (#1139),
//! optional, folded, under `unless`, on a cycle of rules, and at any depth
//! alike. What a concept whose head names no layer answers is in the
//! primary, so a read of it naming no layer, one naming `:memory` and one
//! `:in _` answer the same, and one naming another layer finds nothing
//! (`definition_layer`).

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
const DECLARED: &str = r#"(concept :todo/title :the app.todo/title :as text)
(concept :todo/flag :the app.todo/flag :as text)
(concept :todo/one :the app.todo/one :as {:title text})
(rule (deduce (?t :todo/one {:title ?x})) (?t :todo/title ?x))
(concept :todo/many :the app.todo/many :as {:title text})
(rule (deduce (?t :todo/many* {:title ?x})) (?t :todo/title ?x))"#;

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

/// Each way a read finds what a concept answers.
const READS: [&str; 3] = ["", " :in :memory", " :in _"];

/// [`titled`], a flag beside in the session alone.
async fn flagged() -> Result<Notebook> {
    let mut notebook = titled().await?;
    notebook
        .submit(&format!(
            r#"{DECLARED} (assert (todo:1 :todo/flag "on" :in :session))"#
        ))
        .await?;
    Ok(notebook)
}

/// A member naming no layer reads the primary's title though the session
/// holds a newer one, unstarred and starred, and through concepts of the
/// concept.
#[dialog_common::test]
async fn it_reads_a_member_naming_no_layer_in_the_primary() -> Result<()> {
    let nested = "(concept :todo/outer :the app.todo/outer :as {:title any})
                  (rule (deduce (?t :todo/outer {:title ?x})) (?t :todo/one {:title ?x}))
                  (concept :todo/outermost :the app.todo/outermost :as {:title any})
                  (rule (deduce (?t :todo/outermost* {:title ?x})) (?t :todo/outer {:title ?x} :in _))";
    for concept in ["one", "many*", "outer", "outermost*"] {
        for read in READS {
            assert_eq!(
                answered(&format!(
                    "{nested} (select (?t :todo/{concept} {{:title ?x}}{read}))"
                ))
                .await?,
                [format!(r#"(todo:1 :todo/{concept} {{:title "memory"}})"#)],
                "{read}"
            );
        }
    }
    Ok(())
}

/// A member read `:in ?layer`, the layer in the concept's head, answers
/// each title beside the layer that stores it.
#[dialog_common::test]
async fn it_binds_the_layer_a_member_is_read_in() -> Result<()> {
    for read in READS {
        assert_eq!(
            answered(&format!(
                "{PLACED} (select (?t :todo/placed* {{:title ?x :layer ?l}}{read}))"
            ))
            .await?,
            [
                r#"(todo:1 :todo/placed* {:layer :memory :title "memory"})"#,
                r#"(todo:1 :todo/placed* {:layer :session :title "session"})"#
            ],
            "{read}"
        );
    }
    Ok(())
}

/// A concept of each title and the layer that stores it.
const PLACED: &str = "(concept :todo/placed :the app.todo/placed :as {:layer any :title text})
     (rule (deduce (?t :todo/placed* {:title ?x :layer ?layer})) (?t :todo/title ?x :in ?layer))";

/// A member naming its own layer reads it beside one naming none: the
/// primary's title beside the session's flag. A flag in no layer the member
/// names answers nothing.
#[dialog_common::test]
async fn it_keeps_the_layer_a_member_names() -> Result<()> {
    for read in READS {
        for (layer, rows) in [
            (
                ":session",
                vec![r#"(todo:1 :todo/flagged* {:flag "on" :title "memory"})"#],
            ),
            (":memory", vec![]),
        ] {
            assert_eq!(
                answered_on(
                    &mut flagged().await?,
                    &format!(
                        "(concept :todo/flagged :the app.todo/flagged :as {{:flag text :title text}})
                         (rule (deduce (?t :todo/flagged* {{:title ?x :flag ?f}}))
                           (?t :todo/title ?x) (?t :todo/flag ?f :in {layer}))
                         (select (?t :todo/flagged* {{:title ?x :flag ?f}}{read}))"
                    )
                )
                .await?,
                rows,
                "a flag in {layer}, read{read}"
            );
        }
    }
    Ok(())
}

/// An optional member naming no layer reads the primary, where the flag the
/// session holds is absent, written before the title or after it, the
/// entity bound by the read or not.
#[dialog_common::test]
async fn it_reads_an_optional_member_in_the_primary() -> Result<()> {
    let (title, flag) = ("(?t :todo/title ?x)", "(?t :todo/flag (option ?f))");
    for body in [format!("{title} {flag}"), format!("{flag} {title}")] {
        for entity in ["?t", "todo:1"] {
            for read in READS {
                assert_eq!(
                    answered_on(
                        &mut flagged().await?,
                        &format!(
                            "(concept :todo/maybe :the app.todo/maybe :as {{:flag (option text) :title text}})
                             (rule (deduce (?t :todo/maybe* {{:title ?x :flag (option ?f)}})) {body})
                             (select ({entity} :todo/maybe* {{:title ?x :flag (option ?f)}}{read}))"
                        )
                    )
                    .await?,
                    [r#"(todo:1 :todo/maybe* {:title "memory"})"#],
                    "{body}, {entity} read{read}"
                );
            }
        }
    }
    Ok(())
}

/// A member under `unless` naming no layer is tested in the primary, where
/// no flag hides the title, and one naming the session there, where one
/// does, beside an optional member too.
#[dialog_common::test]
async fn it_tests_a_negated_member_in_the_layer_it_says() -> Result<()> {
    for (within, rows) in [
        ("", vec![r#"(todo:1 :todo/unflagged* {:title "memory"})"#]),
        (
            " :in :memory",
            vec![r#"(todo:1 :todo/unflagged* {:title "memory"})"#],
        ),
        (" :in :session", vec![]),
        (" :in _", vec![]),
    ] {
        for beside in ["", "(?t :todo/flag (option ?f))"] {
            for read in READS {
                assert_eq!(
                    answered_on(
                        &mut flagged().await?,
                        &format!(
                            "(concept :todo/unflagged :the app.todo/unflagged :as {{:title text}})
                             (rule (deduce (?t :todo/unflagged* {{:title ?x}}))
                               (?t :todo/title ?x) {beside} (unless (?t :todo/flag _{within})))
                             (select (?t :todo/unflagged* {{:title ?x}}{read}))"
                        )
                    )
                    .await?,
                    rows,
                    "unless{within}, beside {beside:?}, read{read}"
                );
            }
        }
    }
    Ok(())
}

/// A member written `:in _` reads in any layer however the concept is read,
/// so it answers the title of each.
#[dialog_common::test]
async fn it_reads_a_member_written_in_every_layer_across_them() -> Result<()> {
    let any = "(concept :todo/any :the app.todo/any :as {:title text})
               (rule (deduce (?t :todo/any* {:title ?x})) (?t :todo/title ?x :in _))";
    for layer in READS {
        assert_eq!(
            answered(&format!(
                "{any} (select (?t :todo/any* {{:title ?x}}{layer}))"
            ))
            .await?,
            [
                r#"(todo:1 :todo/any* {:title "memory"})"#,
                r#"(todo:1 :todo/any* {:title "session"})"#
            ],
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
            "(concept :todo/plain :the app.todo/plain :as {{:title text}})
             (rule (deduce (?t :todo/plain* {{:title ?x}})) (?t :todo/title ?x) (unless (?t :todo/flag _ {flag})))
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
            "(concept :todo/shown :the app.todo/shown :as {{:flag (option text) :title text}})
             (rule (deduce (?t :todo/shown* {{:title ?x :flag (option ?f)}})) (?t :todo/title ?x) (?t :todo/flag (option ?f) {flag}))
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

/// The graph the tests of a recursion read: edges from `node:a` to `node:b`
/// and on to `node:c` in the primary and to `node:d` in the session, and
/// from `node:z` to `node:a` in the session.
async fn graphed() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept :g/edge :the xyz.g/edge :as entity)
               (concept :g/name :the xyz.g/name :as text)
               (assert (node:a :g/edge* node:b))
               (assert (node:b :g/edge* node:c))
               (assert (node:c :g/edge* node:d :in :session))
               (assert (node:z :g/edge* node:a :in :session))
               (assert (node:a :g/name "A"))
               (assert (node:a :g/name "A2" :in :session))"#,
        )
        .await?;
    Ok(notebook)
}

/// What a node reaches is derived on a cycle of rules, and each premise of
/// it reads the layer it says: the first edge of a path and each next one
/// in the primary where the premise names no layer, in every one where it
/// is `:in _`, and in the session `:in :session`. The reads of the cycle's
/// own relation find what is derived whichever layers it is derived from,
/// written with no layer, `:in :memory` or `:in _`.
#[dialog_common::test]
async fn it_reads_each_premise_of_a_recursion_in_the_layer_it_says() -> Result<()> {
    for own in READS {
        for (first, next, reached) in [
            ("", "", vec!["a b", "a c", "b c"]),
            ("", " :in _", vec!["a b", "a c", "a d", "b c", "b d"]),
            (
                " :in _",
                "",
                vec!["a b", "a c", "b c", "c d", "z a", "z b", "z c"],
            ),
            (
                " :in _",
                " :in _",
                vec![
                    "a b", "a c", "a d", "b c", "b d", "c d", "z a", "z b", "z c", "z d",
                ],
            ),
            (" :in :session", "", vec!["c d", "z a", "z b", "z c"]),
            ("", " :in :session", vec!["a b", "b c", "b d"]),
        ] {
            let graph = format!(
                "(concept :g/reach :the xyz.g/reach :as {{:to entity}})
                 (rule (deduce (?x :g/reach* {{:to ?y}})) (?x :g/edge* ?y{first}))
                 (rule (deduce (?x :g/reach* {{:to ?z}})) (?x :g/reach* {{:to ?y}}{own}) (?y :g/edge* ?z{next}))
                 (concept :g/named :the xyz.g/named :as {{:name text :to any}})
                 (rule (deduce (?x :g/named* {{:to ?y :name ?n}})) (?x :g/reach* {{:to ?y}}) (?x :g/name ?n))"
            );
            let said = format!("first{first}, next{next}, own{own}");
            let mut notebook = graphed().await?;
            for read in READS {
                let (rows, diagnostics) = notebook
                    .submit(&format!("{graph} (select (?x :g/reach* {{:to ?y}}{read}))"))
                    .await?;
                assert!(diagnostics.is_empty(), "{said}: {diagnostics:?}");
                let expected: Vec<String> = reached
                    .iter()
                    .filter_map(|pair| pair.split_once(' '))
                    .map(|(from, to)| format!("(node:{from} :g/reach* {{:to node:{to}}})"))
                    .collect();
                assert_eq!(rows, expected, "{said}, read{read}");
            }
            let rows = notebook
                .submit(&format!(
                    "{graph} (select (?x :g/named* {{:to ?y :name ?n}}))"
                ))
                .await?
                .0;
            let named = reached.iter().filter(|pair| pair.starts_with('a')).count();
            assert_eq!(rows.len(), named, "{said}: {rows:?}");
            assert!(
                rows.iter().all(|row| row.contains(r#""A""#)),
                "{said}: {rows:?}"
            );
        }
    }
    Ok(())
}

/// Every pair `:g/reach*` answers a read naming `within` over `stored`, a
/// pair and whether it is in the session, where
/// `reach(x, z) :- reach(x, y) left, reach(y, z) right`.
fn reached(
    stored: &BTreeSet<(char, char, bool)>,
    left: &str,
    right: &str,
    within: &str,
) -> BTreeSet<(char, char)> {
    let mut derived = BTreeSet::new();
    let found = |derived: &BTreeSet<(char, char)>, within: &str| {
        let mut found: BTreeSet<(char, char)> = stored
            .iter()
            .filter(|(_, _, session)| match within {
                " :in _" => true,
                " :in :session" => *session,
                _ => !session,
            })
            .map(|(from, to, _)| (*from, *to))
            .collect();
        if within != " :in :session" {
            found.extend(derived);
        }
        found
    };
    loop {
        let (firsts, seconds) = (found(&derived, left), found(&derived, right));
        let before = derived.len();
        for (from, by) in &firsts {
            derived.extend(
                seconds
                    .iter()
                    .filter(|(at, _)| at == by)
                    .map(|(_, to)| (*from, *to)),
            );
        }
        if derived.len() == before {
            return found(&derived, within);
        }
    }
}

/// A relation a cycle of rules derives that stores facts too: each premise
/// of the cycle finds the stored ones of the layers it reads, beside every
/// derived one unless it names another layer than the primary, so two
/// premises of one cycle reading different layers each find their own. Asked
/// anew and kept current, over facts written and taken back.
#[dialog_common::test]
async fn it_reads_the_stored_facts_of_a_recursive_relation_by_layer() -> Result<()> {
    let within = ["", " :in :memory", " :in _", " :in :session"];
    let changes = [
        ("assert", 'a', 'b', false),
        ("assert", 'c', 'd', true),
        ("assert", 'b', 'c', false),
        ("assert", 'z', 'a', true),
        ("assert", 'b', 'c', true),
        ("retract", 'b', 'c', false),
        ("retract", 'z', 'a', true),
        ("assert", 'b', 'c', false),
    ];
    for left in within {
        for right in within {
            let mut notebook = Notebook::open().await?;
            notebook
                .submit(&format!(
                    "(concept :g/reach :the xyz.g/reach :as entity)
                     (rule (deduce (?x :g/reach* ?z)) (?x :g/reach* ?y{left}) (?y :g/reach* ?z{right}))"
                ))
                .await?;
            let env = notebook.operator.clone();
            let live = Live::new(notebook.branch.clone());
            let mut standing = live.standing(notebook.select("(select (?x :g/reach* ?y))")?)?;
            let mut kept = standing.poll(&env).await?.unwrap_or_default();
            let mut stored = BTreeSet::new();
            for (form, from, to, session) in changes {
                let layer = if session { " :in :session" } else { "" };
                notebook
                    .submit(&format!("({form} (n:{from} :g/reach* n:{to}{layer}))"))
                    .await?;
                match form {
                    "assert" => stored.insert((from, to, session)),
                    _ => stored.remove(&(from, to, session)),
                };
                let said = format!("left{left}, right{right} over {stored:?}");
                for read in within {
                    let rows = notebook
                        .submit(&format!("(select (?x :g/reach* ?y{read}))"))
                        .await?
                        .0;
                    let expected: Vec<String> = reached(&stored, left, right, read)
                        .iter()
                        .map(|(from, to)| format!("(n:{from} :g/reach* n:{to})"))
                        .collect();
                    assert_eq!(rows, expected, "{said}, read{read}");
                    if read.is_empty() {
                        if let Some(answers) = standing.poll(&env).await? {
                            kept = answers;
                        }
                        assert_eq!(sorted(kept.clone()), expected, "kept: {said}");
                    }
                }
            }
        }
    }
    Ok(())
}

/// A select of a concept of each layer's title kept standing follows a
/// change of one layer's value: the session's title rewritten moves its row alone,
/// and the answers are what a select asked once answers.
#[dialog_common::test]
async fn it_keeps_a_concept_read_in_each_layer_standing() -> Result<()> {
    let mut notebook = titled().await?;
    notebook.submit(&format!("{DECLARED} {PLACED}")).await?;
    let select = &format!("{PLACED} (select (?t :todo/placed* {{:title ?x :layer ?l}}))");
    let live = Live::new(notebook.branch.clone());
    let mut standing = live.standing(notebook.select(&format!("{DECLARED} {select}"))?)?;
    let env = notebook.operator.clone();
    let first = standing.poll(&env).await?.unwrap_or_default();
    assert_eq!(
        sorted(first),
        [
            r#"(todo:1 :todo/placed* {:layer :memory :title "memory"})"#,
            r#"(todo:1 :todo/placed* {:layer :session :title "session"})"#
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
            r#"(todo:1 :todo/placed* {:layer :memory :title "memory"})"#,
            r#"(todo:1 :todo/placed* {:layer :session :title "rewritten"})"#
        ]
    );
    assert_eq!(
        answered_on(&mut notebook, select).await?,
        [
            r#"(todo:1 :todo/placed* {:layer :memory :title "memory"})"#,
            r#"(todo:1 :todo/placed* {:layer :session :title "rewritten"})"#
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
            r#"(todo:1 :todo/placed* {:layer :memory :title "primary"})"#,
            r#"(todo:1 :todo/placed* {:layer :session :title "rewritten"})"#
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
    let declared = "(concept :rec/one :the app.rec/one :as {:a text :b text})
        (concept :rec/seen :the app.rec/seen :as text)";
    notebook
        .submit(&format!(
            r#"{declared}
               (rule (deduce (?t :rec/seen* ?x)) (?t :rec/one {{:a ?x :b _}} :in ?layer))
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

/// A member written `:in _` reads in any layer in each form a definition
/// takes: a `deduce`, a view, a record read by its members, and an entry of a keyed
/// relation. Each holds a value in the primary and a newer one in the
/// session.
#[dialog_common::test]
async fn it_reads_every_layer_in_each_form_of_a_definition() -> Result<()> {
    let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
    let declared = format!(
        "{DECLARED}
         (concept :todo/seen :the app.todo/seen :as text)
         (concept :todo/page :the app.todo/page :as {{:html any}})
         (concept :rec/one :the app.rec/one :as {{:a text :b text}})
         (concept :rec/keyed :the app.rec.keyed :as {{text text}})"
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
            "(rule (deduce (?t :todo/seen* ?x)) (?t :todo/title ?x :in _))",
            "(?t :todo/seen* ?x :in :memory)",
        ),
        (
            "(view/html (?t :todo/page [:ul ... (distinct [:li ?x])]) (?t :todo/title _ :in _) (?t :todo/title ?x :in _))",
            "(?t :todo/page {:html ?x} :in :memory)",
        ),
        (
            "(concept :rec/part :the app.rec/part :as {:part text})
             (rule (deduce (?t :rec/part* {:part ?x})) (?t :rec/one {:a ?x :b _} :in _))",
            "(?t :rec/part* {:part ?x} :in :memory)",
        ),
        (
            r#"(concept :rec/entry :the app.rec/entry :as {:entry text})
               (rule (deduce (?t :rec/entry* {:entry ?x})) (?t :rec/keyed {"k" ?x} :in _))"#,
            "(?t :rec/entry* {:entry ?x} :in :memory)",
        ),
    ] {
        notebook.submit(&format!("{declared} {definition}")).await?;
        let (rows, _) = notebook
            .submit(&format!("{declared} (select {read})"))
            .await?;
        let rows = rows.join(" ");
        if !rows.contains("\"memory\"") || !rows.contains("\"session\"") {
            wrong.push(format!("{definition}: {rows:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A concept's declaration as data gives each line its layer as written:
/// `_` for a member of every layer, a layer's name, a variable, and the
/// primary's where the member names none.
#[dialog_common::test]
fn it_declares_a_concepts_line_in_the_layer_it_is_written_in() -> Result<()> {
    use dialog_notation::compiler::check;
    use dialog_notation::{Analyzer, Declaration};
    let layer = |said: &str| -> Result<Option<String>> {
        let checked = check(
            &Analyzer::new()?,
            &format!(
                "{DECLARED} (concept :todo/said :the app.todo/said :as {{:title text}})
                            (rule (deduce (?t :todo/said* {{:title ?x}})) (?t :todo/title ?x{said}))"
            ),
        );
        anyhow::ensure!(checked.refusals().count() == 0, "{said}: refused");
        match checked.declarations().last() {
            Some(Declaration::Concept(concept)) => Ok(concept.lines[0].layer.clone()),
            other => Err(anyhow::anyhow!("a concept last: {other:?}")),
        }
    };
    assert_eq!(layer("")?.as_deref(), Some("memory"));
    assert_eq!(layer(" :in _")?.as_deref(), Some("_"));
    assert_eq!(layer(" :in :session")?.as_deref(), Some("session"));
    assert_eq!(layer(" :in ?l")?.as_deref(), Some("?l"));
    Ok(())
}

/// A member folding in a layer it names folds what that layer holds,
/// however the definition is read: `:in _` every layer's tags, `:in
/// :memory` and `:in :session` theirs, under `unless` too.
#[dialog_common::test]
async fn it_folds_a_member_in_the_layer_it_names() -> Result<()> {
    let declared = "(concept :todo/title :the app.todo/title :as text)
        (concept :todo/tag :the app.todo/tag :as text)
        (concept :todo/goal :the app.todo/goal :as natural)";
    let mut wrong = Vec::new();
    for (named, count, tags) in [
        (":in _", 3, r#"#{"m" "s1" "s2"}"#),
        (":in :memory", 1, r#"#{"m"}"#),
        (":in :session", 2, r#"#{"s1" "s2"}"#),
    ] {
        let declared = format!(
            "{declared}
             (concept :h/counted :the app.h/counted :as {{:n any}})
             (concept :h/tagged :the app.h/tagged :as {{:s any}})
             (concept :h/alone :the app.h/alone :as {{:n any}})
             (concept :h/short :the app.h/short :as {{:n any}})
             (rule (deduce (?t :h/counted {{:n ?n}})) (?t :todo/title _) (?t :todo/tag* ?each {named}) (?n = (count ?each)))
             (rule (deduce (?t :h/tagged {{:s ?s}})) (?t :todo/title _) (?t :todo/tag* ?each {named}) (?s = (distinct ?each)))
             (rule (deduce (?t :h/alone {{:n ?n}})) (?t :todo/tag* _ {named}) (?t :todo/tag* ?each {named}) (?n = (count ?each)))
             (rule (deduce (?t :h/short* {{:n ?n}})) (?t :todo/goal ?n :in _)
               (?t :todo/tag* ?each {named}) (?c = (count ?each)) (unless (?c = ?n)))"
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
        for read in READS {
            for (select, expected) in [
                (
                    format!("(select (?t :h/counted {{:n ?n}}{read}))"),
                    vec![format!("(todo:1 :h/counted {{:n {count}}})")],
                ),
                (
                    format!("(select (?t :h/tagged {{:s ?s}}{read}))"),
                    vec![format!("(todo:1 :h/tagged {{:s {tags}}})")],
                ),
                (
                    format!("(select (?t :h/alone {{:n ?n}}{read}))"),
                    vec![format!("(todo:1 :h/alone {{:n {count}}})")],
                ),
                (
                    format!("(select (?t :h/short* {{:n ?n}}{read}))"),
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

/// A rule's premise reading one value a subject `:in ?layer`, a record by
/// its members or an entry of a keyed relation, with `?layer` used
/// nowhere else, reads a row a layer, and so does one `:in _`: an `induce`
/// and a `rule` write a fact for each.
#[dialog_common::test]
async fn it_fires_a_rule_for_each_layer_of_a_record_or_an_entry() -> Result<()> {
    let declared = r#"(concept :rec/one :the app.rec/one :as {:a text :b text})
        (concept :rec/keyed :the app.rec.keyed :as {text text})
        (concept :todo/poke :the app.todo/poke :as {:item entity})
        (concept :todo/seen :the app.todo/seen :as text)"#;
    let rule = |form: &str, premise: &str| match form {
        "induce" => format!(
            "(induce {{:when #{{(_ :todo/poke! {{:item ?t}}) {premise}}}
                       :assert #{{(?t :todo/seen* ?x)}}}})"
        ),
        _ => format!(
            "(rule (_ :todo/poke! {{:item ?t}}) @name :app.todo/seeing {premise}
               (assert (?t :todo/seen* ?x)))"
        ),
    };
    let both = [
        r#"(todo:1 :todo/seen* "memory")"#,
        r#"(todo:1 :todo/seen* "session")"#,
    ];
    let mut wrong = Vec::new();
    for form in ["induce", "effect"] {
        for premise in [
            "(?t :rec/one {:a ?x :b _} :in ?layer)",
            r#"(?t :rec/keyed {"k" ?x} :in ?layer)"#,
            "(?t :rec/one {:a ?x :b _} :in _)",
            r#"(?t :rec/keyed {"k" ?x} :in _)"#,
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
            if rows != both {
                wrong.push(format!("{form} of {premise}: {rows:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A definition of members `:in _` answers what its twin writing every
/// layer out does, one rule for each choice of a layer a member, over facts
/// placed in either layer by a
/// fixed sequence. An `unless` `:in _` is its twin's one a layer.
#[dialog_common::test]
async fn it_answers_as_its_twin_that_writes_out_every_layer() -> Result<()> {
    let layers = [":in :memory", ":in :session"];
    let mut declared = "(concept :g/a :the app.g/a :as text)
        (concept :g/b :the app.g/b :as text)
        (concept :g/c :the app.g/c :as text)
        (concept :g/any :the app.g/any :as {:x text :y text})
        (concept :g/twin :the app.g/twin :as {:x text :y text})
        (concept :g/any-but :the app.g/any-but :as text)
        (concept :g/twin-but :the app.g/twin-but :as text)
        (rule (deduce (?t :g/any* {:x ?x :y ?y})) (?t :g/a* ?x :in _) (?t :g/b* ?y :in _))
        (rule (deduce (?t :g/any-but* ?x)) (?t :g/a* ?x :in _) (unless (?t :g/c* ?x :in _)))"
        .to_string();
    for a in layers {
        for b in layers {
            declared.push_str(&format!(
                "(rule (deduce (?t :g/twin* {{:x ?x :y ?y}})) (?t :g/a* ?x {a}) (?t :g/b* ?y {b}))"
            ));
        }
        declared.push_str(&format!(
            "(rule (deduce (?t :g/twin-but* ?x)) (?t :g/a* ?x {a})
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
        for read in READS {
            for (relation, value) in [("", "{:x ?x :y ?y}"), ("-but", "?x")] {
                let mut rows = async |named: &str| -> Result<Vec<String>> {
                    let select = format!("(select (?t :g/{named}{relation}* {value}{read}))");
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
