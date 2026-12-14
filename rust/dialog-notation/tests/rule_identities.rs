//! A form that does not repeat a part of its markup compiles to the
//! rules it compiled to before a form could stand for several: each
//! fixture's rules are kept under the entities they were kept under
//! before a `view` that repeats was split into two rules (recorded on
//! `feat/notation-lists` at the merge of `feat/notation-engine`,
//! `3d3eb404`, before the split was built). The notebook fixture's were
//! recorded again when its domain was renamed to `xyz.example.notebook`:
//! a rule's identity is of the names it reads and writes. The todo
//! fixture's two rules that make an entity with `(:id …)` were recorded
//! again when `(:id …)` came to derive its entity as the engine's
//! `entity/from` does, from the record of its parts: their bodies hold
//! that derivation. Every fixture's were recorded again when a layer
//! came to be what its name says: a command's layer is `channel:`, not
//! `control:`, and a write naming no layer names the primary,
//! `memory:`, not the retired `active:`; the layers a rule names are part
//! of its identity.
//! The paged query fixtures' were recorded again when their query views
//! moved to the view form (stage 5 of
//! `design/views/differential-subscriptions.md`): a view stores no rule,
//! and the lists are a keyed collection one deduction concludes. Its
//! second deduction, `list:messages` keyed by each message's text
//! `:message/at`, was restored with the list it fills.
//! The rules that read or write a command were recorded again when a
//! command's claim came to hold one value an invocation, `claim/one`, in
//! place of `claim/many` (C34): the selector a rule reads through is
//! part of its identity.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Step, check};

/// The haiku todo list's view of a list as it was written before the
/// split: the deduction folding the rows and the view reading them, two
/// forms written by hand.
const HAND_WRITTEN: &str = r#"(claim (:list/rows any) {:the :app.list/rows :cardinality :one})
(deduce {:when   #{(?list :list/item {?position ?todo})
                   (?todo :todo/title ?title :todo/status ?status)
                   (?row = [:li [:span ?status] ?title])}
         :assert #{(?list :list/rows (list ?row by: ?position))}})
(claim (:list/view {:html any}) {:the :app.list/view})
(view/html (?list :list/view ?view)
  (?list :list/rows ?rows)
  (?view = [:ul ?rows]))
(command (:todo/remove {:list entity :position text}) {:the :app.todo/remove})
(induce {:when    #{(_ :todo/remove {:list ?list :position ?position})
                    (?list :list/item {?position ?todo})}
         :retract #{(?list :list/item {?position ?todo})}})"#;

/// Each fixture document, by name.
fn documents() -> Vec<(&'static str, String)> {
    let fixture = |name: &str| -> String {
        match name {
            "grocery" => include_str!("fixtures/grocery.clj").into(),
            "haiku-todo" => include_str!("fixtures/haiku-todo.clj").into(),
            "todo" => include_str!("fixtures/todo.clj").into(),
            "done" => include_str!("fixtures/done.clj").into(),
            "core" => include_str!("fixtures/core.clj").into(),
            "notebook" => include_str!("fixtures/notebook.clj").into(),
            "notebook-views" => include_str!("fixtures/notebook-views.clj").into(),
            "table" => include_str!("fixtures/table.clj").into(),
            "table-views" => include_str!("fixtures/table-views.clj").into(),
            "paged-query" => include_str!("fixtures/paged-query.clj").into(),
            "paged-query-lists" => include_str!("fixtures/paged-query-lists.clj").into(),
            other => panic!("no fixture {other}"),
        }
    };
    vec![
        ("grocery", fixture("grocery")),
        ("haiku-todo", fixture("haiku-todo")),
        (
            "haiku-todo, hand-written list",
            format!("{}\n{HAND_WRITTEN}", fixture("haiku-todo")),
        ),
        ("todo", format!("{}\n{}", fixture("todo"), fixture("done"))),
        (
            "notebook",
            format!(
                "{}\n{}\n{}",
                fixture("core"),
                fixture("notebook"),
                fixture("notebook-views")
            ),
        ),
        (
            "table",
            format!("{}\n{}", fixture("table"), fixture("table-views")),
        ),
        (
            "paged-query",
            format!(
                "{}\n{}",
                fixture("paged-query"),
                fixture("paged-query-lists")
            ),
        ),
    ]
}

/// The entities of the rules `text` compiles to, in order, each line
/// `deduce rule:…` or `induce rule:…`; or what refused it.
fn identities(text: &str) -> Result<Vec<String>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        return Ok(vec![format!("refused: {}", refused.message)]);
    }
    Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(format!("deduce {}", rule.this())),
            Step::Induce(rule) => Some(format!("induce {}", rule.this())),
            _ => None,
        })
        .collect())
}

/// What each fixture compiled to before the split, as [`identities`]
/// gives it, but the rules of its views: a view is kept as a shape, and
/// stores no rule. The grocery list's are those of its item declared
/// one of each item, `:cardinality :one`, as a view that shows its fields
/// needs: the rules read and assert `claim/one` of it.
const BEFORE: &[(&str, &[&str])] = &[
    (
        "grocery",
        &[
            "deduce rule:Hhkk4PePpUbF3QabKvHqVWuHLxiWcG5WHpWrHRznsAhQ",
            "induce rule:Be38Z7rhqWNHacS5c9TxC1EmFpNwuVzwVmkkSGZ7ThLL",
        ],
    ),
    (
        "haiku-todo",
        &[
            "deduce rule:FzhLNQ5B8AnbxwQKpt2XcZXtBvgYDRcfiFtxfbyZhu45",
            "deduce rule:87jM99si9XA8Nu69y6vuSLWyC6xCPN8btKbaL4yuohfZ",
            "induce rule:9yhyuf1eEniJjNso1xkKngUSnWNpwBGBjbd2HQNdYzEp",
            "induce rule:Fhko5SJWn8jXDGkMJ49MBwFogiiCBUWXfNhMYbzkXnUE",
            "induce rule:CJ3yE9CuLcVcYGWV2nndwAi5zXFZdFFJbzScXr4k8nu8",
        ],
    ),
    (
        "haiku-todo, hand-written list",
        &[
            "deduce rule:FzhLNQ5B8AnbxwQKpt2XcZXtBvgYDRcfiFtxfbyZhu45",
            "deduce rule:87jM99si9XA8Nu69y6vuSLWyC6xCPN8btKbaL4yuohfZ",
            "induce rule:9yhyuf1eEniJjNso1xkKngUSnWNpwBGBjbd2HQNdYzEp",
            "induce rule:Fhko5SJWn8jXDGkMJ49MBwFogiiCBUWXfNhMYbzkXnUE",
            "induce rule:CJ3yE9CuLcVcYGWV2nndwAi5zXFZdFFJbzScXr4k8nu8",
            "deduce rule:8kMd8mYUWwGXWffqt5WYL26femKxToXqRLofaWwe4AW",
            "induce rule:8SAqhZjt9JQXSxmuorxcpi4Eh1ta5BFmHUNdkC5zhij1",
        ],
    ),
    (
        "todo",
        &[
            "induce rule:nwv8eF9XNBUnw47asWMyRkQNHMdxqDNJHrRxNJNGeD1",
            "induce rule:ACrMFz4JEFMo34bbERi1MZkQmviw1tGPZ5tqBtMTRb8Q",
            "induce rule:wwQC1s65gDn9QGzd4E6PYBDMK2rNHsaqtWK8zzwinnx",
            "deduce rule:DVHu4o1tRJ6a6dYXnFc2nc8cQUjePjWWv5Drga5cDXtD",
        ],
    ),
    (
        "notebook",
        &[
            "deduce rule:4ce4Jhw5pFhU8vku5YWGvQxJgPut3ucqC41HBQZ3Hs7r",
            "deduce rule:BEL6h623fvjS9ZpCWWwbX8Y7ehxLeF46vZEN8AScDX3E",
            "induce rule:5posAhkX9tSzcdGqapETNZ4eCKjfKe7gYw644C4m9ZUX",
            "induce rule:Aim8PaAjQZs9ZUvYmu98wnzKiFU4T6RiJ2ujNPiG18sr",
            "deduce rule:9M5k71i4Mdg5sXi5G7Tr4LyooSHbB2uuETBWGuHQyrHM",
            "deduce rule:AKSZhDbMLCraw9YVaTNcfvSMYu6Hodic1mHTxajhxjE2",
            "deduce rule:fCLUyfUMUY2TXxY6GWDQHrXEaZ4M1CiQMykwFRnJq4p",
            "deduce rule:CxzSKdtuDymQJsXErFeTFKuzvutz7ARNCSrqHoqQEK5Q",
            "deduce rule:5xPokEamMSTP2eto1TsXrwJdgcHxYCshYAaUuq6sdL1c",
            "deduce rule:9vxQxwFRE9646UAy2GxMu1nW2yREonxy5uwEEP2hP4Gp",
            "deduce rule:FMj6rS2UA1hJ7kMqhffB13feT3yPiVosDQ7WnAR42VXm",
            "deduce rule:3LUc8MqizBYDZW1un8dUjSWQh4SNXSphbq2ZyzigYaTc",
            "induce rule:5asXwBvUUaM9VzzpXGMybTZWdaNKqxjPU73CKWhjHh17",
            "induce rule:4Kn6s1k5PFCi4AQdEGY8F9onPxnodHTN9tybFUMQ8ECT",
            "induce rule:7XQ8THMbdrZTLRLoN58X6J1td6d1g88XVXuBXfGNdCG4",
            "induce rule:Ardv3LriFwPpfvRg4b2qYA2DP7A6AjC2QUSwxdcQyi2u",
            "induce rule:2zM1dTrhNXhR5RKooGS15cWKkwtzyCTZk9W57nEoEC87",
            "induce rule:HzmeHsVbrDV6yHnSqhSWn52SkXReK7FwmkXCEjUHtMiP",
            "induce rule:3Rqw3ancnc9bpgRvFndqT92i45KuDVN1Eizms9xacJsV",
            "induce rule:Duq7Hm3vzHd2qWMudZVjrZbo576fup4Vu21YpgGfh8t7",
            "induce rule:BMMnTwxFhkfSUFRRnBcWFN5vkF3XSbZjbP4eMHaPiNho",
            "induce rule:D8FYZBruaaBg1mgyfKE82FMrcTvayb4pp4U2YrPyJUBF",
        ],
    ),
    (
        "table",
        &[
            "induce rule:BDDQo2NB1ZVW6BZPeXjC2Ag5478kPw2BnM28Zns5e7GT",
            "induce rule:FDQoVbNcs8WpwFc3TDY9mNXHznvoDTT5xnQnwZvQkZXo",
            "induce rule:HHpbbXadRz2LLnXU7mvxiuvcbxAeLGRZiH9ZsWbrtRJu",
            "induce rule:HLwAe4LHsGqZivc652BDzXU2oXFu8n52Aa2sK53Z3Gva",
            "induce rule:88uWPpD4kwTfgMPBwMtcjXAuYcNVADBcv3KrnPcwwHE8",
            "induce rule:BdSuQem2ymBYYL3AsVTp8vCSkqPA4sCyCnV7HpLcUrr6",
            "induce rule:BAdhKdAnRiJ1if85wJ5gENYGYaQcAsTQMSbWdrYmHNy3",
            "induce rule:81ae2gcA5RS2gNpKYCtLhY1d8yk22cNydADqdnSUuhdY",
            "induce rule:AsYd5QWuxi8NXFBTJ4rVwk63SN4R11KiqxEZkqTWJc2H",
            "induce rule:8hNAdu1Uz7UKU2TwDzGpV9RjdSnmiq3TEK6rKaq1Hyk3",
            "induce rule:8KfuJyBfhHZCQF5sSS5LYxizChxAbiz5vb2oevNFQDZ",
            "induce rule:BXZCL3A5eTHaBE72NijzMFftw5xUrypkbQ281YNFvP5c",
            "induce rule:Lf35u4dJDCbJDq5gfBpqbdVb3wYCgDGHSjDUpWuYynC",
            "induce rule:5e7HhoBdDNSPQRpLcnMzoo5oYe4TasogdCHBySsZXdaX",
            "induce rule:4viUUUQvndt23UQbjmKYG4uM2AyS6NrRzue51yw1ZJxe",
            "induce rule:JAUzDfYz8i48SknNBUpgxcKDVTvHVp7rt7dRzzzaNt2v",
            "induce rule:8FT3DvP5pvd6LTEEH5L5yU61BrTJHoQJ1usKSi3kjsQn",
            "induce rule:EyJuMXzWafGZUeVXjt7VdTfjmodzxig8QnGKmoKhj1uv",
        ],
    ),
    (
        "paged-query",
        &[
            "deduce rule:Fx4FNXdwvCnbstzz9DAVybjK8dc8GWeqhm8cwYFFaSym",
            "deduce rule:HxkT4pS9ueLEzKQm2T3Ub24o81WZgChJx721RgUFiNGG",
        ],
    ),
];

/// Every fixture compiles to the rules, under the entities, it compiled
/// to before.
#[dialog_common::test]
fn it_keeps_the_identities_of_the_rules_of_forms_that_do_not_repeat() -> Result<()> {
    let mut now = Vec::new();
    for (name, text) in documents() {
        now.push((name, identities(&text)?));
    }
    let printed = now
        .iter()
        .map(|(name, rules)| {
            format!(
                "    (\n        {name:?},\n        &[\n{}        ],\n    ),\n",
                rules
                    .iter()
                    .map(|rule| format!("            {rule:?},\n"))
                    .collect::<String>()
            )
        })
        .collect::<String>();
    let before: Vec<(&str, Vec<String>)> = BEFORE
        .iter()
        .map(|(name, rules)| (*name, rules.iter().map(ToString::to_string).collect()))
        .collect();
    assert_eq!(now, before, "now:\n{printed}");
    Ok(())
}
