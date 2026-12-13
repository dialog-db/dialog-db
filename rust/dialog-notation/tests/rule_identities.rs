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
//! The todo fixture's were recorded again when it was written in the
//! agreed spelling: claims and commands for its concept and commands,
//! `assert` and `concept` for its rules; a rule's identity is of the
//! relations it reads and writes, which the claims and commands name.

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
(view (?list :list/view {:html ?view})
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
            "induce rule:7uBQZZn9aHPnCmuGyrYJYwbvCsbWZYUMVMVmrcEdDwH7",
        ],
    ),
    (
        "haiku-todo",
        &[
            "deduce rule:FzhLNQ5B8AnbxwQKpt2XcZXtBvgYDRcfiFtxfbyZhu45",
            "deduce rule:87jM99si9XA8Nu69y6vuSLWyC6xCPN8btKbaL4yuohfZ",
            "induce rule:Fdg35hJPQABeJTuWsCi8USBP916qyjAiRBoDBb1MJLTG",
            "induce rule:CgJ7H65qpgDBgNYz8aqe5oHSxgGJ7ptJa6N5Cw5KuYq8",
            "induce rule:BfxPbqmjX7N4kkUBvX8h6TZE9hax1nbvtzzFSt8pSZ56",
        ],
    ),
    (
        "haiku-todo, hand-written list",
        &[
            "deduce rule:FzhLNQ5B8AnbxwQKpt2XcZXtBvgYDRcfiFtxfbyZhu45",
            "deduce rule:87jM99si9XA8Nu69y6vuSLWyC6xCPN8btKbaL4yuohfZ",
            "induce rule:Fdg35hJPQABeJTuWsCi8USBP916qyjAiRBoDBb1MJLTG",
            "induce rule:CgJ7H65qpgDBgNYz8aqe5oHSxgGJ7ptJa6N5Cw5KuYq8",
            "induce rule:BfxPbqmjX7N4kkUBvX8h6TZE9hax1nbvtzzFSt8pSZ56",
            "deduce rule:8kMd8mYUWwGXWffqt5WYL26femKxToXqRLofaWwe4AW",
            "induce rule:7vnwt9P2JGEVbThGcWjy5NKnQEKcKu7FsYzqszXQn8Ey",
        ],
    ),
    (
        "todo",
        &[
            "induce rule:7WdeL3kY6PeSNb8MQUxoQvbGofxSrSJT5vzT3fbdF88N",
            "induce rule:8xGymEKWquQy9GgSA21zk7hvyyKey3tbDovCBZ58Y5TN",
            "induce rule:6csWhuMzMyZpvP1khqFsXZBZqVTcAgwsXo6jmVG8ZRsX",
            "deduce rule:7DipRGpareh466VyTBwWDDaRceSZTdnhk6y9FYxecqn3",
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
            "induce rule:GhkpzoSYwmMFxwDGRh3hSuB1V25Q1H3e3JR9BNecPshi",
            "induce rule:3PQFbjrja4Wz13PpR2ypT2TxuEcWz8KKia5NTuQMtrt4",
            "induce rule:G6iJmPPo4XvxUbXU2UV2piCjdh98sLByzheMVi4aAcmt",
            "induce rule:8m2prmxDvWmoNJeh7VrEWuXzikLWXpzZvti5r3pDL1oW",
            "induce rule:6UDy61gfmcdeiytFVaNbNVwD8j3yoej5B2yC9uJndHRc",
            "induce rule:78eUe94PrzkCakDjXTojDUnnyiSvp2F3CzAroM3CwPaK",
            "induce rule:Hn9uxCZ5GuJxTo1nitzmz1z9A7UYB4H6csy7q62saTVT",
            "induce rule:J7hDpr7QzDbKQLMww84JCPqWZVHqhiHU7CdJJo923wRW",
            "induce rule:FCdGjy6ZzQPZjZL8e5ongGewTL8CCskf5rJWU2tUbDbM",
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
