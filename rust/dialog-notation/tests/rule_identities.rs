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
//! The todo fixture's were recorded again when it was written in the
//! agreed spelling: claims and commands for its concept and commands,
//! `assert` and `concept` for its rules; a rule's identity is of the
//! relations it reads and writes, which the claims and commands name.
//! The table fixture's were recorded again when it was written in the
//! agreed spelling: its nine rules over its commands are the nine
//! `table-views.clj` restated, which keep their identities and are now
//! table.clj's alone, and its concepts of a sheet, a cell, a column and a
//! row read whole are four deductions.
//! The notebook fixture's, core's with it, were recorded again when they
//! were written in the agreed spelling: claims and commands for core's
//! and the notebook's concepts and commands, `deduce` for the rules that
//! derive a position, a chain or a stray entry, `assert` and `retract`
//! for the rules over the commands, two `concept`s for a block and a
//! route read whole, and the routes written once as `assert` with a
//! premise.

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
            "induce rule:7WdeL3kY6PeSNb8MQUxoQvbGofxSrSJT5vzT3fbdF88N",
            "induce rule:8xGymEKWquQy9GgSA21zk7hvyyKey3tbDovCBZ58Y5TN",
            "induce rule:6csWhuMzMyZpvP1khqFsXZBZqVTcAgwsXo6jmVG8ZRsX",
            "deduce rule:7DipRGpareh466VyTBwWDDaRceSZTdnhk6y9FYxecqn3",
        ],
    ),
    (
        "notebook",
        &[
            "deduce rule:FEkC5xDT14jW1aYXrEoJ1UpRGyojddftTGdRbvQghA8J",
            "deduce rule:C23wsCUNdhmMfeWPPRtgCEBPPRYpy4XedjnEErGpJ1Lb",
            "deduce rule:DVZbBePtBoG9JqCLPnEEJZ1vaPoxurj7PtaNP8rrZqBS",
            "deduce rule:45LeKTtqQovpNufGfA2S8nFLVdLFAeGc3uT8K4Qh3k1q",
            "deduce rule:DKeVEyaKMtHWeCwz7eww49ziqXdBbpgPnANentS6YSaV",
            "induce rule:ByDjoKNNQ85bfj4cRL9ia7t2VVHp32aPQC3y9onGSGHK",
            "induce rule:5qvmqTpnxwgZd235L2CBCnfYfdgVz1PZAaBaeEZf9adR",
            "deduce rule:87WseMVYFy7mQybStja85W4iMFpmFrnVGLSXDvzu3rMG",
            "deduce rule:5Unrt7KBeKTibDkfRNQWXyDCw43jh78K1mf6CRRUwSVg",
            "deduce rule:4birXcpoBcQfsS3mZ1pLmXuiysmzUFBWPGs3AwszzHXe",
            "deduce rule:8JNxdBjjVa9tsnXgtUbCex6k5jeqFJAKzjYPSPyvmyXN",
            "deduce rule:DdYFimVMuEKKFVjDcEwUoEXbeLU9UdXMddgxU2kjzHyM",
            "deduce rule:F1aBDofJqXH54i6cntwNN3V73AkFwphZLoYgBcrrAKZQ",
            "deduce rule:6Qm3DzfjtdsJZvyvxjPPF6cdWUDiNVxb82QSdX7cKtRj",
            "deduce rule:EexapWbczvMAaDxEjxDzEwoJKrQCRWAxtUZZqhc8bsUV",
            "induce rule:D7m43375R2HSK4ZqPpJNXaQLbBd7AuKEdYQvixupJMVq",
            "induce rule:4sszDE1oRM35bB2R5nyLzBZ9Xpw4M1SneThUyNbnwPPT",
            "induce rule:3czgxZjQiY2FoEHRUjyeyeYvEgwDW3Mkb7sxPsTuGmDm",
            "induce rule:Cm9wP194AQMaSJZmLSKJUCXZYnv3gm7edwaRhsRqCDP2",
            "induce rule:BX4YPeSDGjNanr6q1usEcgomWfTpAgqZVCD9q8VFBXPM",
            "induce rule:EMdj8wDAyZhDm6tA3Eu4TVXAeTcvjJD9HJYuoJ7fNZbZ",
            "induce rule:91QSBvAa6KsrHiTgRSS9b8Boqb5yCsERqu1DAk3MKuh6",
            "induce rule:3UkXqBhLiGKJ4SciqRuAKh6bhsXKaVXantuwet4FNDT6",
            "induce rule:7X32rvrmdipJ8LJUgebifTPAAMpkGXkUmC2XdSTDVcRr",
            "induce rule:23gC8VSgoCtj2wwm1uArhJd4e5M4UWBiVV1iPsibiL67",
        ],
    ),
    (
        "table",
        &[
            "deduce rule:5nvkHrJNtuiZFfGZAPr8m7wLnBDvCzMLzKorykq67GUc",
            "deduce rule:DJgecahwrKDpZX7erMz3ZUa3bUsJRB9Z6fXm45pphQD5",
            "deduce rule:6UXDFit3nR8KSv1dj8JqrbrrFwSnT9PPyhQB7vAudQWJ",
            "deduce rule:9gM3m424QDZg9rsGZ8s2BFFsq3SvCJDKrWNLU64HxwBk",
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
