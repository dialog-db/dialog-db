//! A form that does not repeat a part of its markup compiles to the
//! rules it compiled to before a form could stand for several: each
//! fixture's rules are kept under the entities they were kept under
//! before a `view` that repeats was split into two rules (recorded on
//! `feat/notation-lists` at the merge of `feat/notation-engine`,
//! `3d3eb404`, before the split was built).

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
(claim (:list/view {:html any}) {:the :app.list/view :cardinality :many})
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
/// gives it.
const BEFORE: &[(&str, &[&str])] = &[
    (
        "grocery",
        &[
            "deduce rule:E1y3RmAL3fFzhZ84KHmNZVhVeNRXkjwXDLYC8TjKjT5C",
            "induce rule:2gzBRbtkaTMAqEvgnU4SPzbiFfEfVsmcbBxnoRdVW1Wu",
            "deduce rule:6AuJ9VeNxLtXtCsHduQFMgw1doCGTh9VyHhBcykzMjF9",
        ],
    ),
    (
        "haiku-todo",
        &[
            "induce rule:GWfiqEM1xp9pwQ6jtCavnLHz8mNxXxFJXH1QJ1CJSTHi",
            "induce rule:GHuz8wwpUVpd7Jpys6SHtqCJj2GPZsPtNvDJfZeH9uRv",
            "induce rule:G44HpsSPqNvzpQ4rEVeLEbsWxNYt3r7dqUr5UqGxVcmn",
        ],
    ),
    (
        "haiku-todo, hand-written list",
        &[
            "induce rule:GWfiqEM1xp9pwQ6jtCavnLHz8mNxXxFJXH1QJ1CJSTHi",
            "induce rule:GHuz8wwpUVpd7Jpys6SHtqCJj2GPZsPtNvDJfZeH9uRv",
            "induce rule:G44HpsSPqNvzpQ4rEVeLEbsWxNYt3r7dqUr5UqGxVcmn",
            "deduce rule:8kMd8mYUWwGXWffqt5WYL26femKxToXqRLofaWwe4AW",
            "deduce rule:GAD7mdrX1pSHphxhgFim2M7STmjmi2rnY32utVFxurpL",
            "induce rule:3aR3EuWSfJ2ndYnE6sDqLmBBkQpZ4PoXka6PrgLGUf8J",
        ],
    ),
    (
        "todo",
        &[
            "induce rule:7sdd48aZqzmGVRjV6WcL84oc9HD57BUE1WfbvBtK6CRK",
            "induce rule:ACrMFz4JEFMo34bbERi1MZkQmviw1tGPZ5tqBtMTRb8Q",
            "induce rule:2mScPQNuLZ9NpwS7MyJEujbAzW4HmnXYdbqKtcPWceqe",
            "deduce rule:DVHu4o1tRJ6a6dYXnFc2nc8cQUjePjWWv5Drga5cDXtD",
        ],
    ),
    (
        "notebook",
        &[
            "deduce rule:8eEaKaxwWv4fm5mvqcQvXeReUuR1p7ALCg3CKa6zpeEg",
            "deduce rule:HLPFKzYJcLH8xxtDzAVjfcXzG6HHQZuvH8p6W1pMCgZR",
            "induce rule:ArmBpiqYe8cbCK9aV6uTbP3BjfP4VwquiwLbFwLALuzF",
            "induce rule:2pTDyGdowpf9ZBxArwzPwjQLHKDJ8xh5R8yS2mHtSFKa",
            "deduce rule:2tT8ZFiABMxAiVPMrHpnQqAsytXioP9KwTpdPGaByWTU",
            "deduce rule:4U4brDqSyfVyJFsuC6s7FZzqM7todQpaJsjdMYDC3yrW",
            "deduce rule:6VkyKXaXoiL4yrWjfSq554HE5ETNnRqranoJmSWMXhEN",
            "deduce rule:7ow3BVW9dMLanQASSLnhqszkJquHGjCwJ7kRavunMLAX",
            "deduce rule:3CTme9jdUVg3Zt1VmTiAMYzxymAqKNpWJhdNkfueNL8j",
            "deduce rule:ERkWyUxjPJMkGjFcyrX48t5n5ZB88wXYaKg587HDL3xU",
            "deduce rule:ETCfAkBuPJwKpcZYEpnKxehhH2jJFGScakU3HVp2shcT",
            "deduce rule:GjioKEsfLx6hVXnGUBugi1FCCqhJceJJCXZRKqvZxRyU",
            "induce rule:5RJzdppkUp1oQn2yCB5ZPzvVcZusb98qjH95ijAdoqaG",
            "induce rule:CpdNer7fAYhaXfyntr8XyefPHZBuqLukW6be66bpt1fn",
            "induce rule:2umEwK1jsVDY84Q6EHgjUzjJCaQFsTWJTBUxeFcwRQVT",
            "induce rule:J968MaVFr1BPe3CHFHnRGGWiZzWYonTt4UK5LNZ5V3gy",
            "induce rule:AcfZLThszdyP7gNMaEqGnVNYdjzd3THngYv7UVEKS7FZ",
            "induce rule:ENBKr4sR3PnFs4GrHjfqxy9UtkMSbfJukqXaCeRzpKMP",
            "induce rule:GTcrjrqi161XABDTcKkdvxbETaivvJrhcVKw5FxnHL7z",
            "induce rule:9NHTjgCGf7jbM3LudittB6UkkKfUYUPAp7BgrsM6uA7V",
            "induce rule:BGjpqVj9nZpFFJDkcKdW6KNoeKzYo2VoH2z8XUzVw6AM",
            "induce rule:2kTxSYRKnXKj1xYwNH5L5aoKovowj3KbXYnoqNjuXxeb",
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
        ],
    ),
    (
        "paged-query",
        &[
            "deduce rule:4UiZF7FSAZrGu3LqHMrLfDE5ek63XgNd3deHurDGmcis",
            "deduce rule:FZ2X4QPngBmfDcX4rfeDgc7LkX1YtG1W1WV5tZLUb6Pf",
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
