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
//! `entity-from` does, from the record of its parts: their bodies hold
//! that derivation. Every fixture's were recorded again when a layer
//! came to be what its name says: a command's layer is `channel:`, not
//! `control:`, and a write naming no layer names the primary,
//! `memory:`, not the retired `active:`; the layers a rule names are part
//! of its identity.
//! The paged query fixtures' were recorded again when their query views
//! moved to the view form (stage 5 of
//! `design/views/differential-subscriptions.md`): a view's rules are
//! `tests/stored_shapes.rs`', and the lists are a keyed collection one deduction concludes. Its
//! second deduction, `list:messages` keyed by each message's text
//! `:message/at`, was restored with the list it fills.
//! The rules that read or write a command were recorded again when a
//! command's claim came to hold one value an invocation, `claim-one`, in
//! place of `claim-many` (C34): the selector a rule reads through is
//! part of its identity. The todo, table and notebook fixtures' were not
//! recorded again then, when the fixture port that wrote them in the
//! agreed spelling was merged (`fe3445ef7`), and are now: every rule of
//! theirs that reads or writes a command moves, and nothing else of
//! theirs but the notebook's `:retitle/subject`, whose premise names the
//! command by its relation, `:notebook/retitle!`, where it named the
//! constant `tonk:notebook/retitle`.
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
//! The grocery and haiku todo fixtures' rules over their commands that
//! were written as a named top-level `assert` or `assert*` with premises
//! were recorded again when that form was retired and they were written
//! as effects (C4, R58): an effect's label, its name and the attribute it
//! fires on, is part of its identity. The grocery list's flip, and the
//! haiku todo list's add, mark-done and retitle, move; each is the rule it
//! was but for its label ([`UNLABELED`]). The other fixtures' unnamed
//! top-level writes with premises were written as the core `induce` they
//! expanded to, and keep their identities.
//! Every fixture's were recorded again when a read naming no layer came
//! to read where it is evaluated (decision A', taken by agents
//! 2026-12-20, to confirm): an inductive rule's premise naming no layer
//! reads `:in :memory`, and the layer a premise names is part of its
//! identity, so the twelve inductive rules whose premises read a
//! relation naming no layer move (the grocery flip, the hand-written
//! haiku list's remove, two of the todo list's, seven of the notebook's
//! and one of the table's); deductions, whose members still name no
//! layer, keep theirs, and so do effects whose only premise is their
//! command. The fixtures ported their session facts to `:in :session` at
//! the same time.
//! One rule of the notebook's was recorded again when an equality came to
//! have no first side (#1435): `(unless (?old = ?k))` and
//! `(unless (?k = ?old))` are one premise, under one identity.
//! Every deduction with a member that names no layer was recorded again
//! when such a member came to read `:in :memory` in a definition too
//! (#1261): the layer is part of its identity.
//! The four effects of the grocery and haiku todo fixtures were recorded
//! again when their names left their bodies (#1481); an effect's label is
//! the attribute it fires on alone.
//! The deductions of a concept, and what reads one, were recorded again when
//! a concept came to need a claim (#1848): the relation is the one its claim
//! says, where it was one of the domain `concept.` before.
//! The one deduction here that reads a listing whole was recorded again when
//! such a read came to say the cases its concept lists (#1891).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Step};

/// The haiku todo list's view of a list as it was written before the
/// split: the deduction folding the rows and the view reading them, two
/// forms written by hand.
const HAND_WRITTEN: &str = r#"(concept :list/rows :the app.list/rows :as any)
(deduce {:when   #{(?list :list/item {?position ?todo})
                   (?todo :todo/title ?title :todo/status ?status)
                   (?row = [:li [:span ?status] ?title])}
         :assert #{(?list :list/rows (list ?row :by ?position))}})
(concept :list/view :the app.list/view :as {:html any})
(view/html (?list :list/view ?view)
  (?list :list/rows ?rows)
  (?view = [:ul ?rows]))
(concept :todo/remove :the app.todo/remove :as {:list entity :position text})
(induce {:when    #{(_ :todo/remove! {:list ?list :position ?position})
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
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, text);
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
/// gives it, but the rules of its views: a view is kept as a shape,
/// whose rules `tests/stored_shapes.rs` holds. The grocery list's are those of its item declared
/// one of each item, `:cardinality :one`, as a view that shows its fields
/// needs: the rules read and assert `claim-one` of it.
const BEFORE: &[(&str, &[&str])] = &[
    (
        "grocery",
        &[
            "deduce rule:Gqcyc9GvJrNeoRQkRQqwNsbZkEJJJPKWRyRzkWgpw9Ax",
            "induce rule:5RRxkBHgZGoyVED2NHLxHkfvG54m1TNdxz2FrVJuBgQS",
        ],
    ),
    (
        "haiku-todo",
        &[
            "deduce rule:538AWFcD26Sqpn4jPiV2NmUvqyM5TPA58uFbnMqPmS6p",
            "deduce rule:3soJ1sEv9CUncQC3v3uZAJzRRia8LurWvq67X7W1GBYu",
            "induce rule:v6MrmTud8eAK3oFwikvk8fqAksQNd4FPxbtsdCh24xm",
            "induce rule:ApreTRhdkqh8THQD9qDqjgA3kHNUrtDcqpsLJAjk7DNY",
            "induce rule:CEqne857u3e2nJuhkTruMviKHTcCEsRGuJGn9cZAPHcK",
        ],
    ),
    (
        "haiku-todo, hand-written list",
        &[
            "deduce rule:538AWFcD26Sqpn4jPiV2NmUvqyM5TPA58uFbnMqPmS6p",
            "deduce rule:3soJ1sEv9CUncQC3v3uZAJzRRia8LurWvq67X7W1GBYu",
            "induce rule:v6MrmTud8eAK3oFwikvk8fqAksQNd4FPxbtsdCh24xm",
            "induce rule:ApreTRhdkqh8THQD9qDqjgA3kHNUrtDcqpsLJAjk7DNY",
            "induce rule:CEqne857u3e2nJuhkTruMviKHTcCEsRGuJGn9cZAPHcK",
            "deduce rule:CdF4z1rmP5LAfFttcjE6fdWuFVZ5jc6fQo9Jq44nLQuB",
            "induce rule:K4AFSGsKjbkMo1QNwoqzyoqK72MwzLjPsCDijtTTpLJ",
        ],
    ),
    (
        "todo",
        &[
            "induce rule:3Vjv4ss4577nsYxko8wL5zok7jqR7HS5CUpH2u1PKUQj",
            "induce rule:BVty47AmmpJ6KBQgjurbs2qFDzzjzeFYmKNijD6kutBG",
            "induce rule:Fwz9sy2rGbBTHcXoqRgkeojxZbJj7v1b97makY3FRRsW",
            "deduce rule:2pBgoBvZFtJ6SwCwbkKQEq6U5f84o4yHjwDTcfsR2h31",
        ],
    ),
    (
        "notebook",
        &[
            "deduce rule:9XkAs7gRMEwZWDBFdsx1FemwuSREh8WbyYw3v3SEXhA7",
            "deduce rule:GRx7WRaF2oyrw5ntGzydoX3bQWY8e5JQxtrMGXTcJCLt",
            "deduce rule:6RR7iCA4upRaAhHftGJvfcHnDMSHdJdcVH49gYnnpNqZ",
            "deduce rule:8pWPrmgR6uyQSFZKeLGwArP7GinEU8pTGBSrz8Kuwihz",
            "deduce rule:HSWpJVvCek82sH38y9n87aUdJFNCZswffjU2MKzjZrCK",
            "induce rule:6aLg87FnJAj9sXbdzhv6NtxamhAG6rQipxZvNvEwmBLQ",
            "induce rule:FA4Viacjry4Tij4nPHQM5jexaChbVJgBGVjEMD8E4At8",
            "deduce rule:8M7T8WXJvq7RPHC4pWknniHTMXJvqxPjQMNDhaQw12nP",
            "deduce rule:FkXnp3nehww99HjDQAh1w2ssTdN6kLebPmjQPVReDbJ5",
            "deduce rule:HQSkEN5fNzXgtxLuAkYtCRmFwkV9oUbQt749SUosejf3",
            "deduce rule:DUPpTzU4xgbgDq2zU86zZbPdM2q9AcKGUywDWbWDsmur",
            "deduce rule:CBHrLSjy6GZmGAH8c55Tu5L3P7PqWwsmdqTtDAxAh6oq",
            "deduce rule:HirY4KPtUgS7pGScoo7DPk3vmS2JLrdNr2YK8jUC6o1J",
            "deduce rule:F3DDW3tPajoVYX4L6nVZokRm72SZSsMrhZ3TrHPQGjHE",
            "deduce rule:DXZJ6ktZBnZCXuifiiMS7Z3vsWQ11mZ79G7sgHbS3tKj",
            "induce rule:E3eYKxTszTcFE3tHixEQbm1qdLwwa1xHjeDDdTpxwFEy",
            "induce rule:AXTQyCMHGH1NCZZxCWCu5BjLMmXd3JiK5RsRcMFuMfww",
            "induce rule:4zA6wWm7Pc7RRKEC6guAioV7dn9wMvDnubDSQfjVGNHC",
            "induce rule:B1buf61mL5K1xvunMoVnYxF3fyCdkEG61K6sr91H1LyZ",
            "induce rule:2mMXctxGtpDe5m7QFiCvQK67UsGwtQ4dBVPyg2eoZ32n",
            "induce rule:5X4ThrQEzh8mRCdaAqZqJqT2tKdun4gNMfYZ7uLkAj6s",
            "induce rule:DGNVQVUyGgoxQjuJWWtkd7wQFBcUP38EJDtJHN4w5gLy",
            "induce rule:6gWmsfcWhqDwpeAFp1LVq1iVKyemH6wagUiHNG261nTT",
            "induce rule:3uGyxETPfqsaFh9bLWt8AigsEYX98xqocmieiUuwq1oA",
            "induce rule:95DTpcQX5jpTqr2uYPLvDZrZnNDwLqiVBZCsV29LN9ZK",
        ],
    ),
    (
        "table",
        &[
            "deduce rule:CUhEKUfF1nB5ZJ31cJ4iZ5e9voDn1iMP32ZGJiguNkJ3",
            "deduce rule:GMxNo1bquc7DDcK5TWejuPJQyuXTEKkCQgvhAkWBVEeK",
            "deduce rule:7wfdsvS42uo6qmHtFfL8tNLXVwPwuFpKp9tAJYCLgEaH",
            "deduce rule:Gq6h2p1Q4uJepTBwrX4dNhYavsR7mFjgLUYvLnRi8dfs",
            "induce rule:8hNAdu1Uz7UKU2TwDzGpV9RjdSnmiq3TEK6rKaq1Hyk3",
            "induce rule:8KfuJyBfhHZCQF5sSS5LYxizChxAbiz5vb2oevNFQDZ",
            "induce rule:BXZCL3A5eTHaBE72NijzMFftw5xUrypkbQ281YNFvP5c",
            "induce rule:Lf35u4dJDCbJDq5gfBpqbdVb3wYCgDGHSjDUpWuYynC",
            "induce rule:3guB9SPdjk2vfa1YKMNmp5GRiDudcTg1tLc6bwizWzB2",
            "induce rule:4viUUUQvndt23UQbjmKYG4uM2AyS6NrRzue51yw1ZJxe",
            "induce rule:JAUzDfYz8i48SknNBUpgxcKDVTvHVp7rt7dRzzzaNt2v",
            "induce rule:8FT3DvP5pvd6LTEEH5L5yU61BrTJHoQJ1usKSi3kjsQn",
            "induce rule:EyJuMXzWafGZUeVXjt7VdTfjmodzxig8QnGKmoKhj1uv",
        ],
    ),
    (
        "paged-query",
        &[
            "deduce rule:6fDzhVGhWAhZc6gWa3GXjnUbTa8FoWuLASqS5jPWS7i1",
            "deduce rule:Dbu43n1YEV34ky31FeTmDDcHktyYCbVX8Y1m1ogGS9MM",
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

/// The rules the port to `effect` moved, as they were recorded before it:
/// the grocery list's flip, `:grocery/flip`, and the haiku todo list's
/// add, mark-done and retitle, `:todo/add`, `:todo/mark-done` and
/// `:todo/retitle`, each written as a named top-level `assert` or
/// `assert*` with premises, whose name was stored nowhere. The grocery
/// flip's was `rule:Be38Z7rhqWNHacS5c9TxC1EmFpNwuVzwVmkkSGZ7ThLL` until
/// its premise reading `:grocery/item`, naming no layer, came to read
/// `:in :memory` (decision A', 2026-12-20); the haiku todo list's read
/// only their command, in the channel, and keep theirs.
const UNLABELED: &[(&str, &[&str])] = &[
    (
        "grocery",
        &["induce rule:66odBM27BfJFSXffWmLA4Y4Urf4qW9Q1zAkTaWQefjyj"],
    ),
    (
        "haiku-todo",
        &[
            "induce rule:9yhyuf1eEniJjNso1xkKngUSnWNpwBGBjbd2HQNdYzEp",
            "induce rule:Fhko5SJWn8jXDGkMJ49MBwFogiiCBUWXfNhMYbzkXnUE",
            "induce rule:CJ3yE9CuLcVcYGWV2nndwAi5zXFZdFFJbzScXr4k8nu8",
        ],
    ),
];

/// Each fixture rule written as an effect is the rule it was before but
/// for its label: with its label taken off, it is the entity recorded
/// for it before the port, so nothing but its name and trigger moved it.
#[dialog_common::test]
fn the_rules_ported_to_effect_are_what_they_were_but_their_label() -> Result<()> {
    let fixtures = documents();
    for (name, before) in UNLABELED {
        let (_, text) = fixtures
            .iter()
            .find(|(fixture, _)| fixture == name)
            .ok_or_else(|| anyhow::anyhow!("no fixture {name}"))?;
        let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let checked = check(&analyzer, text);
        anyhow::ensure!(
            checked.refusals().next().is_none(),
            "{name}: {:?}",
            checked.refusals().next()
        );
        let mut unlabeled = Vec::new();
        for step in checked.steps() {
            if let Step::Induce(rule) = step
                && !rule.label().is_empty()
            {
                let bare = (**rule)
                    .clone()
                    .labeled(dialog_query::rule::canonical::Label::default())?;
                unlabeled.push(format!("induce {}", bare.this()));
            }
        }
        assert_eq!(unlabeled, before.to_vec(), "{name}");
    }
    Ok(())
}
