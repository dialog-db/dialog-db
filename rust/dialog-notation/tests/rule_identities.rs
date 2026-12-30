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
            "deduce deduce:1:Fdnpwkb5VjwBQSQDoNF94WD1NyQgfGBWysKbhXVXLpAN",
            "induce induce:1:8hmRjVqtzNNW6ZxhV48QbJAxxq2GRFeLFXjZaqLcgx7X",
        ],
    ),
    (
        "haiku-todo",
        &[
            "deduce deduce:1:3443CLhSyztt6e8xEXLHb9ibTSLP6fvJ1q9i176h73aF",
            "deduce deduce:1:2UJHgiDTavg2yz9u5MoW5QGRVcUbMbur7vYofEzjrF73",
            "induce induce:1:5e4o1LQzhAGJbhmynvgLjPs29jPJ3FH6MhEntaiQegNf",
            "induce induce:1:CVuQkVJNzkxH2D7qNCjSQcMGduUUDMKWtTNdNFT9B2Jg",
            "induce induce:1:75aRLwPbAh9LJEwHk2Y7LutQehGbSV8t6dcENZNf85ag",
        ],
    ),
    (
        "haiku-todo, hand-written list",
        &[
            "deduce deduce:1:3443CLhSyztt6e8xEXLHb9ibTSLP6fvJ1q9i176h73aF",
            "deduce deduce:1:2UJHgiDTavg2yz9u5MoW5QGRVcUbMbur7vYofEzjrF73",
            "induce induce:1:5e4o1LQzhAGJbhmynvgLjPs29jPJ3FH6MhEntaiQegNf",
            "induce induce:1:CVuQkVJNzkxH2D7qNCjSQcMGduUUDMKWtTNdNFT9B2Jg",
            "induce induce:1:75aRLwPbAh9LJEwHk2Y7LutQehGbSV8t6dcENZNf85ag",
            "deduce deduce:1:5CijNX3GQ8pHtpz7P4fzY5fMKP9X41RMJBGzgPUho4d6",
            "induce induce:1:EToFkXXYW96vidPNDTJP4bVZ2hm98x9LMQZKFAdXkJkt",
        ],
    ),
    (
        "todo",
        &[
            "induce induce:1:HwGaqTsozFsRgCP4zXBwQCrpZnNcpFZWjPTd3j84Sj2U",
            "induce induce:1:3xfJrfq9iwjxqoWfa22GtzjYtJTpMciQaxFYgKECAwz3",
            "induce induce:1:thbLC74dQ8XAXB5Q541deT68ppBRaefQDF5aDqqMjwr",
            "deduce deduce:1:3QPY6ZwR3ytmjFTqj63Bti5Zv2duab3SJRSD3PgWEAj4",
        ],
    ),
    (
        "notebook",
        &[
            "deduce deduce:1:Dkye9gDzxk4xXakDf1oxkDqPZcxV4w7x2szQ3rHgWriq",
            "deduce deduce:1:31p4Ls31ZbYMdrT5bYAizABPLQwNvpeN95SAdZEe62Mk",
            "deduce deduce:1:J8mjWdBUmpGPjwLnURAK11tS8Y2mGdmPGpaAZT9rFtS7",
            "deduce deduce:1:5nuAu4j77Ncg3F34MJkXdnnoj65G8jVuZMbLuTY3bi6Q",
            "deduce deduce:1:9jA2Pkq7LBvdV4LLPEkTs6pT1LUJZf4XX7ST6UdYeReA",
            "induce induce:1:CobBPVD1xLJW1DrtrNUxaWvdvtdmcPC8jAfJHfsi9gpF",
            "induce induce:1:TS9epjvDj2yqxxRC7cYbCqFGX52YvecfRo7XR3T76vd",
            "deduce deduce:1:8GaijbnbsZrNCgrK5MnButVx2D1httcWAnXz21ZuVcgN",
            "deduce deduce:1:tmH7rj1KafUsBKDDNxwdovhz7L4vYfehRajpGJ7HVBC",
            "deduce deduce:1:4z7LXWVAmSRFsDe6jNh9X7d6cqnmhDywBRTKGeGKGRHs",
            "deduce deduce:1:BtKvHkQUTb4WdH6XjS9k6H1n53jg8MLbFQBt69do25yY",
            "deduce deduce:1:4kHcj1BoKydQkGQv4xonEdbh5BYAbTYgSGeJLRYNos7y",
            "deduce deduce:1:DNFKeGVyuk5mwYszcb4VSsBLCSStjF5ERmk33U1Ezn25",
            "deduce deduce:1:14abFHVAkdt1PDF8H7qrap6tUu6CQFWiYYhi8uZQ28Gy",
            "deduce deduce:1:Fbt4tBZLxH1Win78GLM2muXrwQTVEVTc56SjruKhyyFF",
            "induce induce:1:Dc3iN1MWwBfemZEnigtLV7GtvF1gmPivSrri2iSc75Pf",
            "induce induce:1:GreDEFTJG9LD4pNappMH4fozBB65RDgGJqDpUEbFYrBF",
            "induce induce:1:EJSVL6M4r6gSPEgSfNWE3tsovCZy5Q2SqPHacBtos3em",
            "induce induce:1:14ZLuXY2hcsS9A5MczSrxb24kSEUQQSAML6kkKR1gX3B",
            "induce induce:1:7QXL1LCka819n91sMobVKLWQAAn798QuskBm4Yz3iCzB",
            "induce induce:1:8X8wKNss1VYAwzJuUewJoKMfSvMkRQhuos593zJKyFid",
            "induce induce:1:4ooGjhmutTnaZrbc37pSWcTt22ykJ7f85qrcF5ajvqCw",
            "induce induce:1:3esG9PvroB3knFNXRGHAHSjsaqwsJM3Y7WkPEk6r1G3t",
            "induce induce:1:3YPK1eXGEX6o3wKnvvSnYYt3qgugJgyTKajjf1HjGxZk",
            "induce induce:1:4uGghzvwLkSAVqNmazuu2wCiW1e98ZSzxaK7Bw1DG7sH",
        ],
    ),
    (
        "table",
        &[
            "deduce deduce:1:Ec3sFH26qCXpsMY1qPS5ocvSxp7octcuy7z1DS58DbFS",
            "deduce deduce:1:9NrCFaRzAziVLUiu712DXywfPRjp8YLAmJNmKscxo3Xc",
            "deduce deduce:1:12tGLqxj58qdgXTMxdXjtaBV9VuZMcPoiGkLDhuAWhDa",
            "deduce deduce:1:CrZA75UEtjWQ8FUuWwEN17ZbGvdrdbmmtCstViJN8DiE",
            "induce induce:1:EoyonTdFBx5jNpLwYjMcwygHzqckFV4ErxDc8CxPm4Kx",
            "induce induce:1:9bTVRMXP58irJa3L9xwVTgdBP5kARhZonSXJ4Py9rxiR",
            "induce induce:1:EqB6a6ULeAmVF8BmbvG2BW6s5UkXU7deX3Ay4x1zstsd",
            "induce induce:1:AP2XrCmjahpmWUNieixbzq1xjEXS9T2wDDbfJeGuW69H",
            "induce induce:1:61o8VyNJ8CVPqmWsLS8U373d8rFRAR8sHrZPrTq6jxrx",
            "induce induce:1:2vKA33afSBiHN2rcUTpWy4jBhHiy2MV57jQZP9waQVPr",
            "induce induce:1:6faT45v24jTvqVMKhvHthbm3M5bAvgtwbzQB3KDBh53B",
            "induce induce:1:FaEB9X8qvhVNvDnmaUBiWkynnUuwweZRu8terrZpoC2i",
            "induce induce:1:A9sC53XRiRucQgSZSbCKdxReyxLh1rdcbZzoVzjVNXBn",
        ],
    ),
    (
        "paged-query",
        &[
            "deduce deduce:1:8fchiF51aq1yx1DNHrGKa9FiEozC8BxEybogRfkq39ZK",
            "deduce deduce:1:A7Khk1S8o2VNPf3o3r35wUBpMPrF5C3o9eBCPCS5iJJ9",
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
        &["induce induce:1:6oH9gNtBBy1JLRNbS9eJczDEG4KCRkomt2FSWHPKre7u"],
    ),
    (
        "haiku-todo",
        &[
            "induce induce:1:7mnL3p1e1Nv96XoS7RB1ZRTsHp3qrkDyBbK7RdH6LoF1",
            "induce induce:1:EGKRLcwSmMpyLahqvMpf5aV33wAAhphUbeY95EYMoriu",
            "induce induce:1:4Vo737MsbYLU3seBkqsEcvabNqVYSypMqANSJsxoPwVb",
        ],
    ),
];

/// Each fixture rule written as an effect is the rule it was before but
/// for its label: with its label taken off, it is the entity recorded
/// for it before the port, so nothing but its name and trigger moved it.
#[dialog_common::test]
fn the_rules_ported_to_effect_are_what_they_were_but_their_label() -> Result<()> {
    let fixtures = documents();
    let mut moved = Vec::new();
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
                let bare = rule
                    .rule
                    .clone()
                    .labeled(dialog_query::rule::canonical::Label::default())?;
                unlabeled.push(format!("induce {}", bare.this()));
            }
        }
        if unlabeled != before.to_vec() {
            moved.push(format!("{name}: {before:?} is {unlabeled:?}"));
        }
    }
    assert!(moved.is_empty(), "{}", moved.join("\n"));
    Ok(())
}
