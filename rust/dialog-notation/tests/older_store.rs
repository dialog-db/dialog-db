//! A replica `v0.5.0` wrote, migrated and then used in notation.
//!
//! Native only, as the replica is a directory: in a browser what a migration
//! makes of a rule is covered by `rule_writes_migration_tests.rs` of
//! `dialog-repository`.
#![cfg(not(target_arch = "wasm32"))]

use anyhow::Result;
use dialog_corpus::tree::CLAIM_VALUE;
use dialog_corpus::{Fact, Selector};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, stage};
use dialog_peer::{Peer, Session};
use dialog_repository::{Download, Migrated, Migration, RepositoryExt as _};
use dialog_storage::provider::storage::NativeSpace;
use futures_util::TryStreamExt as _;

#[path = "../../dialog-repository/src/repository/branch/migrate_once_tests/replica.rs"]
mod replica;
#[path = "support/session.rs"]
mod session;
use replica::{Replica, SPACE};
use session::Notebook;

const DEVICES: &[u8] = include_bytes!(
    "../../dialog-repository/src/repository/branch/transaction/fixtures/v0.5.0-devices.json.zst"
);
const COUNTED: &[u8] = include_bytes!(
    "../../dialog-repository/src/repository/branch/transaction/fixtures/v0.5.0-counted.json.zst"
);

type Native = Notebook<Peer<NativeSpace, Session>>;

/// `main` of `replica`, not migrated yet.
async fn main_of(replica: &Replica) -> Result<Native> {
    branch_of(replica, "main").await
}

/// The branch `name` of `replica`, not migrated yet.
async fn branch_of(replica: &Replica, name: &str) -> Result<Native> {
    let session = replica.session.clone();
    let repo = replica.peer.space(SPACE).open().perform(&session).await?;
    let branch = repo.branch(name).open().perform(&session).await?;
    Notebook::on(session, branch)
}

async fn answers(notebook: &mut Native, select: &str) -> Result<Vec<String>> {
    Ok(notebook.submit(select).await?.0)
}

/// A relation 0.5.0 held at one value and one it held at many are each a claim,
/// which says neither. A rule that read one value reads what `:x` does after
/// the migration, and one that read many what `:x*` does.
#[dialog_common::test]
async fn it_reads_through_each_name_what_a_migrated_rule_reads() -> Result<()> {
    let replica = Replica::open(COUNTED).await?;
    let mut main = main_of(&replica).await?;
    main.branch.migrate().perform(&main.operator).await?;
    main.branch.refresh(&main.operator).await?;
    main.submit(
        "(concept :user/tag :the app.user/tag :as text)
         (concept :see/tag :the app.see/tag :as text) (concept :see/last :the app.see/last :as text)
         (concept :out/tag :the app.out/tag :as text) (concept :out/last :the app.out/last :as text)",
    )
    .await?;

    for (written, every, last) in [
        (
            "",
            &[
                "user:ann amber",
                "user:ann blue",
                "user:ann red",
                "user:bob gold",
                "user:bob green",
            ][..],
            &["user:ann amber", "user:bob green"][..],
        ),
        // Added beside the others, it is the last.
        (
            r#"(assert (user:bob :user/tag* "white"))"#,
            &[
                "user:ann amber",
                "user:ann blue",
                "user:ann red",
                "user:bob gold",
                "user:bob green",
                "user:bob white",
            ],
            &["user:ann amber", "user:bob white"],
        ),
    ] {
        if !written.is_empty() {
            main.submit(written).await?;
        }
        for (name, expected) in [
            (":user/tag*", every),
            (":see/tag*", every),
            (":out/tag*", every),
            (":user/tag", last),
            (":see/last", last),
            (":out/last", last),
        ] {
            let rows = answers(&mut main, &format!("(select (?who {name} ?tag))")).await?;
            let expected: Vec<String> = expected
                .iter()
                .filter_map(|row| row.split_once(' '))
                .map(|(who, tag)| format!("({who} {name} {tag:?})"))
                .collect();
            assert_eq!(rows, expected, "{name} after {written:?}");
        }
    }
    Ok(())
}

const CLAIMS: &str = "(concept :user/name :the app.user/name :as text)
                      (concept :out/label :the app.out/label :as text)";

/// Migrate `main`, with `library` in the place of the rules 0.5.0 stored.
async fn replace(main: &mut Native, library: &str) -> Result<Migrated> {
    let begun = main.branch.migration().perform(&main.operator).await?;
    let Migration { batch, rules, .. } = begun.expect("a head");
    assert_eq!(rules.len(), 5);
    let mut transaction = batch.transaction();
    for rule in rules {
        transaction = transaction.retract(rule);
    }
    let batch = transaction.commit().perform(&main.operator).await?;

    let analyzer = Analyzer::new()?;
    let checked = check(&analyzer, library);
    let refused: Vec<_> = checked.refusals().map(|said| &said.message).collect();
    assert!(refused.is_empty(), "{library}: {refused:?}");
    let staged = stage(batch.transaction(), &analyzer, &checked, &main.operator).await?;
    let batch = staged.0.commit().perform(&main.operator).await?;
    let migrated = batch.migrate().perform(&main.operator).await?;
    main.branch.refresh(&main.operator).await?;
    Ok(migrated)
}

/// An application whose library 0.5.0 stored brings it anew in notation, in the
/// migration: what a person changed since stands, whichever way the rule is
/// written, and the rule fires once for the name no rule had run over.
///
/// Each is an effect, which fires for what its trigger brings and says in an
/// `unless` when nothing is left to do.
#[dialog_common::test]
async fn it_replaces_a_library_with_one_written_in_notation() -> Result<()> {
    for rule in [
        "(rule (?who :user/name ?name) (unless (?who :out/label _)) @name :app/label
               (assert (?who :out/label ?name)))",
        "(rule (?who :user/name ?name) (unless (?who :out/label _)) @name :app/label
               (?label = ?name) (assert (?who :out/label ?label)))",
        "(rule (?who :user/name ?name) (unless (?who :out/label _)) @name :app/label
               (?name = ?label) (assert (?who :out/label ?label)))",
    ] {
        let replica = Replica::open(DEVICES).await?;
        let mut main = main_of(&replica).await?;
        let library = format!("{CLAIMS} {rule}");
        let migrated = replace(&mut main, &library).await?;
        assert!(migrated.set_aside.is_empty(), "{rule}: {migrated:?}");

        main.reopen(&[&library])?;
        let labels = "(select (?who :out/label ?label))";
        let held = [
            r#"(user:ann :out/label "Edited")"#,
            r#"(user:bob :out/label "Bob")"#,
        ];
        assert_eq!(answers(&mut main, labels).await?, held, "{rule}");
        // Submitted again, as an application does when it starts.
        main.submit(&library).await?;
        assert_eq!(answers(&mut main, labels).await?, held, "again: {rule}");
        main.submit(r#"(assert (user:cat :user/name "Cat"))"#)
            .await?;
        let held = [held[0], held[1], r#"(user:cat :out/label "Cat")"#];
        assert_eq!(answers(&mut main, labels).await?, held, "named: {rule}");
    }
    Ok(())
}

/// One that does not say when it is done is not run over a match it would not
/// end, and the migration, which lands all the same, says which rule and why.
#[dialog_common::test]
async fn it_reports_a_rule_brought_in_notation_that_has_no_end() -> Result<()> {
    let replica = Replica::open(DEVICES).await?;
    let mut main = main_of(&replica).await?;
    let library = format!(
        "{CLAIMS} (rule (?who :user/name ?name) @name :app/label
                        (assert (?who :out/label ?name)))"
    );
    let migrated = replace(&mut main, &library).await?;
    let [aside] = &migrated.set_aside[..] else {
        panic!("one rule is set aside: {:?}", migrated.set_aside);
    };
    assert!(aside.installed);
    assert!(aside.reason.contains("it has no end"), "{}", aside.reason);

    main.reopen(&[&library])?;
    let labels = answers(&mut main, "(select (?who :out/label ?label))").await?;
    assert_eq!(labels, [r#"(user:ann :out/label "Edited")"#]);
    Ok(())
}

/// What a rule stores of itself: its body, its names, and what it is found by.
const OF_RULES: [&str; 4] = [
    "dialog.rule/source",
    "dialog.meta/name",
    "dialog.rule/on",
    "dialog.rule/induces",
];

/// What `device` stores of claims, and then of rules, a row for each time a
/// fact is there.
async fn defined(device: &Native) -> Result<[Vec<String>; 2]> {
    let rows = async |the: &str| {
        let asked = Selector::new().the(the.parse()?);
        let rows = device.branch.claims().select(asked).to_owned();
        let rows = rows.perform(&device.operator).await?;
        let rows: Vec<Fact> = rows.try_collect().await?;
        let rows = rows
            .iter()
            .map(|fact| format!("{} {} {:?}", fact.the, fact.of, fact.is));
        anyhow::Ok(rows.collect::<Vec<String>>())
    };
    let mut of_rules = Vec::new();
    for the in OF_RULES {
        of_rules.extend(rows(the).await?);
    }
    let mut defined = [rows(CLAIM_VALUE).await?, of_rules];
    defined.iter_mut().for_each(|rows| rows.sort());
    Ok(defined)
}

/// Two devices that hold a space of 0.5.0 put the same definitions in its
/// place apart, and then sync: a concept, a command, a keyed collection and two
/// rules. Each claim, and each rule with its name, is there once, as on a device
/// that did it alone, since what is stored is named by what it says. Both
/// answer alike, and what is written after, on either, has its label once.
///
/// The space holds the rules of 0.5.0 and nothing an application stores of its
/// concepts. So this says that the same text is stored once. That two devices
/// make the same text of what they find is for the application to hold. The two
/// are branches of one replica, with one key.
#[dialog_common::test]
async fn it_defines_once_what_two_devices_convert_apart() -> Result<()> {
    let library = format!(
        "{CLAIMS} (rule (?who :user/name ?name) (unless (?who :out/label _)) @name :app/label
                        (assert (?who :out/label ?name)))
                  (concept :app/greet :the demo.app/greet :as {{:who entity :called text}})
                  (concept :app/item :the demo.app.item :as {{position entity}})
                  (rule (_ :app/greet! {{:who ?who :called ?name}}) @name :app/greeting
                        (assert (?who :out/label ?name)))"
    );
    let control = Replica::open(DEVICES).await?;
    let mut alone = main_of(&control).await?;
    replace(&mut alone, &library).await?;
    let alone = defined(&alone).await?;
    // A claim is stored under its name and under its relation.
    assert_eq!(alone[0].len(), 8, "{alone:?}");
    let bodies = alone[1].iter().filter(|row| row.starts_with(OF_RULES[0]));
    assert_eq!(bodies.count(), 2, "{alone:?}");

    for names in [["main", "other"], ["other", "main"]] {
        let replica = Replica::open(DEVICES).await?;
        let mut one = branch_of(&replica, names[0]).await?;
        let mut two = branch_of(&replica, names[1]).await?;
        for device in [&mut one, &mut two] {
            replace(device, &library).await?;
            device.reopen(&[&library])?;
        }
        for (into, from) in [(&two, &one), (&one, &two)] {
            let pull = into.branch.pull(Download::MinimalRanges);
            pull.from(&from.branch).perform(&into.operator).await?;
            into.branch.refresh(&into.operator).await?;
        }
        for device in [&mut one, &mut two] {
            assert_eq!(defined(device).await?, alone, "{names:?}");
            device
                .submit(r#"(assert (user:cat :user/name "Cat"))"#)
                .await?;
            assert_eq!(
                answers(device, "(select (?who :out/label ?label))").await?,
                [
                    r#"(user:ann :out/label "Edited")"#,
                    r#"(user:bob :out/label "Bob")"#,
                    r#"(user:cat :out/label "Cat")"#,
                ],
                "{names:?}"
            );
            device
                .submit(r#"(:app/greet! {:who user:dan :called "Dan"})"#)
                .await?;
            let labels = answers(device, "(select (?who :out/label ?label))").await?;
            assert_eq!(labels.len(), 4, "{names:?}: {labels:?}");
            assert!(labels.contains(&r#"(user:dan :out/label "Dan")"#.to_string()));
        }
    }
    Ok(())
}
