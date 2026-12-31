//! Programs of older reports that no later test ran: each body is asked as
//! a select, live, as a `deduce` and as a concept, with its premises in
//! every order, and on another branch that pulled the one it was written on.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Update as _};
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::{Analyzer, Error, Step};
use dialog_query::Value;
use dialog_repository::Download;
use dialog_repository::helpers::arrive;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[path = "support/spellings.rs"]
mod spellings;
use spellings::orders;

/// The subject of each row, `(x:1 :a/n 3)`'s `x:1`.
fn subjects(rows: &[String]) -> BTreeSet<String> {
    rows.iter()
        .filter_map(|row| row.trim_start_matches('(').split(' ').next())
        .map(str::to_string)
        .collect()
}

fn set(subjects: &[&str]) -> BTreeSet<String> {
    subjects.iter().map(|subject| subject.to_string()).collect()
}

/// Two branches of one repository, the second of which pulls the first
/// before each read, and the documents the first was told.
struct Replicas {
    main: Notebook,
    other: Notebook,
    told: Vec<String>,
}

impl Replicas {
    /// The two, with `documents` submitted to the first and then each
    /// `(the, of, is)` written as a peer's facts arrive.
    async fn open(documents: &[&str], facts: &[(&str, &str, Value)]) -> Result<Self> {
        let (main, other) = Notebook::open_two().await?;
        let mut replicas = Self {
            main,
            other,
            told: Vec::new(),
        };
        for document in documents {
            replicas.write(document).await?;
        }
        let mut changes = Changes::new();
        for (the, of, is) in facts {
            changes.associate(the.parse()?, of.parse()?, is.clone(), Cardinality::Many);
        }
        if !facts.is_empty() {
            arrive(&replicas.main.branch, &replicas.main.operator, changes).await?;
            replicas
                .main
                .branch
                .refresh(&replicas.main.operator)
                .await?;
        }
        replicas
            .other
            .branch
            .set_upstream(&replicas.main.branch)
            .perform(&replicas.other.operator)
            .await?;
        Ok(replicas)
    }

    async fn write(&mut self, document: &str) -> Result<()> {
        self.main.submit(document).await?;
        self.told.push(document.to_string());
        Ok(())
    }

    /// What `select` answers, which is the same asked live, and on the
    /// branch that pulled.
    async fn read(&mut self, select: &str) -> Result<BTreeSet<String>> {
        let (rows, _) = self.main.submit(select).await?;
        let found = subjects(&rows);

        let query = self.main.select(select)?;
        let mut standing = Live::from(&self.main.branch).standing(query)?;
        let live = standing.poll(&self.main.operator).await?;
        let live: Vec<String> = live.iter().flatten().map(ToString::to_string).collect();
        assert_eq!(subjects(&live), found, "live: {select}");

        self.other
            .branch
            .pull(Download::MinimalRanges)
            .perform(&self.other.operator)
            .await?;
        let told: Vec<&str> = self.told.iter().map(String::as_str).collect();
        self.other.reopen(&told)?;
        let (pulled, _) = self.other.submit(select).await?;
        assert_eq!(subjects(&pulled), found, "after a pull: {select}");
        Ok(found)
    }

    /// Asserts that `premises` hold of the subjects `expected`, in every
    /// order and form. `binds` is a premise that a select may report by,
    /// the one it is written with first.
    async fn holds(&mut self, premises: &[&str], expected: &[&str]) -> Result<()> {
        for (at, order) in orders(premises).into_iter().enumerate() {
            let mut body = order.join(" ");
            let at = format!("{}o{at}", self.told.len());
            if order[0] == premises[0] {
                let select = format!("(select {body})");
                assert_eq!(self.read(&select).await?, set(expected), "{select}");
            }
            // A rule names what a select elects in its first fact.
            if body.contains("(max ?n)") {
                body = body.replace("(max ?n)", "?each") + " (?n = (max ?each))";
            }
            let deduce = format!(
                "(concept :out/r{at} :the xyz.out/r{at} :as any)
                 (deduce {{:when #{{{body}}} :assert #{{(?p :out/r{at}* 1)}}}})"
            );
            self.write(&deduce).await?;
            let select = format!("(select (?p :out/r{at}* _))");
            assert_eq!(self.read(&select).await?, set(expected), "{deduce}");
            let concept = format!(
                "(concept :out/c{at} :the xyz.out/c{at} :as {{:v natural}})
                                   (rule (deduce (?p :out/c{at}* {{:v 1}})) {body})"
            );
            self.write(&concept).await?;
            let select = format!("(select (?p :out/c{at}* _))");
            assert_eq!(self.read(&select).await?, set(expected), "{concept}");
        }
        Ok(())
    }

    /// Asserts that `premises` are refused with [`Error::Refused`] in every
    /// order and form.
    fn refused(&self, premises: &[&str]) -> Result<()> {
        let mut analyzer = Analyzer::new()?;
        for told in &self.told {
            let checked = check(&analyzer, told);
            analyzer.applied(&checked);
        }
        for order in orders(premises) {
            let body = order.join(" ");
            for document in [
                format!("(select {body})"),
                format!("(deduce {{:when #{{{body}}} :assert #{{(?p :out/any* 1)}}}})"),
                format!(
                    "(concept :out/c :the xyz.out/c :as {{:v natural}})
                         (rule (deduce (?p :out/c* {{:v 1}})) {body})"
                ),
            ] {
                if document.starts_with("(select") && order[0] != premises[0] {
                    continue;
                }
                let checked = check(&analyzer, &document);
                let refusals: Vec<_> = checked.refusals().collect();
                assert!(
                    matches!(
                        refusals
                            .first()
                            .and_then(|refused| refused.refusal.as_ref()),
                        Some(Error::Refused(_))
                    ),
                    "{document}: {refusals:?}"
                );
            }
        }
        Ok(())
    }
}

/// A concept whose value is a plain one is read as a claim is: by a
/// constant, by a fold of its values, and beside other premises (#1241).
#[dialog_common::test]
async fn it_reads_a_concepts_plain_value_by_a_constant_and_by_a_fold() -> Result<()> {
    let mut replicas = Replicas::open(
        &[
            "(concept :c/v :the xyz.c/v :as integer)",
            "(concept :k/w :the demo.k/w :as integer) (rule (deduce (?x :k/w ?v)) (?x :c/v* ?v-each) (?v = (max ?v-each)))",
            "(concept :k/s :the demo.k/s :as integer) (rule (deduce (?x :k/s* ?v)) (?x :c/v* ?v))",
            "(assert (x:1 :c/v* 3)) (assert (x:1 :c/v* 5)) (assert (x:2 :c/v* 7))",
        ],
        &[],
    )
    .await?;
    for (select, expected) in [
        ("(select (?t :k/w 5))", vec!["x:1"]),
        ("(select (?t :k/w 3))", vec![]),
        ("(select (?t :k/s* 3))", vec!["x:1"]),
    ] {
        assert_eq!(replicas.read(select).await?, set(&expected), "{select}");
    }
    let (rows, _) = replicas.main.submit("(select (?t :k/s* (max ?v)))").await?;
    assert_eq!(rows, ["(x:1 :k/s* 5)", "(x:2 :k/s* 7)"]);
    replicas
        .holds(&["(?p :k/w 5)", "(?p :c/v* 3)"], &["x:1"])
        .await?;
    replicas
        .holds(&["(?p :k/s* (max ?n))", "(?p :c/v* 5)"], &["x:1"])
        .await
}

/// A stored value that a relation's type does not hold is left out where
/// the relation is recursive as where it is not, in a rule over it as in a
/// select of it (#1289).
#[dialog_common::test]
async fn it_leaves_out_of_a_recursive_relation_what_its_type_does_not_hold() -> Result<()> {
    let mut replicas = Replicas::open(
        &[
            "(concept :c/n :the xyz.c/n :as natural) (concept :c/next :the xyz.c/next :as entity)
             (concept :c/m :the xyz.c/m :as natural)",
            "(deduce {:when #{(?a :c/next ?b) (?b :c/n* ?v)} :assert #{(?a :c/n* ?v)}})",
            "(assert (w:6 :c/next v:6)) (assert (w:7 :c/next v:7))",
        ],
        &[
            ("xyz.c/n", "v:6", Value::SignedInt(-1)),
            ("xyz.c/n", "v:7", Value::UnsignedInt(7)),
            ("xyz.c/n", "v:9", Value::String("x".into())),
            ("xyz.c/m", "v:6", Value::SignedInt(-1)),
            ("xyz.c/m", "v:7", Value::UnsignedInt(7)),
        ],
    )
    .await?;
    replicas.holds(&["(?p :c/n* ?v)"], &["v:7", "w:7"]).await?;
    replicas.holds(&["(?p :c/m* ?v)"], &["v:7"]).await?;
    replicas
        .holds(&["(?p :c/n* ?v)", "(?p :c/m* ?w)"], &["v:7"])
        .await
}

/// A type written on a read inside its own cycle filters that read (#1329).
#[dialog_common::test]
async fn it_filters_a_read_inside_its_own_cycle_by_the_type_written() -> Result<()> {
    let base = "(deduce {:when #{(?y :b/f ?z)} :assert #{(?z :d/p* ?y)}})";
    let cycle = "(deduce {:when #{(?w :d/p* (text ?x))} :assert #{(?x :d/p* ?w)}})";
    for rules in [[base, cycle], [cycle, base]] {
        let mut replicas = Replicas::open(
            &[
                "(concept :b/f :the xyz.b/f :as any) (concept :d/p :the xyz.d/p :as any)",
                rules[0],
                rules[1],
                "(assert (t:d :b/f t:a))",
            ],
            &[],
        )
        .await?;
        assert_eq!(
            replicas.read("(select (?p :d/p* ?v))").await?,
            set(&["t:a"])
        );
    }
    Ok(())
}

/// The claims, records and concepts of the ties below.
const TIED: &[&str] = &[
    "(concept :a/n :the xyz.a/n :as natural) (concept :a/i :the xyz.a/i :as integer)
     (concept :a/f :the xyz.a/f :as float) (concept :a/t :the xyz.a/t :as text)
     (concept :a/u :the xyz.a/u :as any) (concept :a/n8 :the xyz.a/n8 :as natural8)
     (concept :a/r :the xyz.a/r :as {:a integer}) (concept :out/any :the xyz.out/any :as any)",
    "(concept :k/c :the demo.k/c :as {:x integer}) (rule (deduce (?p :k/c {:x ?x})) (?p :a/i ?x))",
];

/// A variable tied to a constant that its read holds matches it, through a
/// member of a record and a field of a concept too; one its read does not
/// hold is refused. No form differs from another (#1044, #1156).
#[dialog_common::test]
async fn it_ties_a_read_to_a_constant_alike_in_every_form() -> Result<()> {
    let written = "(assert (x:1 :a/n 2)) (assert (x:1 :a/i 3)) (assert (x:1 :a/r {:a 3}))
         (assert (x:2 :a/n 4)) (assert (x:2 :a/i 5)) (assert (x:2 :a/r {:a 5}))";
    let documents: Vec<&str> = TIED.iter().copied().chain([written]).collect();
    let mut replicas = Replicas::open(&documents, &[]).await?;
    for premises in [
        ["(?p :a/n ?v)", "(?v = 2.0)"],
        ["(?p :a/i ?v)", "(?v = 3.0)"],
        ["(?p :k/c {:x ?x})", "(?x = 3)"],
        ["(?p :a/r {:a ?x})", "(?x = 3)"],
    ] {
        replicas.holds(&premises, &["x:1"]).await?;
    }
    for premises in [
        vec!["(?p :a/t ?x)", "(?x = 3)"],
        vec!["(?p :a/n8 ?x)", "(?x = 300)"],
        vec!["(?p :a/i ?x)", "(?x = 3.5)"],
        vec!["(?p :a/u ?h)", "(?h = 1)", "(?h = true)"],
    ] {
        replicas.refused(&premises)?;
    }
    Ok(())
}

/// A `float` that may be missing meets what an `any` claim holds by its
/// exact value, in a rule and a select alike: 2.5 is not 2 (#1142).
#[dialog_common::test]
async fn it_meets_an_optional_float_with_any_value_exactly() -> Result<()> {
    let written = r#"(assert (x:1 :a/t "t")) (assert (x:1 :a/f 3.0)) (assert (x:1 :a/u 3.0))
         (assert (x:4 :a/t "t")) (assert (x:4 :a/u 2.0))
         (assert (x:5 :a/t "t")) (assert (x:5 :a/f 2.5)) (assert (x:5 :a/u 2.0))"#;
    let documents: Vec<&str> = TIED.iter().copied().chain([written]).collect();
    let mut replicas = Replicas::open(&documents, &[]).await?;
    replicas
        .holds(
            &["(?p :a/t ?t)", "(?p :a/f (option ?y))", "(?p :a/u ?y)"],
            &["x:1"],
        )
        .await
}

/// Of several commands sent to one entity in one submission the last
/// written stands, one sent again after another too (#1278).
#[dialog_common::test]
async fn it_keeps_the_last_of_commands_sent_to_one_entity() -> Result<()> {
    for (sent, last) in [(["a", "b", "a"], "a"), (["a", "a", "b"], "b")] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(
                "(concept :n/say :the xyz.n/say :as text) (concept :n/last :the xyz.n/last :as text)
                 (rule (_ :n/say! ?t) (assert (n:1 :n/last ?t)))",
            )
            .await?;
        let commands = sent.map(|said| format!(r#"(assert (e:1 :n/say! "{said}"))"#));
        notebook.submit(&commands.join(" ")).await?;
        let (rows, _) = notebook.submit("(select (?n :n/last ?t))").await?;
        assert_eq!(rows, [format!(r#"(n:1 :n/last "{last}")"#)], "{sent:?}");
    }
    Ok(())
}

/// A write is judged by the definitions its document leaves: the document
/// that also retracts one, in either order, is judged as the write alone is
/// once the retraction has landed (#1267).
#[dialog_common::test]
async fn it_judges_a_write_as_after_the_retraction_beside_it() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let mut kept = |document: &str| -> Result<Option<String>> {
        let checked = check(&analyzer, document);
        assert_eq!(checked.refusals().count(), 0, "{document}");
        let rule = checked.steps().iter().find_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            _ => None,
        });
        analyzer.applied(&checked);
        Ok(rule)
    };
    kept(
        "(concept :c/s :the xyz.c/s :as [:done :todo]) (concept :c/t :the xyz.c/t :as text)
         (concept :out/s :the xyz.out/s :as [:done :todo]) (concept :out/t :the xyz.out/t :as text)",
    )?;
    kept("(rule (deduce (?x :app.k/w ?v)) (?x :c/s ?v))")?;
    let retracted = kept("(rule (deduce (?x :app.k/w ?v)) (?x :c/t ?v))")?
        .ok_or_else(|| anyhow::anyhow!("a concept is a rule"))?;
    let retract = format!("(uninstall {retracted})");
    let verdict = |analyzer: &Analyzer, document: &str| -> Vec<String> {
        check(analyzer, document)
            .diagnostics()
            .iter()
            .map(|diagnostic| diagnostic.message.clone())
            .collect()
    };
    let mut after = analyzer.clone();
    after.applied(&check(&analyzer, &retract));
    for into in [":out/s*", ":out/t*"] {
        let write = format!("(deduce {{:when #{{(?t :app.k/w ?v)}} :assert #{{(?t {into} ?v)}}}})");
        let alone = verdict(&after, &write);
        // The definition left gives cases the listing holds, and no text.
        assert_eq!(alone.is_empty(), into == ":out/s*", "{write}: {alone:?}");
        for document in [format!("{retract} {write}"), format!("{write} {retract}")] {
            assert_eq!(verdict(&analyzer, &document), alone, "{document}");
        }
    }
    Ok(())
}

/// Concepts that each hold the one before twice are checked however many
/// there are, in a chain and in a ring: a value written out whole at every
/// step would have 2 to the 200th members (#1279).
#[dialog_common::test]
fn it_checks_a_long_chain_of_concepts_that_hold_the_one_before_twice() -> Result<()> {
    let analyzer = Analyzer::new()?;
    let concept = |at: usize, reads: &str| {
        format!("(rule (deduce (?x :app.k/w{at} {{:m ?v :n ?v}})) (?x {reads} ?v))")
    };
    let mut chain = vec![
        "(concept :c/t :the xyz.c/t :as text)".to_string(),
        concept(0, ":c/t"),
    ];
    chain.extend((1..200).map(|at| concept(at, &format!(":app.k/w{}", at - 1))));
    let mut ring = chain.clone();
    ring.push(concept(0, ":app.k/w199"));
    for document in [chain, ring] {
        let checked = check(&analyzer, &document.join("\n"));
        assert_eq!(checked.refusals().count(), 0);
        assert!(checked.steps().len() >= 200);
    }
    Ok(())
}

/// A number written into a read of a float that a rule derives is compared
/// with what is derived, in the read, tied to its variable and under
/// `unless`: it was ignored there, and every subject was found (#1110).
#[dialog_common::test]
async fn it_compares_a_written_number_with_a_derived_float() -> Result<()> {
    let mut replicas = Replicas::open(
        &[
            "(concept :n/w :the xyz.n/w :as float) (concept :h/r :the xyz.h/r :as float)
             (concept :o/read :the xyz.o/read :as text) (concept :o/tied :the xyz.o/tied :as text)
             (concept :o/none :the xyz.o/none :as text) (concept :o/not :the xyz.o/not :as text)
             (concept :k/read :the xyz.k/read :as {:v text})",
            "(deduce {:when #{(?t :n/w* ?x)} :assert #{(?t :h/r* ?x)}})",
            r#"(deduce {:when #{(?t :h/r* 1.5)} :assert #{(?t :o/read* "y")}})"#,
            r#"(deduce {:when #{(?t :h/r* ?v) (?v = 1.5)} :assert #{(?t :o/tied* "y")}})"#,
            r#"(deduce {:when #{(?t :h/r* 0.5)} :assert #{(?t :o/none* "y")}})"#,
            r#"(deduce {:when #{(?t :n/w* _) (unless (?t :h/r* 1.5))} :assert #{(?t :o/not* "y")}})"#,
            r#"(rule (deduce (?t :k/read* {:v "y"})) (?t :h/r* 1.5))"#,
        ],
        &[
            ("xyz.n/w", "n:1", Value::Float(1.0)),
            ("xyz.n/w", "n:2", Value::Float(1.5)),
            ("xyz.n/w", "n:3", Value::Float(0.1)),
        ],
    )
    .await?;
    for (relation, found) in [
        (":h/r* ?v", set(&["n:1", "n:2", "n:3"])),
        (":h/r* 1.5", set(&["n:2"])),
        (":h/r* 0.5", set(&[])),
        (":o/read* ?v", set(&["n:2"])),
        (":o/tied* ?v", set(&["n:2"])),
        (":o/none* ?v", set(&[])),
        (":o/not* ?v", set(&["n:1", "n:3"])),
        (":k/read* {:v ?v}", set(&["n:2"])),
    ] {
        let select = format!("(select (?t {relation}))");
        assert_eq!(replicas.read(&select).await?, found, "{select}");
    }
    Ok(())
}

/// A value read as a natural by its claim and by `claim-one`, which names no
/// type, meets by its exact value, as two reads of facts do: a 4 does not
/// meet a 4.3. An optional read of another number type is refused at the
/// check, in either order (#1135).
#[dialog_common::test]
async fn it_reads_one_value_by_claim_one_as_the_facts_do() -> Result<()> {
    let float = |value: &str| format!("(_ claim-one {{:the :xyz.a/f :of ?q :is {value}}})");
    let mut replicas = Replicas::open(
        &[
            "(concept :a/n :the xyz.a/n :as natural) (concept :a/f :the xyz.a/f :as float)
           (concept :o/plain :the xyz.o/plain :as any) (concept :o/option :the xyz.o/option :as any)
           (concept :o/float :the xyz.o/float :as any) (concept :o/fact :the xyz.o/fact :as any)
           (concept :out/any :the xyz.out/any :as any)
           (concept :k/plain :the xyz.k/plain :as {:v any})
           (concept :k/option :the xyz.k/option :as {:v any})
           (concept :k/float :the xyz.k/float :as {:v any})
           (concept :k/fact :the xyz.k/fact :as {:v any})",
        ],
        &[
            ("xyz.a/n", "x:1", Value::UnsignedInt(4)),
            ("xyz.a/f", "x:1", Value::Float(4.3)),
            ("xyz.a/n", "x:2", Value::UnsignedInt(4)),
            ("xyz.a/f", "x:2", Value::Float(4.0)),
            ("xyz.a/n", "x:5", Value::UnsignedInt(3)),
            ("xyz.a/f", "x:5", Value::Float(3.0)),
        ],
    )
    .await?;
    for (name, premise) in [
        ("plain", float("?y")),
        ("option", float("(option ?y)")),
        ("float", float("(float ?y)")),
        ("fact", "(?q :a/f ?y)".to_string()),
    ] {
        let body = format!("(?q :a/n ?y) {premise}");
        replicas
            .write(&format!(
                "(deduce {{:when #{{{body}}} :assert #{{(?q :o/{name}* ?y)}}}})
                 (rule (deduce (?q :k/{name}* {{:v ?y}})) {body})"
            ))
            .await?;
        for select in [
            format!("(select {body})"),
            format!("(select (?q :o/{name}* ?y))"),
            format!("(select (?q :k/{name}* {{:v ?y}}))"),
        ] {
            assert_eq!(
                replicas.read(&select).await?,
                set(&["x:2", "x:5"]),
                "{select}"
            );
        }
    }

    replicas.refused(&[
        "(?p :a/n ?y)",
        "(_ claim-one {:the :xyz.a/f :of ?p :is (option (float ?y))})",
    ])?;
    Ok(())
}
