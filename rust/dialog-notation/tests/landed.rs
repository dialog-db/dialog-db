//! A check changes nothing: what a document defines and retracts is in
//! force once its host says it is on the branch
//! ([`Analyzer::applied`]). A document that uses what another defines is
//! refused until then, as it would find nothing on the branch.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result, bail};
use dialog_notation::apply::Writer;
use dialog_notation::view::shape::ShapeError;
use dialog_notation::{
    Analyzer, ApplyError, Checked, Error, Step, answer, apply, check, check_forms, check_trees,
    parse, stage,
};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::{Branch, CommitError};

#[path = "../examples/layered_todo/host.rs"]
#[allow(dead_code)]
mod host;
use host::Host;

#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;

const CLAIMS: &str = "(claim (:task/name text) :app.task/name)
(claim (:task/done boolean) :app.task/done)
(claim (:task/flag boolean) :app.task/flag)
(claim (:task/view any) :app.task/view)
(claim (:task/busy boolean) :app.task/busy)
(claim (:sub/task entity) :app.sub/task)
(claim (:sub/name text) :app.sub/name)";

const TASK: &str = r#"(assert (t:1 :task/name "a" :task/done false))"#;

/// A concept of the tasks not done.
const OPEN: &str = "(concept (?t :task/open ?n) (?t :task/name ?n) (?t :task/done false))";

/// Writes into a layer the branch does not have: the check takes it, the
/// commit is refused, and nothing of its document lands.
const NOWHERE: &str = r#"(assert (t:9 :task/name "z" :in session:nowhere))"#;

/// The same through the example's host, whose stack binds its session.
const UNBOUND: &str = r#"(assert (t:9 :task/name "z" :in memory:nowhere))"#;

/// Documents using the concept, each with a document written after it, the
/// select that shows what it made and what that answers where the concept
/// is on the branch.
const USES: [(&str, &str, &str, &[&str]); 4] = [
    (
        "(select (?t :task/open ?n))",
        "",
        "(select (?t :task/open ?n))",
        &[r#"(t:1 :task/open "a")"#],
    ),
    (
        "(deduce (?t :task/flag true) (?t :task/open _))",
        "",
        "(select (?t :task/flag ?n))",
        &["(t:1 :task/flag true)"],
    ),
    (
        "(deduce (?t :task/flag true) (?t :task/name _) (unless (?t :task/open _)))",
        "",
        "(select (?t :task/flag ?n))",
        &[],
    ),
    (
        "(effect (?t :task/open _) :name :app.task/mark (assert (?t :task/flag true)))",
        r#"(assert (t:2 :task/name "b" :task/done false))"#,
        "(select (?t :task/flag ?n))",
        &["(t:1 :task/flag true)", "(t:2 :task/flag true)"],
    ),
];

/// A branch and the analyzer of what a host said is on it.
struct Kept<'a, E> {
    branch: Branch,
    analyzer: Analyzer,
    env: &'a E,
}

fn analyzer() -> Result<Analyzer> {
    Ok(Analyzer::new()?.with_policies(dialog_html::policies()))
}

/// The refusals of `checked`.
fn refusals(checked: &Checked) -> Vec<Error> {
    checked
        .refusals()
        .filter_map(|refused| refused.refusal.clone())
        .collect()
}

/// `checked`, nothing of it refused.
fn taken(checked: Checked) -> Result<Checked> {
    if let Some(refused) = checked.refusals().next() {
        bail!("refused: {}", refused.message);
    }
    Ok(checked)
}

impl<'a, E: Writer> Kept<'a, E> {
    /// `branch` with `documents` on it.
    async fn open(branch: Branch, env: &'a E, documents: &[&str]) -> Result<Self> {
        let mut kept = Kept {
            branch,
            analyzer: analyzer()?,
            env,
        };
        for document in documents {
            kept.write(document).await?;
        }
        Ok(kept)
    }

    async fn write(&mut self, text: &str) -> Result<Checked> {
        let checked = taken(check(&self.analyzer, text))?;
        self.land(&checked).await?;
        Ok(checked)
    }

    /// Apply `checked`, which is in force once it landed.
    async fn land(&mut self, checked: &Checked) -> Result<(), ApplyError> {
        apply(&mut self.analyzer, &self.branch, checked, self.env).await?;
        Ok(())
    }

    /// What `select` answers, as text, sorted.
    async fn rows(&self, select: &str) -> Result<Vec<String>> {
        let checked = taken(check(&self.analyzer, select))?;
        let mut rows = Vec::new();
        for form in answer(&self.branch, &checked, self.env).await.forms {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
        rows.sort();
        Ok(rows)
    }
}

/// Whether `errors` are the one refusal of a relation nothing declares.
fn undeclared(errors: &[Error]) -> bool {
    matches!(errors, [Error::Undeclared(name)] if name == ":task/open")
}

/// A way to check a document.
type Way = fn(&Analyzer, &str) -> Result<Checked>;

/// The three ways a document is checked.
fn ways() -> [(&'static str, Way); 3] {
    [
        ("whole", |analyzer, text| Ok(check(analyzer, text))),
        ("form by form", |analyzer, text| {
            Ok(check_forms(analyzer, text))
        }),
        ("as trees", |analyzer, text| {
            Ok(check_trees(analyzer, parse(text)?))
        }),
    ]
}

/// A concept only checked, or checked and failed to land, is used by
/// nothing: each use of it is refused as undeclared and writes nothing.
/// Once it lands each use is taken and answers.
#[dialog_common::test]
async fn it_refuses_a_use_of_what_never_landed() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let mut opened = 0;
    for (way, checked) in ways() {
        for (used, then, select, answered) in USES {
            for fails in [false, true] {
                opened += 1;
                let name = format!("b{opened}");
                let branch = repo.branch(name.as_str()).open().perform(&env).await?;
                let mut kept = Kept::open(branch, &env, &[CLAIMS, TASK]).await?;
                let case = format!("{way}, failed {fails}: {used}");

                if fails {
                    let failing = checked(&kept.analyzer, &format!("{OPEN}\n{NOWHERE}"))?;
                    let landed = kept.land(&taken(failing)?).await;
                    assert!(
                        matches!(
                            landed,
                            Err(ApplyError::Commit(CommitError::UnboundLayer { .. }))
                        ),
                        "{case}: {landed:?}"
                    );
                } else {
                    taken(checked(&kept.analyzer, OPEN)?)?;
                }
                let before = kept.branch.revision();
                let refused = checked(&kept.analyzer, used)?;
                assert!(undeclared(&refusals(&refused)), "{case}");
                assert!(refused.steps().is_empty(), "{case}");
                let applied = apply(&mut kept.analyzer, &kept.branch, &refused, &env).await;
                assert!(
                    way == "form by form" || matches!(applied, Err(ApplyError::Refused(_))),
                    "{case}"
                );
                assert_eq!(kept.branch.revision(), before, "{case}: nothing is written");

                let open = taken(checked(&kept.analyzer, OPEN)?)?;
                kept.land(&open).await?;
                let used = taken(checked(&kept.analyzer, used)?)?;
                kept.land(&used).await?;
                if !then.is_empty() {
                    kept.write(then).await?;
                }
                assert_eq!(kept.rows(select).await?, answered, "{case}");
            }
        }
    }
    Ok(())
}

/// A rule the branch still holds is not forgotten by a retraction only
/// checked: a shape of what it reads as stored is refused, and is kept
/// once the retraction lands.
#[dialog_common::test]
async fn it_forgets_a_rule_once_its_retraction_lands() -> Result<()> {
    const VIEW: &str = "(deduce (?t :task/view {:name ?n :subs [... #{{:name ?l}}]})
  (?t :task/name ?n) (?s :sub/task ?t) (?s :sub/name ?l))";
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut kept = Kept::open(branch, &env, &[CLAIMS]).await?;
    let busy = kept
        .write("(deduce (?t :task/busy true) (?t :task/view ?v))")
        .await?;
    let rule = busy
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this()),
            _ => None,
        })
        .context("the rule")?;
    let retraction = taken(check(&kept.analyzer, &format!("(retract {rule})")))?;
    let refused = refusals(&check(&kept.analyzer, VIEW));
    assert!(
        matches!(
            refused.as_slice(),
            [Error::Shape(ShapeError::Stored { .. })]
        ),
        "{refused:?}"
    );
    kept.land(&retraction).await?;
    taken(check(&kept.analyzer, VIEW))?;
    Ok(())
}

/// Documents two hosts of one branch land, each checked by an analyzer that
/// does not know the other, are both in force in one told of both, and a
/// later document is told the same of them in either order. A concept both define has both definitions, as the
/// branch holds both rules; a relation both claim, each for an attribute
/// of its own, is refused as ambiguous where a use fits both.
#[dialog_common::test]
async fn it_puts_documents_checked_apart_in_force_in_either_order() -> Result<()> {
    let first = format!(
        "{OPEN}
(claim (:task/own text) :app.first/own)
(claim (:task/both text) :app.first/both)
(concept (?t :task/pair ?n) (?t :task/name ?n))"
    );
    let second = "(concept (?t :task/closed ?n) (?t :task/name ?n) (?t :task/done true))
(concept (?t :task/open ?n) (?t :task/name ?n) (?t :task/done true))
(claim (:task/other text) :app.second/other)
(claim (:task/both text) :app.second/both)
(deduce (?t :task/flag true) (?t :task/closed _))";
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let mut told = Vec::new();
    for order in [[0, 1], [1, 0]] {
        let name = format!("o{}", order[0]);
        let branch = repo.branch(name.as_str()).open().perform(&env).await?;
        let mut kept = Kept::open(
            branch,
            &env,
            &[
                CLAIMS,
                TASK,
                r#"(assert (t:2 :task/name "b" :task/done true))"#,
            ],
        )
        .await?;
        let apart = [
            taken(check(&kept.analyzer, &first))?,
            taken(check(&kept.analyzer, second))?,
        ];
        let each = [kept.analyzer.clone(), kept.analyzer.clone()];
        for at in order {
            let mut host = each[at].clone();
            apply(&mut host, &kept.branch, &apart[at], &env).await?;
            kept.analyzer.applied(&apart[at]);
        }
        assert_eq!(
            kept.rows("(select (?t :task/open ?n))").await?,
            [r#"(t:1 :task/open "a")"#, r#"(t:2 :task/open "b")"#],
            "{order:?}: both definitions stand"
        );
        assert_eq!(
            kept.rows("(select (?t :task/closed ?n))").await?,
            [r#"(t:2 :task/closed "b")"#],
            "{order:?}"
        );
        assert_eq!(kept.rows("(select (?t :task/pair ?n))").await?.len(), 2);
        let both = refusals(&check(&kept.analyzer, "(select (?t :task/both ?n))"));
        assert!(
            matches!(both.as_slice(), [Error::Several(_, claims, _)]
                if claims.iter().any(|claim| claim.contains(":app.first/both"))
                    && claims.iter().any(|claim| claim.contains(":app.second/both"))),
            "{order:?}: {both:?}"
        );
        let mut said = Vec::new();
        for document in [
            "(select (?t :task/own ?n))",
            "(select (?t :task/other ?n))",
            "(deduce (?t :task/busy true) (?t :task/open _) (?t :task/closed _))",
            r#"(assert (t:1 :task/open "x"))"#,
            r#"(assert (t:1 :task/pair "x"))"#,
        ] {
            let checked = check(&kept.analyzer, document);
            said.push((
                checked
                    .analyzed()
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>(),
                checked
                    .diagnostics()
                    .iter()
                    .map(|said| said.message.clone())
                    .collect::<Vec<_>>(),
            ));
        }
        told.push(said);

        // Either document is taken again as it stands, and changes
        // nothing; a name of its own reaches the attribute meant.
        for (again, read) in [(first.as_str(), "?n"), (second, "(text ?n)")] {
            kept.write(again).await?;
            let select = format!("(select (?t :task/both {read}))");
            let both = refusals(&check(&kept.analyzer, &select));
            assert!(
                matches!(both.as_slice(), [Error::Several(_, claims, _)] if claims.len() == 2),
                "{order:?}: {both:?}"
            );
        }
        kept.write("(claim (:task/mine text) :app.first/both)")
            .await?;
        kept.write(r#"(assert (t:1 :task/mine "chosen"))"#).await?;
        assert_eq!(
            kept.rows("(select (?t :task/mine ?n))").await?,
            [r#"(t:1 :task/mine "chosen")"#],
            "{order:?}"
        );
    }
    assert_eq!(told[0], told[1], "one state, whichever landed first");
    Ok(())
}

/// Documents checked apart that give one concept other members, or retract
/// what gave it some, leave in force what the definitions left would alone,
/// in whichever order they land: a retraction takes its members with it,
/// though another document was checked while they were there, and one that
/// writes the definition again after retracting it keeps it.
#[dialog_common::test]
async fn it_reads_a_concept_by_the_definitions_left_in_whatever_order_they_land() -> Result<()> {
    let wide = "(concept (?t :task/part {:name ?n :also ?n}) (?t :task/name ?n))";
    let one = "(concept (?t :task/part {:name ?n}) (?t :task/name ?n) (?t :task/done true))";
    let other =
        "(concept (?t :task/part {:name ?n :done ?d}) (?t :task/name ?n) (?t :task/done ?d))";
    let mut base = analyzer()?;
    base.applied(&taken(check(&base, CLAIMS))?);
    let mut held = base.clone();
    let checked = taken(check(&held, wide))?;
    held.applied(&checked);
    let rule = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this()),
            _ => None,
        })
        .context("the rule")?;
    let retract = format!("(retract {rule})");
    let says = |analyzer: &Analyzer| -> Vec<String> {
        [
            "(select (?t :task/part {:name ?n}))",
            "(select (?t :task/part {:name ?n :also ?a}))",
            "(select (?t :task/part {:name ?n :done ?d}))",
            "(select (?t :task/part ?p))",
            "(concept (?t :task/whole {:all ?p}) (?t :task/part ?p))",
            r#"(assert (t:1 :task/part {:name "x"}))"#,
        ]
        .into_iter()
        .map(|text| {
            let checked = check(analyzer, text);
            let said: Vec<_> = checked
                .diagnostics()
                .iter()
                .map(|said| &said.message)
                .collect();
            format!("{text}: {said:?} {:?}", checked.analyzed())
        })
        .collect()
    };
    let again = format!("{retract} {wide}");
    let anew = format!("{retract} {one}");
    for (from, documents, left) in [
        (&base, [wide, one], vec![wide, one]),
        (&base, [one, other], vec![one, other]),
        (&held, [retract.as_str(), one], vec![one]),
        (&held, [retract.as_str(), other], vec![other]),
        (&held, [anew.as_str(), other], vec![one, other]),
        (&held, [again.as_str(), one], vec![wide, one]),
    ] {
        let mut expected = base.clone();
        for document in &left {
            let checked = taken(check(&expected, document))?;
            expected.applied(&checked);
        }
        for by_form in [false, true] {
            let read = |text: &str| match by_form {
                true => taken(check_forms(from, text)),
                false => taken(check(from, text)),
            };
            let apart = [read(documents[0])?, read(documents[1])?];
            for order in [[0, 1], [1, 0]] {
                let mut told = from.clone();
                for at in order {
                    told.applied(&apart[at]);
                }
                assert_eq!(says(&told), says(&expected), "{documents:?} {order:?}");
            }
        }
    }
    Ok(())
}

/// A definition checked while another of the same shape stood is in force
/// once its document lands, though a retraction checked apart from it took
/// the other away before: in every order, one told twice, and beside a third
/// document that says another thing of the name.
#[dialog_common::test]
async fn it_keeps_a_definition_checked_beside_one_retracted_since() -> Result<()> {
    let mut base = analyzer()?;
    base.applied(&taken(check(&base, CLAIMS))?);
    // The claims a refusal lists are in the order they were told, so its
    // words are compared in none.
    let words = |said: &str| {
        let words = said.split_whitespace();
        let mut words: Vec<_> = words
            .map(|word| word.trim_matches([',', ':']).to_string())
            .collect();
        words.sort();
        words
    };
    let says = |analyzer: &Analyzer, name: &str, value: &str| -> Vec<String> {
        [
            format!("(select (?t :{name} {value}))"),
            format!("(select (?t :{name} ?p))"),
            format!("(select (?t :{name} {{:done ?d}}))"),
            format!("(concept (?t :task/whole {{:all ?p}}) (?t :{name} ?p))"),
            format!(r#"(assert (t:1 :{name} "x"))"#),
        ]
        .into_iter()
        .map(|text| {
            let checked = check(analyzer, &text);
            let said = checked.diagnostics().iter();
            let said: Vec<_> = said.map(|said| words(&said.message)).collect();
            format!("{text}: {said:?} {:?}", checked.analyzed())
        })
        .collect()
    };
    for (name, value) in [
        ("task/part", "{:name ?n}"),
        ("task/part", "?n"),
        ("demo.task/part", "{:name ?n}"),
        ("demo.task/part", "?n"),
    ] {
        let stood = format!("(concept (?t :{name} {value}) (?t :task/name ?n))");
        let anew =
            format!("(concept (?t :{name} {value}) (?t :task/name ?n) (?t :task/done true))");
        let mut held = base.clone();
        let checked = taken(check(&held, &stood))?;
        held.applied(&checked);
        let rule = checked
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Deduce(rule) => Some(rule.this()),
                _ => None,
            })
            .context("the rule")?;
        let retract = format!("(retract {rule})");
        let mut others = vec![
            None,
            Some(format!(
                "(concept (?t :{name} {{:done ?d}}) (?t :task/done ?d))"
            )),
        ];
        // A name in full is not one to claim.
        if !name.starts_with("demo") && value != "?n" {
            others.push(Some(format!("(claim (:{name} text) :app.{name})")));
        }
        for other in &others {
            let mut expected = base.clone();
            for document in [Some(&anew), other.as_ref()].into_iter().flatten() {
                let checked = taken(check(&expected, document))?;
                expected.applied(&checked);
            }
            let expected = says(&expected, name, value);
            assert!(
                expected[0].contains(": [] "),
                "read by the definition left: {}",
                expected[0]
            );
            for by_form in [false, true] {
                let read = |text: &str| match by_form {
                    true => taken(check_forms(&held, text)),
                    false => taken(check(&held, text)),
                };
                let retract = ("retract", read(&retract)?);
                let anew = ("anew", read(&anew)?);
                let other = other.as_deref().map(read).transpose()?;
                let other = other.map(|checked| ("other", checked));
                let mut orders = vec![
                    vec![&retract, &anew],
                    vec![&anew, &retract],
                    vec![&retract, &anew, &retract],
                    vec![&retract, &retract, &anew],
                    vec![&retract, &anew, &anew],
                    vec![&anew, &retract, &anew],
                ];
                if let Some(other) = &other {
                    orders = orders
                        .iter()
                        .flat_map(|order| {
                            (0..=order.len()).map(move |at| {
                                let mut order = order.clone();
                                order.insert(at, other);
                                order
                            })
                        })
                        .collect();
                }
                for order in orders {
                    let mut told = held.clone();
                    for (_, document) in &order {
                        told.applied(document);
                    }
                    let order: Vec<_> = order.iter().map(|(which, _)| which).collect();
                    assert_eq!(says(&told, name, value), expected, "{order:?}");
                }
            }
        }
    }
    Ok(())
}

/// An analyzer opened over a branch that holds the documents already knows
/// them once it is told so, as the one that applied them does, and a
/// document said to have landed twice is in force once: its rule retracted
/// is forgotten.
#[dialog_common::test]
async fn it_knows_a_reopened_branch_once_told_what_it_holds() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let documents = [CLAIMS, TASK, OPEN];
    drop(Kept::open(branch, &env, &documents).await?);

    let branch = repo.branch("main").open().perform(&env).await?;
    let mut kept = Kept::open(branch, &env, &[]).await?;
    for document in documents {
        let held = taken(check(&kept.analyzer, document))?;
        kept.analyzer.applied(&held);
        kept.analyzer.applied(&held);
    }
    assert_eq!(
        kept.rows("(select (?t :task/open ?n))").await?,
        [r#"(t:1 :task/open "a")"#]
    );
    let write = r#"(assert (t:1 :task/open "x"))"#;
    let refused = refusals(&check(&kept.analyzer, write));
    assert!(
        matches!(
            refused.as_slice(),
            [Error::Derived(derived)] if derived.relation == ":task/open"
        ),
        "known as a concept: {refused:?}"
    );
    Ok(())
}

/// The example's host: a document only read ([`Host::rows`]) and one whose
/// commit failed define nothing, and one that landed does.
#[dialog_common::test]
async fn it_defines_nothing_in_the_example_host_until_a_send_lands() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let document = format!(
        "{CLAIMS}
(claim (:task/page {{:html any}}) :app.task/page)
{TASK}
(view/html (?t :task/page ?h) (?t :task/name ?n) (?h = [:p ?n]))
(select (t:1 :task/page ?v))"
    );
    let select = "(select (?t :task/open ?n))";
    let mut host = Host::open(branch.clone(), &document, true, &env).await?;
    host.rows(OPEN, &env).await?;
    assert!(host.rows(select, &env).await.is_err(), "only read");
    let failed = host.send(&format!("{OPEN}\n{UNBOUND}"), &env).await;
    assert!(
        failed.as_ref().is_err_and(|error| matches!(
            error.downcast_ref::<CommitError>(),
            Some(CommitError::UnboundLayer { .. })
        )),
        "{failed:?}"
    );
    assert!(host.rows(select, &env).await.is_err(), "failed to land");
    host.send(OPEN, &env).await?;
    assert_eq!(host.rows(select, &env).await?, [r#"(t:1 :task/open "a")"#]);

    let mut reopened = Host::open(branch, &format!("{document}\n{OPEN}"), false, &env).await?;
    assert_eq!(
        reopened.rows(select, &env).await?,
        [r#"(t:1 :task/open "a")"#],
        "a branch that holds the document"
    );
    Ok(())
}

/// A document taken with a warning lands as any other: what it defines is
/// used by the documents after it.
#[dialog_common::test]
fn it_puts_a_document_only_warned_of_in_force() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let claims = check(&analyzer, CLAIMS);
    analyzer.applied(&claims);
    let document = "(concept (?t :task/open ?n) (?t :task/name ?n))
        (deduce (?t :task/flag ?n) (?t :task/open ?n))";
    let used = "(select (?t :task/open ?n))";
    for checked in [check(&analyzer, document), check_forms(&analyzer, document)] {
        assert_eq!(checked.refusals().count(), 0, "{:?}", checked.diagnostics());
        assert_eq!(checked.diagnostics().len(), 1, "one warning");
        assert!(undeclared(&refusals(&check(&analyzer, used))));
        let mut landed = analyzer.clone();
        landed.applied(&checked);
        assert_eq!(check(&landed, used).refusals().count(), 0);
    }
    Ok(())
}

/// A task's view, kept as a shape.
const VIEW: &str = "(deduce (?t :task/view {:name ?n :subs [... #{{:name ?l}}]})
  (?t :task/name ?n) (?s :sub/task ?t) (?s :sub/name ?l))";

/// A rule that reads the view as stored.
const BUSY: &str = "(deduce (?t :task/busy true) (?t :task/view ?v))";

/// [`VIEW`] and [`BUSY`] checked before either landed are each accepted.
/// The one applied second is refused as out of date, whichever it is: by
/// `apply`, and by `stage` on the branch and through a stack. Nothing is
/// written and nothing is put in force. Checked again it is refused for the
/// clash itself. A document checked before facts alone landed is applied.
async fn refuses_what_was_checked_before_another_landed<E: Writer>(
    branch: Branch,
    env: &E,
    first: &str,
    second: &str,
) -> Result<()> {
    let mut kept = Kept::open(branch, env, &[CLAIMS]).await?;
    let landing = taken(check(&kept.analyzer, first))?;
    let waiting = taken(check(&kept.analyzer, second))?;
    kept.write(TASK).await?;
    kept.land(&landing).await?;

    let before = kept.branch.revision();
    let current = check(&kept.analyzer, OPEN);
    let applied = kept.land(&waiting).await;
    assert!(matches!(applied, Err(ApplyError::Stale)), "{applied:?}");
    assert!(
        ApplyError::Stale.to_string().contains("check it again"),
        "{}",
        ApplyError::Stale
    );
    let staged = stage(kept.branch.transaction(), &kept.analyzer, &waiting, env).await;
    assert!(matches!(staged.err(), Some(ApplyError::Stale)));
    let stack = kept.branch.stack().perform(env).await?;
    let staged = stage(stack.transaction(), &kept.analyzer, &waiting, env).await;
    assert!(matches!(staged.err(), Some(ApplyError::Stale)));
    kept.branch.refresh(env).await?;
    assert_eq!(kept.branch.revision(), before, "nothing is written");
    assert!(kept.analyzer.is_current(&current), "nothing is in force");

    let again = check(&kept.analyzer, second);
    assert!(
        matches!(
            refusals(&again).as_slice(),
            [Error::Unsupported(_)] | [Error::Shape(ShapeError::Stored { .. })]
        ),
        "{:?}",
        refusals(&again)
    );
    let applied = kept.land(&again).await;
    assert!(
        matches!(applied, Err(ApplyError::Refused(_))),
        "{applied:?}"
    );
    kept.land(&current).await?;
    assert_eq!(
        kept.rows("(select (?t :task/open ?n))").await?,
        [r#"(t:1 :task/open "a")"#]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_to_apply_what_was_checked_before_another_landed() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    for (name, first, second) in [("one", VIEW, BUSY), ("other", BUSY, VIEW)] {
        let branch = repo.branch(name).open().perform(&env).await?;
        refuses_what_was_checked_before_another_landed(branch, &env, first, second).await?;
    }
    Ok(())
}

/// The same on the filesystem provider, which the browser does not have:
/// [`it_refuses_to_apply_what_was_checked_before_another_landed`] covers it
/// there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_to_apply_what_was_checked_before_another_landed_on_a_filesystem_branch()
-> Result<()> {
    for (first, second) in [(VIEW, BUSY), (BUSY, VIEW)] {
        let root = tempfile::tempdir()?;
        let (env, branch) = filesystem::branch(root.path()).await?;
        refuses_what_was_checked_before_another_landed(branch, &env, first, second).await?;
    }
    Ok(())
}
