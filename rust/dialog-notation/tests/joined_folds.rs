//! A concept electing in its head and a fold in a premise, joined with
//! other premises: they answer for each subject what they answer alone,
//! and read what the join asks for and not the whole relation (#1551).

#![allow(deprecated)]

use std::collections::BTreeMap;

use anyhow::{Result, bail};
use dialog_notation::{Analyzer, answer, check};
use dialog_repository::HeldCaches;
use dialog_repository::helpers::Counting;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = "(claim (:k/m* integer) :mx.k/m)
(claim (:k/n* integer) :mx.k/n)
(claim (:k/o integer) :mx.k/o)";

const ELECTING: &str = "(concept (?x :k/most {:v (max ?v)}) (?x :k/m* ?v))
(concept (?x :k/least {:v (min ?v)}) (?x :k/m* ?v))
(concept (?x :k/top {:v (max ?v)}) (?x :k/m* ?v :in ?layer))
(concept (?x :k/each* {:v ?v}) (?x :k/m* ?v))";

/// The values of a subject, `:k/m*`'s and those a rule concludes from
/// `:k/n*`.
type Held = BTreeMap<usize, Vec<i64>>;

/// A notebook of twelve subjects holding none to three values each, every
/// second one through a rule where `derives`, and what each holds.
async fn holding(derives: bool) -> Result<(Notebook, Held)> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    if derives {
        notebook
            .submit("(deduce (?x :k/m* ?v) (?x :k/n* ?v))")
            .await?;
    }
    notebook.submit(ELECTING).await?;
    let mut held = Held::new();
    let mut text = String::new();
    for subject in 0..12usize {
        text.push_str(&format!("(assert (p:{subject} :k/o {}))", subject % 3));
        let values = held.entry(subject).or_default();
        for at in 0..subject % 4 {
            let value = ((subject * 7 + at * 5) % 11) as i64 - 4;
            let relation = if derives && at % 2 == 1 { "n" } else { "m" };
            text.push_str(&format!("(assert (p:{subject} :k/{relation}* {value}))"));
            values.push(value);
        }
    }
    notebook.submit(&text).await?;
    Ok((notebook, held))
}

/// The rows a read joined with `:k/o` should give: `answer` of the values
/// of each subject `within` keeps, a row said by its first member.
fn joined(
    held: &Held,
    within: impl Fn(usize) -> bool,
    answer: impl Fn(usize, &[i64]) -> Option<String>,
) -> Vec<String> {
    let mut rows: Vec<String> = held
        .iter()
        .filter(|(subject, _)| within(**subject))
        .filter_map(|(subject, values)| {
            let said = answer(*subject, values)?;
            Some(format!("(p:{subject} {said})"))
        })
        .collect();
    rows.sort();
    rows
}

/// Joined with `:k/o`, for one of its values and for all, an election in a
/// concept's head and a fold in a premise say of each subject what the
/// subject's own values say, with a rule concluding some of them and
/// without.
#[dialog_common::test]
async fn it_answers_a_join_with_what_each_subject_holds() -> Result<()> {
    for derives in [false, true] {
        let (mut notebook, held) = holding(derives).await?;
        for of in [None, Some(0), Some(1), Some(2)] {
            let asked = of.map_or("?o".to_string(), |of: usize| of.to_string());
            let within = |subject: usize| of.is_none_or(|of| subject % 3 == of);
            for (concept, greatest) in [("most", true), ("least", false), ("top", true)] {
                let picked = |values: &[i64]| match greatest {
                    true => values.iter().max().copied(),
                    false => values.iter().min().copied(),
                };
                assert_eq!(
                    notebook
                        .submit(&format!(
                            "(select (?x :k/{concept} {{:v ?v}}) (?x :k/o {asked}))"
                        ))
                        .await?
                        .0,
                    joined(&held, within, |_, values| {
                        picked(values).map(|value| format!(":k/{concept} {{:v {value}}}"))
                    }),
                    "{concept} of {asked}, derives {derives}"
                );
            }
            assert_eq!(
                notebook
                    .submit(&format!("(select (?x :k/m* (count ?v)) (?x :k/o {asked}))"))
                    .await?
                    .0,
                joined(&held, within, |_, values| {
                    Some(format!(":k/m* {}", values.len()))
                }),
                "count of {asked}, derives {derives}"
            );
        }
    }
    Ok(())
}

/// A value asked of the elected field asks whether it is the one elected:
/// it never narrows what is elected among, joined or alone.
#[dialog_common::test]
async fn it_never_elects_among_the_value_asked_for() -> Result<()> {
    for derives in [false, true] {
        let (mut notebook, held) = holding(derives).await?;
        for (concept, greatest) in [("most", true), ("least", false), ("top", true)] {
            for asked in -4..=6 {
                let is = |values: &[i64]| match greatest {
                    true => values.iter().max() == Some(&asked),
                    false => values.iter().min() == Some(&asked),
                };
                assert_eq!(
                    notebook
                        .submit(&format!(
                            "(select (?x :k/{concept} {{:v {asked}}}) (?x :k/o ?o))"
                        ))
                        .await?
                        .0,
                    joined(
                        &held,
                        |_| true,
                        |_, values| { is(values).then(|| format!(":k/{concept} {{:v {asked}}}")) }
                    ),
                    "{concept} {asked}, derives {derives}"
                );
            }
        }
    }
    Ok(())
}

/// How many blocks `select` reads of a branch of which nothing is held.
async fn cold(notebook: &Notebook, analyzer: &Analyzer, select: &str) -> Result<(usize, u64)> {
    let checked = check(&mut analyzer.clone(), select);
    if let Some(refused) = checked.refusals().next() {
        bail!("{select}: {}", refused.message);
    }
    HeldCaches::of(&notebook.operator).release(notebook.branch.of());
    let counting = Counting::new(notebook.operator.clone());
    let mut rows = 0;
    for form in answer(&notebook.branch, &checked, &counting).await.forms {
        rows += form.answered?.len();
    }
    Ok((rows, counting.block_reads()))
}

/// A join of a few subjects with an election or a fold reads the blocks a
/// concept that elects nothing reads for them, and one to find that
/// nothing is stored under a relation the concept's rule concludes; not
/// every subject's.
#[dialog_common::test]
async fn it_reads_the_subjects_joined_and_no_others() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let mut analyzer = Analyzer::new()?;
    for text in [CLAIMS, ELECTING] {
        check(&mut analyzer, text);
        notebook.submit(text).await?;
    }
    for chunk in 0..2 {
        let text: String = (chunk * 500..(chunk + 1) * 500)
            .map(|subject| {
                format!(
                    "(assert (p:{subject} :k/o {}))(assert (p:{subject} :k/m* {}))",
                    subject % 200,
                    subject % 7
                )
            })
            .collect();
        notebook.submit(&text).await?;
    }
    let (rows, plain) = cold(
        &notebook,
        &analyzer,
        "(select (?x :k/o 7) (?x :k/each* {:v ?v}))",
    )
    .await?;
    assert_eq!(rows, 5);
    for read in [
        "(?x :k/most {:v ?v})",
        "(?x :k/least {:v ?v})",
        "(?x :k/top {:v ?v})",
        "(?x :k/m* (count ?v))",
    ] {
        let (rows, blocks) = cold(
            &notebook,
            &analyzer,
            &format!("(select (?x :k/o 7) {read})"),
        )
        .await?;
        assert_eq!(rows, 5, "{read}");
        assert!(
            blocks <= plain + 1,
            "{read}: {blocks} blocks, and {plain} plain"
        );
    }
    Ok(())
}

#[cfg(all(not(target_arch = "wasm32"), feature = "integration-tests"))]
#[path = "support/s3.rs"]
mod s3;

/// On a replica that holds none of the tree, a join with an election or a
/// fold waits for as many round trips as the same join of a concept that
/// elects nothing, or of the relation itself, over one layer and over
/// three. Native only: the peers sync through a server on this machine,
/// and what a read asks for does not differ by platform.
#[cfg(all(not(target_arch = "wasm32"), feature = "integration-tests"))]
#[dialog_common::test]
async fn it_takes_no_round_trip_more_than_a_join_that_folds_nothing(
    s3: dialog_remote_s3::helpers::S3Address,
) -> Result<()> {
    use dialog_notation::apply::stage;
    use dialog_repository::{Download, LayerDeclaration, LayerType};

    for layers in [1, 3] {
        let (writer, branch, subject) = s3::joined(&s3, None).await?;
        for layer in ["memory:a", "memory:b"].iter().take(layers - 1) {
            branch
                .transaction()
                .assert(LayerDeclaration::new(layer.parse()?, LayerType::Branch))
                .commit()
                .publish()
                .perform(&writer)
                .await?;
        }
        branch.refresh(&writer).await?;
        let stack = branch.stack().perform(&writer).await?;
        let mut analyzer = Analyzer::new()?;
        let mut texts = vec![CLAIMS.to_string(), ELECTING.to_string()];
        for chunk in 0..4 {
            texts.push(
                (chunk * 500..(chunk + 1) * 500)
                    .map(|subject| {
                        let place = ["", " :in memory:a", " :in memory:b"][subject % layers];
                        format!(
                            "(assert (p:{subject} :k/o {}))(assert (p:{subject} :k/m* {}{place}))",
                            subject % 40,
                            subject % 7
                        )
                    })
                    .collect(),
            );
        }
        for text in &texts {
            let checked = check(&mut analyzer, text);
            assert_eq!(checked.refusals().count(), 0, "fixture");
            let (transaction, _) = stage(stack.transaction(), &checked, &writer).await?;
            transaction.commit().publish().perform(&writer).await?;
            branch.refresh(&writer).await?;
        }
        branch.push().perform(&writer).await?;

        let mut rounds = Vec::new();
        for read in [
            "(?x :k/m* ?v :in _)",
            "(?x :k/m* (count ?v) :in _)",
            "(?x :k/m* (count ?v))",
            "(?x :k/most {:v ?v})",
            "(?x :k/least {:v ?v})",
            "(?x :k/top {:v ?v})",
        ] {
            let select = format!("(select (?x :k/o 7) {read})");
            let checked = check(&mut analyzer.clone(), &select);
            assert_eq!(checked.refusals().count(), 0, "{select}");
            let (reader, replica, _) = s3::joined(&s3, Some(subject.clone())).await?;
            let env = Counting::new(reader).in_rounds();
            replica.pull(Download::MinimalRanges).perform(&env).await?;
            let stack = replica.stack().perform(&env).await?;
            env.reset();
            let mut rows = 0;
            for form in answer(&stack, &checked, &env).await.forms {
                rows += form.answered?.len();
            }
            assert!(rows > 0, "{select}");
            assert!(env.rounds() > 0, "fixture: the replica fetches");
            rounds.push((read, env.rounds(), env.fetched().len()));
        }
        let plain = rounds[0].1;
        assert!(
            rounds.iter().all(|(_, taken, _)| *taken <= plain),
            "over {layers} layers: {rounds:?}"
        );
    }
    Ok(())
}
