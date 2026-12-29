//! A claim is refused beside another of its name where a value written for
//! the one can be taken for the other's (#1187): nothing would say which it is
//! of. The earlier claim is taken back first, by `(uninstall concept:…)`. What a
//! peer claimed is said, and refuses nothing.
//!
//! Every scenario that stores runs on the volatile and the filesystem
//! provider.

use anyhow::{Result, anyhow};
use dialog_corpus::Changes;
use dialog_notation::apply::{ApplyError, Writer};
use dialog_notation::phase::claim::Type;
use dialog_notation::{
    Analyzer, Declaration, Error, StoredClaim, Syntax, apply, check_forms_on, check_on, compiler,
    parse,
};
use dialog_query::Statement;
use dialog_repository::{Branch, Download};

#[path = "support/filesystem.rs"]
#[cfg(not(target_arch = "wasm32"))]
mod filesystem;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const NATURAL: &str = "(concept :k/a :the xyz.k/a :as natural)";
const INTEGER: &str = "(concept :k/a :the xyz.k/b :as integer)";
/// `NATURAL`'s own attribute, under another type.
const WIDER: &str = "(concept :k/a :the xyz.k/a :as integer)";

/// What the claim `text` is stored as, and its type.
fn declared(text: &str) -> Result<(StoredClaim, Type)> {
    let checked = compiler::check(&Analyzer::new()?, text);
    match checked.declarations() {
        [Declaration::Claim(claim)] => Ok(((*claim.stored).clone(), claim.claim.value.clone())),
        other => Err(anyhow!("{text}: {other:?} {:?}", checked.diagnostics())),
    }
}

/// The line that takes the claim `text` back.
fn taking_back(text: &str) -> Result<String> {
    Ok(format!("(uninstall {})", declared(text)?.0.this))
}

fn refusals(checked: &dialog_notation::Checked) -> Vec<Error> {
    let refused = checked.refusals();
    refused.filter_map(|one| one.refusal.clone()).collect()
}

/// Every pair of types: a name is claimed as both unless a value written for
/// one is taken for the other, and where both stand no value written out is of
/// both, in either order.
#[dialog_common::test]
fn it_refuses_a_claim_a_written_value_could_not_be_told_from() -> Result<()> {
    let types = [
        "any",
        "text",
        "boolean",
        "natural",
        "integer",
        "float",
        "natural8",
        "keyword",
        "entity",
        "[:a :b]",
        "[:b :c]",
        "[:d]",
        "{:x natural}",
        "{:x integer}",
        "{:x text}",
        "{:x natural :y text}",
        "{:x natural :y (option text)}",
        "{:x natural :z text}",
        "{:x natural :z (option text)}",
        "{:y (option text)}",
        "{:x [:a :b]}",
        "{:x keyword}",
        "{:x any}",
    ];
    let values = [
        "\"a\"",
        "true",
        "1",
        "300",
        "-1",
        "1.5",
        ":a",
        ":b",
        ":c",
        ":d",
        "e:1",
        "{}",
        "{:x 1}",
        "{:x -1}",
        "{:x \"a\"}",
        "{:x :a}",
        "{:x 1 :y \"a\"}",
        "{:x 1 :z \"a\"}",
        "{:y \"a\"}",
    ];
    let mut wrong = Vec::new();
    for (at, one) in types.iter().enumerate() {
        for other in &types[at + 1..] {
            let first = format!("(concept :k/a :the xyz.k/a :as {one})");
            let second = format!("(concept :k/a :the xyz.k/b :as {other})");
            let (a, b) = (declared(&first)?.1, declared(&second)?.1);
            // A record is written in full for a claim where nothing it asks for
            // is left out, which is said once the claim is known.
            let full = |kind: &Type, value: &Syntax| {
                kind.misfit(value).is_none()
                    && compiler::check(
                        &Analyzer::new().expect("an analyzer"),
                        &match kind == &a {
                            true => format!("{first} (assert (e:1 :k/a {value}))"),
                            false => format!("{second} (assert (e:1 :k/a {value}))"),
                        },
                    )
                    .refusals()
                    .next()
                    .is_none()
            };
            let mut shared = Vec::new();
            for value in values {
                let trees = parse(value)?;
                let [value] = trees.as_slice() else {
                    return Err(anyhow!("{value} is not one value: {trees:?}"));
                };
                if (full(&a, value) && b.misfit(value).is_none())
                    || (full(&b, value) && a.misfit(value).is_none())
                {
                    shared.push(value.to_string());
                }
            }
            let mut said = Vec::new();
            for text in [format!("{first} {second}"), format!("{second} {first}")] {
                let refused = refusals(&compiler::check(&Analyzer::new()?, &text));
                if !refused
                    .iter()
                    .all(|error| matches!(error, Error::Overlapping(..)))
                    || !matches!(refused.len(), 0 | 2)
                {
                    wrong.push(format!("{one} and {other}: {refused:?}"));
                }
                said.extend(refused);
            }
            if said.windows(2).any(|two| two[0] != two[1]) || !matches!(said.len(), 0 | 4) {
                wrong.push(format!("{one} and {other}, by their order: {said:?}"));
            }
            if said.is_empty() != shared.is_empty() {
                wrong.push(format!(
                    "{one} and {other}: refused {}, shared {shared:?}",
                    !said.is_empty()
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// That `refused` is a document which takes back a claim that is out already.
fn not_installed(refused: &anyhow::Error) -> Result<()> {
    match refused.downcast_ref() {
        Some(ApplyError::Refused(refused))
            if matches!(refused.refusal, Some(Error::NotInstalled(_))) =>
        {
            Ok(())
        }
        _ => Err(anyhow!("{refused:?}")),
    }
}

/// A replica, and what its author writes on it.
struct Desk<'a, E> {
    branch: &'a Branch,
    operator: &'a E,
    analyzer: Analyzer,
}

impl<E: Writer> Desk<'_, E> {
    /// Evaluate `text`: what it warns of, or what refuses it.
    async fn submit(&mut self, text: &str) -> Result<Result<Vec<String>, Vec<Error>>> {
        let checked = check_on(&self.analyzer, self.branch, text, self.operator).await?;
        if checked.refusals().next().is_some() {
            return Ok(Err(refusals(&checked)));
        }
        let mut said: Vec<String> = checked
            .diagnostics()
            .iter()
            .map(|one| one.message.clone())
            .collect();
        let applied = apply(&mut self.analyzer, self.branch, &checked, self.operator).await?;
        said.extend(
            applied
                .report
                .diagnostics
                .into_iter()
                .map(|one| one.message),
        );
        for form in applied.answers.forms {
            form.answered.map_err(|error| anyhow!("{error}"))?;
        }
        Ok(Ok(said))
    }

    /// Evaluate `text`, which nothing is said of.
    async fn quietly(&mut self, text: &str) -> Result<()> {
        assert_eq!(self.submit(text).await?, Ok(Vec::new()), "{text}");
        Ok(())
    }

    fn reopen(&mut self) -> Result<()> {
        self.analyzer = Analyzer::new()?;
        Ok(())
    }
}

/// A second claim is refused in the session that made the first, of another
/// attribute as of its own, naming the line that takes the first back. With
/// that line, in the text or before it, in the session or in a later one, it is
/// taken, and the name means it alone.
async fn a_claim_taken_back<E: Writer>(mut desk: Desk<'_, E>) -> Result<()> {
    let back = taking_back(NATURAL)?;
    for (at, later) in [INTEGER, WIDER].into_iter().enumerate() {
        let retracting_later = taking_back(later)?;
        for (nth, texts) in [
            vec![format!("{back} {later}")],
            vec![format!("{later} {back}")],
            vec![back.clone(), later.to_string()],
        ]
        .into_iter()
        .enumerate()
        {
            for anew in [false, true] {
                let case = format!("{texts:?}, a new session: {anew}");
                desk.reopen()?;
                desk.quietly(NATURAL).await?;
                let refused = desk.submit(later).await?.expect_err(&case);
                let [Error::Overlapping(name, claims, taking_back)] = refused.as_slice() else {
                    return Err(anyhow!("{case}: {refused:?}"));
                };
                let mut both = vec![NATURAL.to_string(), later.to_string()];
                both.sort();
                assert_eq!((name.as_str(), claims), (":k/a", &both), "{case}");
                assert_eq!(taking_back.before, std::slice::from_ref(&back), "{case}");
                assert!(taking_back.again.is_empty(), "{case}: {taking_back:?}");
                // It is refused, and what stands does.
                desk.quietly("(select (?x :k/a 1))").await?;
                if anew {
                    desk.reopen()?;
                }
                for text in &texts {
                    desk.quietly(text).await?;
                }
                // `1` fits the claim that is out too, so it tells whether that one
                // is forgotten.
                let subject = format!("e:{at}{nth}{anew}");
                desk.quietly(&format!("(assert ({subject} :k/a 1))"))
                    .await?;
                desk.quietly(&format!("(assert ({subject} :k/a -1))"))
                    .await?;
                desk.reopen()?;
                desk.quietly(&format!("(assert ({subject} :k/a -2))"))
                    .await?;
                desk.quietly(&retracting_later).await?;
            }
        }
    }
    Ok(())
}

/// A claim taken back in the text that makes another of its name is forgotten
/// by the session that made it, whether the two share a value or none: a value
/// of the old one alone is refused, and a third claim is held to the new one
/// only.
async fn a_claim_that_is_forgotten<E: Writer>(mut desk: Desk<'_, E>) -> Result<()> {
    let claim = |kind: &str, the: &str| format!("(concept :k/a :the xyz.k/{the} :as {kind})");
    for (at, (first, kind, gone, third)) in [
        ("any", "keyword", "1", "natural"),
        ("text", "integer", "\"a\"", "text"),
        ("natural", "keyword", "1", "integer"),
    ]
    .into_iter()
    .enumerate()
    {
        let (first, second) = (claim(first, "a"), claim(kind, "b"));
        let third = claim(third, "c");
        let back = taking_back(&first)?;
        for text in [format!("{back} {second}"), format!("{second} {back}")] {
            desk.reopen()?;
            desk.quietly(&first).await?;
            desk.quietly(&text).await?;
            let head = desk.branch.revision();
            let refused = desk
                .submit(&format!("(assert (e:{at} :k/a {gone}))"))
                .await?;
            let Err(refused) = refused else {
                return Err(anyhow!("{text}: {gone} was written"));
            };
            let words = format!("(e:{at} :k/a {gone}) `{gone}` is no {kind}");
            assert_eq!(refused, [Error::Refused(words)], "{text}");
            assert_eq!(desk.branch.revision(), head, "nothing is written: {text}");
            desk.quietly(&third).await?;
            for claim in [&second, &third] {
                desk.quietly(&taking_back(claim)?).await?;
            }
        }
    }
    Ok(())
}

/// A claim taken back and made again below it in one text stands, in the session
/// that wrote it and in a later one, and one with the line below it does not.
async fn a_claim_made_again<E: Writer>(mut desk: Desk<'_, E>) -> Result<()> {
    let back = taking_back(NATURAL)?;
    desk.quietly(NATURAL).await?;
    let text = format!("{back} {NATURAL}");
    desk.quietly(&text).await?;
    for anew in [false, true] {
        if anew {
            desk.reopen()?;
        }
        desk.quietly("(assert (e:1 :k/a 1))").await?;
        let refused = desk.submit(INTEGER).await?;
        assert_eq!(refused.is_err(), !anew, "{text}, a new session: {anew}");
    }
    desk.quietly(&taking_back(INTEGER)?).await?;
    // Below the claim the line takes it back, whichever session asks.
    let text = format!("{NATURAL} {back}");
    desk.reopen()?;
    desk.quietly(&text).await?;
    for anew in [false, true] {
        if anew {
            desk.reopen()?;
        }
        let refused = desk.submit("(assert (e:1 :k/a 1))").await?;
        assert!(
            matches!(
                refused.as_ref().map_err(Vec::as_slice),
                Err([Error::Undeclared(_)])
            ),
            "{text}, a new session: {anew}: {refused:?}"
        );
    }
    Ok(())
}

/// A document kept in a file is evaluated many times. One that keeps the first
/// claim and has the line below it means the other claim each time, in the
/// session that evaluated it as in a later one. One with the line alone is
/// refused where that claim is out already, writes nothing, and is taken once
/// the line is left out.
async fn a_document_evaluated_again<E: Writer>(mut desk: Desk<'_, E>) -> Result<()> {
    let back = taking_back(NATURAL)?;
    for (at, later) in [INTEGER, WIDER].into_iter().enumerate() {
        for (nth, text) in [
            format!("{NATURAL} {back} {later}"),
            format!("{NATURAL} {later} {back}"),
        ]
        .into_iter()
        .enumerate()
        {
            desk.reopen()?;
            desk.quietly(NATURAL).await?;
            for round in 0..4 {
                let case = format!("{text}, round {round}");
                desk.quietly(&text).await?;
                desk.quietly(&format!("(assert (e:{at}{nth}{round} :k/a -1))"))
                    .await
                    .map_err(|error| error.context(case))?;
                if round == 1 {
                    desk.reopen()?;
                }
            }
            desk.quietly(&taking_back(later)?).await?;
        }
        for text in [format!("{back} {later}"), format!("{later} {back}")] {
            desk.reopen()?;
            desk.quietly(NATURAL).await?;
            desk.quietly(&text).await?;
            for anew in [false, true] {
                if anew {
                    desk.reopen()?;
                }
                let head = desk.branch.revision();
                let written = format!("{text} (assert (e:1 :k/a -1))");
                let refused = desk.submit(&written).await.expect_err("it is out");
                not_installed(&refused)?;
                assert_eq!(desk.branch.revision(), head, "nothing is written: {text}");
                desk.quietly(&format!("{later} (assert (e:1 :k/a -1))"))
                    .await?;
            }
            desk.quietly(&taking_back(later)?).await?;
        }
    }
    Ok(())
}

/// A text that makes the first claim itself makes it again after a line that
/// takes it back above it, or in an earlier text, so there the refusal says to
/// write the line below, in the same words at each claim, and that is taken.
/// Where no line would help it offers none.
async fn a_document_that_keeps_the_claim<E: Writer>(mut desk: Desk<'_, E>) -> Result<()> {
    let back = taking_back(NATURAL)?;
    for later in [INTEGER, WIDER] {
        let retracting_later = taking_back(later)?;
        let said = |refused: Vec<Error>| match refused.as_slice() {
            [Error::Overlapping(_, _, lines), other] if other == &refused[0] => Ok((
                lines.before.clone(),
                lines.again.clone(),
                refused[0].to_string(),
            )),
            _ => Err(anyhow!("{later}: {refused:?}")),
        };
        desk.reopen()?;
        desk.quietly(NATURAL).await?;
        for text in [
            format!("{NATURAL} {later}"),
            format!("{later} {NATURAL}"),
            format!("{back} {NATURAL} {later}"),
        ] {
            let (before, again, words) = said(desk.submit(&text).await?.expect_err(&text))?;
            assert!(before.is_empty(), "{text}: {before:?}");
            assert_eq!(again, std::slice::from_ref(&back), "{text}");
            assert!(
                words.contains(&format!("below it, `{back}`, in this text")),
                "{words}"
            );
        }
        for text in [
            format!("{NATURAL} {back} {later}"),
            format!("{NATURAL} {later} {back}"),
            format!("{later} {NATURAL} {back}"),
        ] {
            desk.quietly(&text).await?;
            desk.quietly("(assert (e:1 :k/a -1))").await?;
            desk.quietly(&retracting_later).await?;
            desk.quietly(NATURAL).await?;
        }
        desk.quietly(&back).await?;
        let text = format!("{NATURAL} {later}");
        let (before, again, words) = said(desk.submit(&text).await?.expect_err(&text))?;
        assert!(before.is_empty() && again.is_empty(), "{words}");
        assert!(
            words.contains("leave one of them out of this text"),
            "{words}"
        );
    }
    Ok(())
}

/// A text checked form by form that claims a name twice over leaves the
/// claim of an earlier text as it was.
async fn a_name_left_open<E: Writer>(mut desk: Desk<'_, E>) -> Result<()> {
    desk.quietly("(concept :k/a :the xyz.k/t :as text)").await?;
    let checked = check_forms_on(
        &desk.analyzer,
        desk.branch,
        &format!("{NATURAL} {INTEGER} (select (?x :k/a 1))"),
        desk.operator,
    )
    .await?;
    let refused = refusals(&checked);
    assert!(
        matches!(
            refused.as_slice(),
            [
                Error::Overlapping(..),
                Error::Overlapping(..),
                Error::Contested(..)
            ]
        ),
        "{refused:?}"
    );
    desk.analyzer.applied(&checked);
    desk.quietly("(assert (e:1 :k/a \"a\"))").await?;
    // A text refused whole takes nothing back either.
    let back = taking_back("(concept :k/a :the xyz.k/t :as text)")?;
    let refused = desk
        .submit(&format!(
            "{back} (concept :k/a :the xyz.k/u :as any) (select (?x :k/none 1))"
        ))
        .await?;
    assert!(
        matches!(&refused, Err(errors) if matches!(errors.as_slice(), [Error::Undeclared(_)])),
        "{refused:?}"
    );
    desk.quietly("(assert (e:2 :k/a \"a\"))").await
}

/// What a peer claimed under a name is said of a document that claims it
/// otherwise, which is taken as before; and no longer once it is taken back.
async fn a_peers_claim<E: Writer>(mut desk: Desk<'_, E>) -> Result<()> {
    desk.quietly(NATURAL).await?;
    for theirs in [INTEGER, WIDER] {
        let mut changes = Changes::new();
        declared(theirs)?.0.assert(&mut changes);
        dialog_repository::helpers::arrive(desk.branch, desk.operator, changes).await?;
        for anew in [false, true] {
            if anew {
                desk.reopen()?;
            }
            let text = format!("{NATURAL} (assert (e:1 :k/a 1))");
            let said = desk.submit(&text).await?;
            let Ok([said]) = said.as_deref() else {
                return Err(anyhow!("{theirs}, a new session: {anew}: {said:?}"));
            };
            let back = taking_back(theirs)?;
            assert!(
                said.contains(theirs) && said.contains(&back),
                "{theirs}: {said}"
            );
        }
        // Said nothing of a claim no value of which is taken for ours.
        desk.quietly(&taking_back(theirs)?).await?;
        desk.quietly(NATURAL).await?;
    }
    let mut changes = Changes::new();
    declared("(concept :k/a :the xyz.k/t :as text)")?
        .0
        .assert(&mut changes);
    dialog_repository::helpers::arrive(desk.branch, desk.operator, changes).await?;
    desk.quietly(NATURAL).await
}

macro_rules! on_both {
    ($scenario:ident, $volatile:ident, $filesystem:ident) => {
        #[dialog_common::test]
        async fn $volatile() -> Result<()> {
            let (operator, peer) = dialog_peer::helpers::test_session_with_peer().await;
            let repo = dialog_peer::helpers::test_repo(&operator, &peer).await;
            let branch = repo.branch("main").open().perform(&operator).await?;
            let analyzer = Analyzer::new()?;
            $scenario(Desk {
                branch: &branch,
                operator: &operator,
                analyzer,
            })
            .await
        }

        #[cfg(not(target_arch = "wasm32"))]
        #[dialog_common::test]
        async fn $filesystem() -> Result<()> {
            let root = tempfile::tempdir()?;
            let (operator, branch) = filesystem::branch(root.path()).await?;
            let analyzer = Analyzer::new()?;
            $scenario(Desk {
                branch: &branch,
                operator: &operator,
                analyzer,
            })
            .await
        }
    };
}

on_both!(
    a_claim_taken_back,
    it_takes_a_claim_once_the_other_is_taken_back_on_a_volatile_branch,
    it_takes_a_claim_once_the_other_is_taken_back_on_a_filesystem_branch
);
on_both!(
    a_claim_that_is_forgotten,
    it_forgets_a_claim_taken_back_beside_another_on_a_volatile_branch,
    it_forgets_a_claim_taken_back_beside_another_on_a_filesystem_branch
);
on_both!(
    a_claim_made_again,
    it_keeps_a_claim_made_again_where_it_is_taken_back_on_a_volatile_branch,
    it_keeps_a_claim_made_again_where_it_is_taken_back_on_a_filesystem_branch
);
on_both!(
    a_document_evaluated_again,
    it_takes_the_line_that_takes_a_claim_back_again_on_a_volatile_branch,
    it_takes_the_line_that_takes_a_claim_back_again_on_a_filesystem_branch
);
on_both!(
    a_document_that_keeps_the_claim,
    it_says_where_the_line_goes_in_a_text_that_makes_the_claim_on_a_volatile_branch,
    it_says_where_the_line_goes_in_a_text_that_makes_the_claim_on_a_filesystem_branch
);
on_both!(
    a_name_left_open,
    it_keeps_the_claim_of_a_name_claimed_twice_later_on_a_volatile_branch,
    it_keeps_the_claim_of_a_name_claimed_twice_later_on_a_filesystem_branch
);
on_both!(
    a_peers_claim,
    it_warns_of_what_a_peer_claimed_on_a_volatile_branch,
    it_warns_of_what_a_peer_claimed_on_a_filesystem_branch
);

/// A replica that synced both the claim and what took it back reads the name
/// as the claim that stands, with nothing to say which.
#[dialog_common::test]
async fn it_reads_the_claim_that_stands_on_a_replica_that_synced() -> Result<()> {
    let (operator, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&operator, &peer).await;
    let ours = repo.branch("main").open().perform(&operator).await?;
    let theirs = repo.branch("theirs").open().perform(&operator).await?;
    theirs.set_upstream(&ours).perform(&operator).await?;
    let mut here = Desk {
        branch: &ours,
        operator: &operator,
        analyzer: Analyzer::new()?,
    };
    let mut there = Desk {
        branch: &theirs,
        operator: &operator,
        analyzer: Analyzer::new()?,
    };
    here.quietly(&format!("{NATURAL} (assert (e:1 :k/a 1))"))
        .await?;
    theirs
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    there.quietly("(assert (e:2 :k/a 2))").await?;
    here.quietly(&format!("{} {WIDER}", taking_back(NATURAL)?))
        .await?;
    theirs
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    there.reopen()?;
    there.quietly("(assert (e:3 :k/a -3))").await?;
    // The claim is out there too, so the document that took it back is refused.
    let refused = there
        .submit(&format!("{} {WIDER}", taking_back(NATURAL)?))
        .await
        .expect_err("it is out");
    not_installed(&refused)?;
    there.quietly(WIDER).await?;
    Ok(())
}
