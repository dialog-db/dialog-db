//! A document that uses a name it does not claim is read against the
//! claims the database holds (#1484, R54): [`check_on`].
//!
//! Every scenario that stores runs on the volatile and the filesystem
//! provider. What a peer wrote is landed by
//! [`arrive`](dialog_repository::helpers::arrive), the path a peer's data
//! takes, which refuses nothing.

use std::io::Cursor;

use anyhow::{Result, anyhow};
use dialog_corpus::{Changes, Composite, Entity, Value};
use dialog_csv::{CsvExporter, CsvImporter};
use dialog_notation::apply::Writer;
use dialog_notation::live::Live;
use dialog_notation::{
    Analyzer, ApplyError, Aside, Checked, Declaration, Error, Meta, Step, StoredClaim, Syntax,
    apply, check_forms_on, check_on, compiler,
};
use dialog_query::attribute::query::all::AttributeQueryAll;
use dialog_query::{Relation, Statement, Term};
use dialog_repository::Branch;
use futures_util::TryStreamExt;

#[path = "support/filesystem.rs"]
#[cfg(not(target_arch = "wasm32"))]
mod filesystem;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = "(concept :todo/title :the app.todo/title :as text)
     (concept :todo/loud :the app.todo/loud :as any)";
const LOUD: &str = "(rule (deduce (?t :todo/loud ?x)) (?t :todo/title ?x))";
const MILK: &str = "(assert (todo:1 :todo/title \"milk\"))";
const TITLES: &str = "(select (?t :todo/title ?x))";

/// A branch, and whoever writes documents on it. Each document is checked
/// by an analyzer that read nothing before, as a host that has just opened
/// the branch does.
struct Desk<'a, E> {
    branch: &'a Branch,
    operator: &'a E,
}

impl<E: Writer> Desk<'_, E> {
    async fn check(&self, text: &str) -> Result<Checked> {
        Ok(check_on(&Analyzer::new()?, self.branch, text, self.operator).await?)
    }

    async fn submit(&self, text: &str) -> Result<Vec<String>> {
        self.submit_with(&mut Analyzer::new()?, text).await
    }

    async fn submit_with(&self, analyzer: &mut Analyzer, text: &str) -> Result<Vec<String>> {
        let checked = check_on(analyzer, self.branch, text, self.operator).await?;
        let applied = apply(analyzer, self.branch, &checked, self.operator).await?;
        let mut rows = Vec::new();
        for form in applied.answers.forms {
            let answered = form.answered.map_err(|error| anyhow!("{error}"))?;
            rows.extend(answered.iter().map(ToString::to_string));
        }
        rows.sort();
        Ok(rows)
    }

    /// The one refusal of `text`.
    async fn refused(&self, text: &str) -> Result<Error> {
        let checked = self.check(text).await?;
        let mut refusals = checked.refusals();
        match (refusals.next(), refusals.next()) {
            (Some(refused), None) => refused
                .refusal
                .clone()
                .ok_or_else(|| anyhow!("{refused:?}")),
            (first, second) => Err(anyhow!("{text}: {first:?} {second:?}")),
        }
    }

    /// Land what `write` writes as a peer's.
    async fn arrive(&self, write: impl FnOnce(&mut Changes)) -> Result<()> {
        let mut changes = Changes::new();
        write(&mut changes);
        dialog_repository::helpers::arrive(self.branch, self.operator, changes).await?;
        Ok(())
    }
}

/// What the claim `text` is stored as.
fn stored(text: &str) -> Result<StoredClaim> {
    let checked = compiler::check(&Analyzer::new()?, text);
    assert_eq!(checked.refusals().next(), None, "{text}");
    match checked.declarations() {
        [Declaration::Claim(claim)] => Ok((*claim.stored).clone()),
        other => Err(anyhow!("{text} is not one claim: {other:?}")),
    }
}

/// The rules `checked` installs.
fn rules(checked: &Checked) -> Vec<Entity> {
    checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this()),
            Step::Induce(rule) => Some(rule.this()),
            _ => None,
        })
        .collect()
}

fn no_refusal(checked: &Checked) {
    assert_eq!(checked.refusals().next(), None);
}

/// A branch of the volatile provider.
async fn volatile() -> Result<(impl Writer, Branch)> {
    let (operator, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    Ok((operator, branch))
}

/// Run the scenario on the volatile provider and, natively, on the
/// filesystem provider. In the browser a peer is kept in IndexedDB and
/// OPFS, and the volatile run covers the scenario there.
macro_rules! on_both {
    ($scenario:ident, $volatile:ident, $filesystem:ident) => {
        #[dialog_common::test]
        async fn $volatile() -> Result<()> {
            let (operator, branch) = volatile().await?;
            $scenario(Desk {
                branch: &branch,
                operator: &operator,
            })
            .await
        }

        #[cfg(not(target_arch = "wasm32"))]
        #[dialog_common::test]
        async fn $filesystem() -> Result<()> {
            let root = tempfile::tempdir()?;
            let (operator, branch) = filesystem::branch(root.path()).await?;
            $scenario(Desk {
                branch: &branch,
                operator: &operator,
            })
            .await
        }
    };
}

/// A document that claims nothing means by a name what the one that stored
/// the claim meant: it reads the same facts, and its rule is the same rule.
/// Which claim each name was is said.
async fn resolves_a_name<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    assert!(matches!(
        desk.refused(TITLES).await?,
        Error::Undeclared(name) if name == ":todo/title"
    ));
    let whole = format!("{CLAIMS} {LOUD} {MILK}");
    let first = compiler::check(&Analyzer::new()?, &whole);
    desk.submit(&whole).await?;
    assert_eq!(
        desk.submit(TITLES).await?,
        ["(todo:1 :todo/title \"milk\")"]
    );
    assert_eq!(
        desk.submit("(select (?t :todo/loud ?x))").await?,
        ["(todo:1 :todo/loud \"milk\")"]
    );
    let again = desk.check(LOUD).await?;
    no_refusal(&again);
    assert_eq!(rules(&again), rules(&first));
    let taken: Vec<_> = again
        .taken()
        .iter()
        .map(|taken| (taken.name.as_str(), taken.claim.as_str()))
        .collect();
    assert_eq!(
        taken,
        [
            (
                "todo/loud",
                "(concept :todo/loud :the app.todo/loud :as any)"
            ),
            (
                "todo/title",
                "(concept :todo/title :the app.todo/title :as text)"
            ),
        ]
    );
    // The command of a claim, sent by its `!` name, is the same claim.
    no_refusal(&desk.check("(assert (:todo/title! \"eggs\"))").await?);
    // Nothing of it stays with the analyzer, checked whole or by form, nor
    // once the document is applied.
    let mut analyzer = Analyzer::new()?;
    no_refusal(&check_on(&analyzer, desk.branch, TITLES, desk.operator).await?);
    no_refusal(&check_forms_on(&analyzer, desk.branch, TITLES, desk.operator).await?);
    desk.submit_with(&mut analyzer, TITLES).await?;
    desk.submit_with(&mut analyzer, LOUD).await?;
    assert!(matches!(
        compiler::check(&analyzer, TITLES)
            .refusals()
            .next()
            .and_then(|said| said.refusal.clone()),
        Some(Error::Undeclared(_))
    ));
    Ok(())
}

on_both!(
    resolves_a_name,
    it_resolves_a_name_from_the_claims_a_volatile_branch_holds,
    it_resolves_a_name_from_the_claims_a_filesystem_branch_holds
);

/// A keyword may have facts too, and what is said of one is resolved as what
/// is said of any entity: read, written, and written by a macro.
async fn resolves_a_name_said_of_a_keyword<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let title = "(deduce {:when #{(?f :syntax-form `(todo/called ?t ?x))}
      :assert #{(?f :syntax-expansion* `(assert (?t :todo/title ?x)))}})";
    desk.submit(&format!("{CLAIMS} {title}")).await?;
    desk.submit("(assert (:home/list :todo/title \"home\"))")
        .await?;
    desk.submit("(todo/called :work/list \"work\")").await?;
    assert_eq!(
        desk.submit(TITLES).await?,
        [
            "(:home/list :todo/title \"home\")",
            "(:work/list :todo/title \"work\")"
        ]
    );
    assert_eq!(
        desk.submit("(select (:home/list :todo/title ?x))").await?,
        ["(:home/list :todo/title \"home\")"]
    );
    assert!(matches!(
        desk.refused("(assert (:home/list :todo/titel \"home\"))").await?,
        Error::Undeclared(name) if name == ":todo/titel"
    ));
    Ok(())
}
on_both!(
    resolves_a_name_said_of_a_keyword,
    it_resolves_a_name_said_of_a_keyword,
    it_resolves_a_name_said_of_a_keyword_on_the_filesystem
);

/// A concept is found by its name in a later document, by the claim its
/// definition needs beside it: without one the definition is refused.
async fn finds_a_concept_claimed<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let card = "(rule (deduce (?t :todo/card* {:title ?x})) (?t :todo/title ?x))";
    let cards = "(select (?t :todo/card* ?r))";
    desk.submit(&format!("{CLAIMS} {MILK}")).await?;
    assert!(matches!(
        desk.refused(card).await?,
        Error::ClaimlessConcept(_, name, _) if name == "todo/card*"
    ));
    assert!(matches!(
        desk.refused(cards).await?,
        Error::Undeclared(name) if name == ":todo/card*"
    ));
    let claimed = format!("(concept :todo/card :the app.todo/card :as {{:title text}}) {card}");
    desk.submit(&claimed).await?;
    let milk = ["(todo:1 :todo/card* {:title \"milk\"})"];
    assert_eq!(desk.submit(cards).await?, milk);
    // Defined again, it is the same rule, under the name the database holds.
    assert_eq!(desk.submit(&format!("{card} {cards}")).await?, milk);
    Ok(())
}

on_both!(
    finds_a_concept_claimed,
    it_finds_a_concept_claimed_beside_its_definition_on_a_volatile_branch,
    it_finds_a_concept_claimed_beside_its_definition_on_a_filesystem_branch
);

/// Two claims under one name that a use cannot tell apart leave it open. A
/// peer's name fact can bring that about: it stops text checked anew that
/// leaves the name open, and nothing else. "If at compile time relation
/// used is ambiguous we can fail to compile stating ambiguity so author can
/// tell which one they meant" (the maintainer).
async fn a_second_claim<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let own = "(concept :todo/title :the app.todo/title :as text)";
    let other = "(concept :todo/title :the peer.todo/title :as text)";
    let mut session = Analyzer::new()?;
    desk.submit_with(&mut session, &format!("{CLAIMS} {LOUD} {MILK}"))
        .await?;
    let standing = desk.check("(select (?t :todo/loud ?x))").await?;
    let Some(Step::Query(query)) = standing.steps().first() else {
        panic!("{:?}", standing.steps());
    };
    let mut standing = Live::new(desk.branch.clone()).standing(&**query)?;
    let shown = |rows: Option<Vec<Syntax>>| -> Vec<String> {
        let mut rows: Vec<_> = rows.iter().flatten().map(ToString::to_string).collect();
        rows.sort();
        rows
    };
    assert_eq!(
        shown(standing.poll(desk.operator).await?),
        ["(todo:1 :todo/loud \"milk\")"]
    );

    let theirs = stored(other)?;
    desk.arrive(|changes| theirs.clone().assert(changes))
        .await?;
    let open = Error::Contested(":todo/title".into(), {
        let mut lines = [stored(own)?, theirs.clone()].map(|claim| {
            let line = if claim == theirs { other } else { own };
            (claim.this.to_string(), line.to_string())
        });
        lines.sort();
        lines.map(|(_, line)| line).to_vec()
    });
    // It is refused where it is read, written, derived from or into, the
    // document evaluated before among them.
    for text in [
        TITLES,
        MILK,
        LOUD,
        "(rule (deduce (?t :todo/title ?x)) (?t :todo/loud ?x))",
        "(select (?t :todo/title (text ?x)))",
    ] {
        assert_eq!(desk.refused(text).await?, open, "{text}");
    }
    // A session that was told the claim is refused alike.
    let told = check_on(&session, desk.branch, TITLES, desk.operator).await?;
    assert_eq!(
        told.refusals().next().and_then(|said| said.refusal.clone()),
        Some(open.clone())
    );
    // The line it gives, written in the document, says which is meant.
    let Error::Contested(_, lines) = &open else {
        unreachable!()
    };
    for line in lines {
        let rows = desk.submit(&format!("{line} {TITLES}")).await?;
        assert_eq!(rows.len(), usize::from(line == own), "{line}: {rows:?}");
    }
    // What was stored, and the query open before, go on.
    let more = format!("{own} (assert (todo:2 :todo/title \"eggs\"))");
    desk.submit(&more).await?;
    assert_eq!(
        shown(standing.poll(desk.operator).await?),
        [
            "(todo:1 :todo/loud \"milk\")",
            "(todo:2 :todo/loud \"eggs\")"
        ]
    );
    assert_eq!(desk.submit("(select (?t :todo/loud ?x))").await?.len(), 2);

    // Taken away again, the name is what it was.
    desk.arrive(|changes| theirs.clone().retract(changes))
        .await?;
    assert_eq!(desk.submit(TITLES).await?.len(), 2);
    Ok(())
}

on_both!(
    a_second_claim,
    it_refuses_only_new_text_that_leaves_a_name_open_on_a_volatile_branch,
    it_refuses_only_new_text_that_leaves_a_name_open_on_a_filesystem_branch
);

/// Two types under one name are two attributes, told apart by a use as in
/// one document. A claim says no count, so one is of `:badge/tag` and of
/// `:badge/tag*`, with whichever it was written, and a peer's written with the
/// other is the same claim.
async fn types_and_cardinalities<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.submit("(concept :n/size :the xyz.n/label :as text) (assert (n:1 :n/size \"big\"))")
        .await?;
    desk.submit("(concept :n/size :the xyz.n/count :as natural) (assert (n:1 :n/size 3))")
        .await?;
    assert_eq!(
        desk.submit("(select (?n :n/size (text ?x)))").await?,
        ["(n:1 :n/size \"big\")"]
    );
    assert_eq!(
        desk.submit("(select (?n :n/size (natural ?x)))").await?,
        ["(n:1 :n/size 3)"]
    );
    assert!(matches!(
        desk.refused("(select (?n :n/size ?x))").await?,
        Error::Several(..)
    ));

    desk.submit("(concept :badge/tag :the xyz.badge/tag :as keyword)")
        .await?;
    desk.submit("(assert (b:1 :badge/tag* :old))").await?;
    desk.submit("(assert (b:1 :badge/tag* :new))").await?;
    let one = stored("(concept :badge/tag :the xyz.badge/tag :as keyword)")?;
    desk.arrive(|changes| one.assert(changes)).await?;
    for (name, held) in [("badge/tag", 1), ("badge/tag*", 2)] {
        let read = format!("(select (?b :{name} ?t))");
        let checked = desk.check(&read).await?;
        no_refusal(&checked);
        let taken: Vec<_> = checked.taken().iter().map(|taken| &taken.claim).collect();
        assert_eq!(
            taken,
            ["(concept :badge/tag :the xyz.badge/tag :as keyword)"],
            "{name}"
        );
        assert_eq!(desk.submit(&read).await?.len(), held, "{name}");
    }
    // Both in one document are one claim, and an `assert` through the plain
    // name takes the place of the last value.
    desk.submit("(assert (b:1 :badge/tag :newest))").await?;
    let both = "(select {:b ?b :last ?last} (?b :badge/tag ?last) (?b :badge/tag* ?tag))";
    assert_eq!(desk.check(both).await?.taken().len(), 1);
    assert_eq!(desk.submit(both).await?, ["{:b b:1 :last :newest}"]);
    let mut every = desk.submit("(select (?b :badge/tag* ?tag))").await?;
    every.sort();
    assert_eq!(
        every,
        ["(b:1 :badge/tag* :newest)", "(b:1 :badge/tag* :old)"]
    );
    Ok(())
}

on_both!(
    types_and_cardinalities,
    it_tells_claims_of_a_name_apart_by_type_on_a_volatile_branch,
    it_tells_claims_of_a_name_apart_by_type_on_a_filesystem_branch
);

/// A peer's claim never takes a use from the claim it was of: where a use
/// fits both, it is refused, though it writes the type of one of them. The
/// host's document, evaluated again, installs no second effect and writes
/// nothing under the peer's relation, and the effect it installed goes on.
async fn a_narrower_claim<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let ours = "(concept :m/in :the app.m/in :as any) (concept :m/note :the app.m/note :as any)
        (concept :m/size :the app.m/size :as integer)";
    let effect = "(rule (?t :m/in (text ?x)) \
        (assert (?t :m/note (text ?x))) (retract (?t :m/in (text ?x))))";
    desk.submit(&format!("{ours} {effect}")).await?;
    desk.submit("(assert (m:1 :m/in \"a\")) (assert (m:1 :m/size 3))")
        .await?;
    let notes = "(select (?t :m/note (text ?x)))";
    assert_eq!(desk.submit(notes).await?, ["(m:1 :m/note \"a\")"]);

    let theirs = [
        stored("(concept :m/note :the peer.m/note :as text)")?,
        stored("(concept :m/size :the peer.m/size :as natural)")?,
    ];
    desk.arrive(|changes| {
        for claim in theirs.clone() {
            claim.assert(changes);
        }
    })
    .await?;
    let lines = [
        "(concept :m/note :the app.m/note :as any)".to_string(),
        "(concept :m/note :the peer.m/note :as text)".to_string(),
    ];
    let open = Error::Contested(":m/note".into(), lines.to_vec());
    let before = desk.branch.revision();
    for text in [
        effect,
        notes,
        "(select (?t :m/note ?x))",
        "(assert (m:2 :m/note \"b\"))",
        "(retract (m:1 :m/note \"a\"))",
        "(rule (deduce (?t :m/note ?x)) (?t :m/in (text ?x)))",
        "(rule (deduce (?t :m/note ?x)) (?t :m/in (text ?x)))",
    ] {
        assert_eq!(desk.refused(text).await?, open, "{text}");
    }
    let sizes = "(select (?t :m/size (natural ?x)))";
    assert!(
        matches!(desk.refused(sizes).await?, Error::Contested(of, _) if of == ":m/size"),
        "{sizes}"
    );
    assert_eq!(desk.branch.revision(), before);

    // The effect that was installed goes on, and writes where it did.
    desk.submit("(assert (m:3 :m/in \"c\"))").await?;
    let own = format!("{} {notes}", lines[0]);
    assert_eq!(
        desk.submit(&own).await?,
        ["(m:1 :m/note \"a\")", "(m:3 :m/note \"c\")"]
    );
    let peer = format!("{} {notes}", lines[1]);
    assert_eq!(desk.submit(&peer).await?, Vec::<String>::new());
    Ok(())
}

on_both!(
    a_narrower_claim,
    it_lets_no_claim_a_peer_wrote_take_a_use_of_ours_on_a_volatile_branch,
    it_lets_no_claim_a_peer_wrote_take_a_use_of_ours_on_a_filesystem_branch
);

/// A claim that is stored is not stored again: a document of claims and
/// reads makes no revision when it is evaluated again. A second short name
/// of the claim, and a claim taken back, are written.
async fn writes_a_claim_once<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let text = format!("{CLAIMS} {TITLES}");
    desk.submit(&text).await?;
    let first = desk.branch.revision();
    assert!(first.is_some());
    for _ in 0..3 {
        desk.submit(&text).await?;
        assert_eq!(desk.branch.revision(), first);
    }
    let renamed = "(concept :task/label :the app.todo/title :as text)";
    desk.submit(renamed).await?;
    let second = desk.branch.revision();
    assert_ne!(second, first);
    desk.submit(renamed).await?;
    assert_eq!(desk.branch.revision(), second);
    // Neither is another name of it, or what a comment says of it.
    let said = format!(
        "; What is to be done.\n(concept :my/tag :the app.my/tag :as text)
         (concept :todo/title :the app.todo/title :as text @name :todo/what @my/tag \"a\") {TITLES}"
    );
    desk.submit(&said).await?;
    let third = desk.branch.revision();
    assert_ne!(third, second);
    desk.submit(&said).await?;
    assert_eq!(desk.branch.revision(), third);
    let this = stored(renamed)?.this;
    // Retracted and claimed again in one document, all of it stands.
    desk.submit(&format!("(uninstall {this}) {said}")).await?;
    let what = "(select (?t :todo/what ?x))";
    no_refusal(&desk.check(what).await?);
    desk.submit(&format!("(uninstall {this})")).await?;
    assert!(matches!(desk.refused(what).await?, Error::Undeclared(_)));
    desk.submit(renamed).await?;
    assert_eq!(desk.submit("(select (?t :task/label ?x))").await?.len(), 0);
    assert!(matches!(desk.refused(TITLES).await?, Error::Undeclared(_)));
    Ok(())
}

/// What is said of a claim is what the last document said, one said before
/// again among them, by us or by a peer (#1484). Said again unchanged it makes
/// no revision, and neither do two descriptions of one claim in one document.
async fn says_again_what_was_changed<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let says = |said: &str| {
        format!(
            "(concept :my/tag :the app.my/tag :as text) (concept :my/tags :the app.my/tags :as text)
             (concept :todo/title :the app.todo/title :as text {said})"
        )
    };
    let this = stored("(concept :todo/title :the app.todo/title :as text)")?.this;
    desk.submit(
        "(concept :meta/description :the dialog.meta/description :as text) (concept :my/tag :the app.my/tag :as text)",
    )
    .await?;
    for (key, relation) in [("description", "meta/description"), ("my/tag", "my/tag")] {
        let read = format!("(select ({this} :{relation} ?said))");
        let peers = |said: &str| -> Result<Meta> {
            Ok(Meta {
                the: "dialog.meta/description".parse()?,
                of: this.clone(),
                is: Value::String(said.into()),
            })
        };
        let said = async |said: &str| -> Result<()> {
            let text = says(&format!("@{key} \"{said}\""));
            desk.submit(&text).await?;
            let revision = desk.branch.revision();
            let rows = desk.submit(&read).await?;
            assert!(
                matches!(rows.as_slice(), [row] if row.contains(&format!("\"{said}\""))),
                "{key} {said}: {rows:?}"
            );
            desk.submit(&text).await?;
            assert_eq!(desk.branch.revision(), revision, "{key} {said}");
            Ok(())
        };
        for each in ["A.", "C.", "A.", "C."] {
            said(each).await?;
        }
        if key == "description" {
            for each in ["P.", "Q."] {
                let fact = peers(each)?;
                desk.arrive(|changes| fact.assert(changes)).await?;
            }
            said("P.").await?;
        }
    }
    let two = format!(
        "{} (concept :todo/name :the app.todo/title :as text @description \"D.\")",
        says("@description \"B.\"")
    );
    desk.submit(&two).await?;
    let revision = desk.branch.revision();
    desk.submit(&two).await?;
    assert_eq!(desk.branch.revision(), revision);
    // A name has every claim stored of it, so one changed and changed back is
    // among them still: there is nothing to write, and it reads as before.
    let claims = |kind: &str| format!("(concept :todo/size :the app.todo/size :as {kind})");
    for kind in ["text", "natural"] {
        desk.submit(&claims(kind)).await?;
    }
    let read = "(select (?t :todo/size ?x))";
    let (revision, before) = (desk.branch.revision(), desk.check(read).await?);
    desk.submit(&claims("text")).await?;
    assert_eq!(desk.branch.revision(), revision);
    let after = desk.check(read).await?;
    assert_eq!(
        format!("{:?}", after.refusals().collect::<Vec<_>>()),
        format!("{:?}", before.refusals().collect::<Vec<_>>())
    );
    assert_eq!(after.taken().len(), before.taken().len());
    // Each name given is a name, whichever was given last.
    for name in ["one", "two", "one"] {
        desk.submit(&says(&format!("@name :todo/{name}"))).await?;
    }
    for name in ["one", "two", "title"] {
        no_refusal(
            &desk
                .check(&format!("(select (?t :todo/{name} ?x))"))
                .await?,
        );
    }
    Ok(())
}
on_both!(
    says_again_what_was_changed,
    it_says_again_what_was_changed_on_a_volatile_branch,
    it_says_again_what_was_changed_on_a_filesystem_branch
);

/// A retraction may take back what no claim of the name types, so with a
/// claim a peer wrote beside ours it says which it means, whichever of the
/// two types the value.
async fn a_retraction<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    for (at, (ours, theirs, value)) in [
        ("integer", "text", "\"old\""),
        ("integer", "text", "3"),
        ("{:a text}", "{:a text :b text}", "{:a \"old\" :b \"old\"}"),
        ("#[:off :on]", "#[:gone :on]", ":gone"),
        ("any", "text", "\"old\""),
    ]
    .into_iter()
    .enumerate()
    {
        let ours = format!("(concept :r{at}/v :the app.r{at}/v :as {ours})");
        let theirs = format!("(concept :r{at}/v :the peer.r{at}/v :as {theirs})");
        desk.submit(&format!(
            "(concept :w{at}/ours :the app.r{at}/v :as any) (concept :w{at}/theirs :the peer.r{at}/v :as any)
             (assert (r:{at} :w{at}/ours {value} :w{at}/theirs {value})) {ours}"
        ))
        .await?;
        let claim = stored(&theirs)?;
        desk.arrive(|changes| claim.clone().assert(changes)).await?;
        let retraction = format!("(retract (r:{at} :r{at}/v {value}))");
        let before = desk.branch.revision();
        let refused = desk.refused(&retraction).await?;
        let mut lines = vec![ours.clone(), theirs.clone()];
        lines.sort();
        assert!(
            matches!(&refused, Error::Contested(_, said) if *said == lines),
            "{retraction}: {refused:?}"
        );
        assert_eq!(desk.branch.revision(), before);
        // With the claim meant in the text, it takes back that one's alone.
        desk.submit(&format!("{ours} {retraction}")).await?;
        let left = |name: &str| format!("(select (r:{at} :w{at}/{name} ?x))");
        assert_eq!(desk.submit(&left("ours")).await?.len(), 0, "{ours}");
        assert_eq!(desk.submit(&left("theirs")).await?.len(), 1, "{ours}");
    }
    Ok(())
}

on_both!(
    a_retraction,
    it_refuses_a_retraction_a_peers_claim_could_take_on_a_volatile_branch,
    it_refuses_a_retraction_a_peers_claim_could_take_on_a_filesystem_branch
);

/// A claim only a session layer holds goes with the session, so a document
/// that claims it writes it.
async fn a_claim_in_session<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let title = "(concept :todo/title :the app.todo/title :as text)";
    let loud = "(concept :todo/loud :the app.todo/loud :as any)";
    let held = |claim: &str| -> Result<Changes> {
        let mut changes = Changes::new();
        stored(claim)?.assert(&mut changes);
        Ok(changes)
    };
    // In a stack's own layer.
    let stack = desk.branch.stack().perform(desk.operator).await?;
    let layer = dialog_repository::SESSION.parse::<Entity>()?;
    stack.session(&layer)?.apply(held(title)?)?;
    let analyzer = Analyzer::new()?;
    let checked = check_on(&analyzer, &stack, title, desk.operator).await?;
    let (transaction, _) =
        dialog_notation::stage(stack.transaction(), &analyzer, &checked, desk.operator).await?;
    transaction
        .commit()
        .publish()
        .perform(desk.operator)
        .await?;
    let titles = check_on(&analyzer, stack.primary(), TITLES, desk.operator).await?;
    no_refusal(&titles);
    // And in a branch's session overlay.
    desk.branch.overlay().apply(held(loud)?)?;
    desk.submit(loud).await?;
    let gone = desk.branch.overlay().clone();
    let mut changes = Changes::new();
    stored(loud)?.retract(&mut changes);
    gone.apply(changes)?;
    no_refusal(&desk.check("(select (?t :todo/loud ?x))").await?);
    Ok(())
}

/// A name is looked up where any fact read with no `:in` is, in the primary,
/// whatever a session holds: a claim that a stack's session layer or a
/// branch's overlay alone has is not found, and one there of a name the
/// primary has a claim of leaves nothing open.
///
/// Read through a stack, whose session layer is `:session`, the overlay of the
/// primary's branch is a part of the primary, for a claim as for every fact.
async fn only_the_primary<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let ours = "(concept :todo/title :the app.todo/title :as text)";
    let other = "(concept :todo/title :the other.todo/title :as text)";
    let holding = |claim: &str| -> Result<Changes> {
        let mut changes = Changes::new();
        stored(claim)?.assert(&mut changes);
        Ok(changes)
    };
    let leaving = |claim: &str| -> Result<Changes> {
        let mut changes = Changes::new();
        stored(claim)?.retract(&mut changes);
        Ok(changes)
    };
    let analyzer = Analyzer::new()?;
    let stack = desk.branch.stack().perform(desk.operator).await?;
    let session = stack.session(&dialog_repository::SESSION.parse::<Entity>()?)?;

    session.apply(holding(ours)?)?;
    let by_stack = check_on(&analyzer, &stack, TITLES, desk.operator).await?;
    let refused = by_stack
        .refusals()
        .next()
        .and_then(|one| one.refusal.clone());
    assert!(
        matches!(&refused, Some(Error::Undeclared(_))),
        "{refused:?}"
    );
    session.apply(leaving(ours)?)?;

    desk.branch.overlay().apply(holding(ours)?)?;
    let refused = desk.refused(TITLES).await?;
    assert!(matches!(&refused, Error::Undeclared(_)), "{refused:?}");
    no_refusal(&check_on(&analyzer, &stack, TITLES, desk.operator).await?);

    // The same claim in the primary as well, and then another one beside it.
    desk.submit(ours).await?;
    let stack = desk.branch.stack().perform(desk.operator).await?;
    let session = stack.session(&dialog_repository::SESSION.parse::<Entity>()?)?;
    let found = async || -> Result<()> {
        for checked in [
            check_on(&analyzer, &stack, TITLES, desk.operator).await?,
            desk.check(TITLES).await?,
        ] {
            no_refusal(&checked);
            let taken: Vec<&str> = checked.taken().iter().map(|one| &*one.claim).collect();
            assert_eq!(taken, [ours]);
        }
        Ok(())
    };
    session.apply(holding(ours)?)?;
    found().await?;
    session.apply(leaving(ours)?)?;
    session.apply(holding(other)?)?;
    found().await?;
    session.apply(leaving(other)?)?;
    desk.branch.overlay().apply(leaving(ours)?)?;
    desk.branch.overlay().apply(holding(other)?)?;
    let checked = desk.check(TITLES).await?;
    no_refusal(&checked);
    assert_eq!(checked.taken().len(), 1);
    assert_eq!(checked.taken()[0].claim, ours);
    Ok(())
}

on_both!(
    only_the_primary,
    it_looks_a_name_up_in_the_primary_alone_on_a_volatile_branch,
    it_looks_a_name_up_in_the_primary_alone_on_a_filesystem_branch
);

on_both!(
    a_claim_in_session,
    it_writes_a_claim_a_session_alone_holds_on_a_volatile_branch,
    it_writes_a_claim_a_session_alone_holds_on_a_filesystem_branch
);

on_both!(
    writes_a_claim_once,
    it_writes_a_claim_once_on_a_volatile_branch,
    it_writes_a_claim_once_on_a_filesystem_branch
);

/// However many claims a peer writes under one name, and however much that
/// is none, what is said of them is a few lines and a number.
async fn says_a_few<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let many: Vec<StoredClaim> = (0..200)
        .map(|at| stored(&format!("(concept :m/note :the peer.m/note{at} :as text)")))
        .collect::<Result<_>>()?;
    let nothing: Vec<Meta> = (0..200)
        .map(|at| -> Result<Meta> {
            Ok(Meta {
                the: "dialog.concept/value".parse()?,
                of: "m/other:".parse()?,
                is: Value::String(format!("no claim {at}")),
            })
        })
        .collect::<Result<_>>()?;
    desk.arrive(|changes| {
        many.into_iter().for_each(|claim| claim.assert(changes));
        nothing.into_iter().for_each(|fact| fact.assert(changes));
    })
    .await?;
    let refused = desk.refused("(select (?t :m/note ?x))").await?;
    assert!(matches!(&refused, Error::Contested(_, lines) if lines.len() == 200));
    assert!(refused.to_string().ends_with(", and 192 more"), "{refused}");
    let checked = desk.check("(select (?t :m/other ?x))").await?;
    assert_eq!(checked.set_aside().len(), 200);
    let warned = checked
        .diagnostics()
        .iter()
        .filter(|said| said.message.contains("set aside"))
        .count();
    assert_eq!(warned, 9);
    Ok(())
}

on_both!(
    says_a_few,
    it_says_a_few_of_many_claims_a_peer_wrote_on_a_volatile_branch,
    it_says_a_few_of_many_claims_a_peer_wrote_on_a_filesystem_branch
);

/// `@name` on a claim is a second short name of it: both are the one claim,
/// and a document using both reads one relation.
async fn two_names<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.submit(&format!(
        "(concept :todo/title :the app.todo/title :as text @name :task/label) {MILK}"
    ))
    .await?;
    let both = "(select {:t ?t :x ?x} (?t :todo/title ?x) (?t :task/label ?x))";
    let checked = desk.check(both).await?;
    no_refusal(&checked);
    let this = stored("(concept :todo/title :the app.todo/title :as text)")?.this;
    assert_eq!(checked.taken().len(), 2);
    assert!(checked.taken().iter().all(|taken| taken.this == this));
    assert_eq!(desk.submit(both).await?, ["{:t todo:1 :x \"milk\"}"]);
    assert_eq!(
        desk.submit("(select (?t :task/label ?x))").await?,
        ["(todo:1 :task/label \"milk\")"]
    );
    Ok(())
}

on_both!(
    two_names,
    it_reads_one_claim_by_either_of_two_names_on_a_volatile_branch,
    it_reads_one_claim_by_either_of_two_names_on_a_filesystem_branch
);

/// What a peer wrote and no document can use is set aside and said, and the
/// name still means the claim that can be used.
async fn sets_aside<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.submit(&format!("{CLAIMS} {MILK}")).await?;
    let title: Entity = "todo/title:".parse()?;
    let under = |is: &Value| -> Result<Meta> {
        Ok(Meta {
            the: "dialog.concept/value".parse()?,
            of: title.clone(),
            is: is.clone(),
        })
    };
    let this = |value: &Value| -> Result<Entity> {
        use base58::ToBase58;
        let reference = value.reference().as_bytes().to_base58();
        Ok(format!("concept:{reference}").parse()?)
    };
    // What is no claim, and a claim whose line would not be read as the claim
    // it is.
    let junk = Value::String("no concept".into());
    let unwritable = {
        use dialog_corpus::Composite;
        let text = |text: &str| Value::String(text.into());
        let map = |entries: Vec<(Value, Value)>| Composite::map(entries).map(Value::Composite);
        let record = map(vec![(text("a b) c"), text("text"))])?;
        map(vec![
            (text("the"), Value::Symbol("app.todo/title".parse()?)),
            (text("type"), map(vec![(text("record"), record)])?),
        ])?
    };
    let theirs = stored("(concept :todo/title :the peer.todo/title :as text)")?;
    let named = |of: &Entity| -> Result<Meta> {
        Ok(Meta {
            the: "dialog.meta/name".parse()?,
            of: of.clone(),
            is: Value::Entity(title.clone()),
        })
    };
    let written = [
        under(&junk)?,
        under(&unwritable)?,
        // A claim is what is stored under its name. That something is called
        // so, or that a value is under the claim's own entity, makes none.
        named(&theirs.this)?,
        named(&"todo:1".parse()?)?,
        Meta {
            of: theirs.this.clone(),
            ..under(&theirs.value)?
        },
    ];
    desk.arrive(|changes| written.into_iter().for_each(|fact| fact.assert(changes)))
        .await?;

    let checked = desk.check(TITLES).await?;
    no_refusal(&checked);
    let mut aside: Vec<_> = checked
        .set_aside()
        .iter()
        .map(|aside| (aside.this.clone(), aside.why.clone()))
        .collect();
    aside.sort_by_key(|(this, _)| this.to_string());
    let mut expected = vec![
        (this(&junk)?, Aside::Unread),
        (this(&unwritable)?, Aside::Unread),
    ];
    expected.sort_by_key(|(this, _)| this.to_string());
    assert_eq!(aside, expected);
    let warned: Vec<_> = checked
        .diagnostics()
        .iter()
        .filter(|said| said.message.contains("set aside"))
        .collect();
    assert_eq!(warned.len(), 2);
    assert!(warned.iter().all(|said| said.span.is_some()));
    assert_eq!(
        desk.submit(TITLES).await?,
        ["(todo:1 :todo/title \"milk\")"]
    );
    // A document that does not use the name is told nothing of it.
    assert!(
        desk.check("(select (?t :todo/loud ?x))")
            .await?
            .set_aside()
            .is_empty()
    );
    Ok(())
}

on_both!(
    sets_aside,
    it_sets_aside_a_claim_a_peer_wrote_that_is_none_on_a_volatile_branch,
    it_sets_aside_a_claim_a_peer_wrote_that_is_none_on_a_filesystem_branch
);

/// A claim stored under a name in full, as an older check took with a star,
/// `(concept :app.do/part* :the app.do.form/part :as any)`, names nothing: a use
/// of the name in full is told to claim the relation it spells, as where
/// nothing is stored, and the claim it is told to write is taken.
async fn names_nothing_in_full<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let text = "(concept :k/part :the app.do/part :as text) (assert (f:1 :k/part \"door\"))";
    desk.submit(text).await?;
    let older = stored("(concept :do/part :the app.do.form/part :as any)")?;
    let under = Meta {
        the: "dialog.concept/value".parse()?,
        of: "app.do/part:".parse()?,
        is: older.value.clone(),
    };
    desk.arrive(|changes| under.assert(changes)).await?;
    let claim = "(concept :do/part :the app.do/part :as text)";
    for relation in [":app.do/part*", ":app.do/part"] {
        let select = format!("(select (f:1 {relation} ?part))");
        let refused = desk.refused(&select).await?;
        assert_eq!(refused, Error::Undeclared(relation.to_string()));
        assert!(refused.to_string().contains(claim), "{refused}");
    }
    assert_eq!(
        desk.submit(&format!("{claim} (select (f:1 :do/part ?part))"))
            .await?,
        ["(f:1 :do/part \"door\")"]
    );
    Ok(())
}

on_both!(
    names_nothing_in_full,
    it_names_nothing_by_a_claim_stored_under_a_name_in_full_on_a_volatile_branch,
    it_names_nothing_by_a_claim_stored_under_a_name_in_full_on_a_filesystem_branch
);

/// The entities the claim `stored` is stored on.
async fn places<E: Writer>(desk: &Desk<'_, E>, stored: &StoredClaim) -> Result<Vec<String>> {
    let all = AttributeQueryAll::new(
        Term::from("dialog.concept/value".parse::<Relation>()?),
        Term::var("of"),
        Term::Constant(stored.value.clone()),
        Term::var("cause"),
    );
    let read = desk.branch.query();
    let rows: Vec<_> = read
        .select(all)
        .perform(desk.operator)
        .try_collect()
        .await?;
    let mut places: Vec<String> = rows.iter().map(|row| row.of.to_string()).collect();
    places.sort();
    Ok(places)
}

/// A claim is stored under its relation as under its name, the same value, so
/// that a write that names the relation alone can be held to it. Either may
/// come alone, by a peer: under its relation alone it is no name's, and what
/// a name means is what is under the name. A document that makes the claim
/// stores the one that is missing, and its retraction takes both.
async fn stores_under_its_relation<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let own = "(concept :todo/title :the app.todo/title :as text)";
    let claim = stored(own)?;
    let (name, relation) = ("todo/title:", "app.todo/title:");
    let at = |of: &str| -> Result<Meta> {
        Ok(Meta {
            the: "dialog.concept/value".parse()?,
            of: of.parse()?,
            is: claim.value.clone(),
        })
    };
    desk.submit(own).await?;
    assert_eq!(places(&desk, &claim).await?, [relation, name]);
    // The relation is no short name.
    let checked = desk.check("(select (?t :app.todo/title ?x))").await?;
    assert_eq!(checked.taken(), []);

    // A peer takes back the one under the name.
    let gone = at(name)?;
    desk.arrive(|changes| gone.retract(changes)).await?;
    assert_eq!(places(&desk, &claim).await?, [relation]);
    assert!(matches!(desk.refused(TITLES).await?, Error::Undeclared(_)));
    desk.submit(own).await?;
    assert_eq!(places(&desk, &claim).await?, [relation, name]);

    // And the one under the relation.
    let gone = at(relation)?;
    desk.arrive(|changes| gone.retract(changes)).await?;
    assert_eq!(places(&desk, &claim).await?, [name]);
    let checked = desk.check(TITLES).await?;
    no_refusal(&checked);
    assert_eq!(checked.taken().len(), 1);
    desk.submit(own).await?;
    assert_eq!(places(&desk, &claim).await?, [relation, name]);
    let stands = desk.branch.revision();
    desk.submit(own).await?;
    assert_eq!(desk.branch.revision(), stands);

    // Another name of it is one fact more, and all go together, as does one
    // that is under its relation alone.
    desk.submit(&format!(
        "{own} (concept :task/label :the app.todo/title :as text)"
    ))
    .await?;
    assert_eq!(
        places(&desk, &claim).await?,
        [relation, "task/label:", name]
    );
    let retract = format!("(uninstall {})", claim.this);
    desk.submit(&retract).await?;
    assert_eq!(places(&desk, &claim).await?, Vec::<String>::new());
    let alone = at(relation)?;
    desk.arrive(|changes| alone.assert(changes)).await?;
    desk.submit(&retract).await?;
    assert_eq!(places(&desk, &claim).await?, Vec::<String>::new());

    // A collection is stored under its domain.
    let list = "(concept :todo/list :the app.todo.list :as {text natural})";
    desk.submit(list).await?;
    assert_eq!(
        places(&desk, &stored(list)?).await?,
        ["app.todo.list:", "todo/list:"]
    );
    Ok(())
}

on_both!(
    stores_under_its_relation,
    it_stores_a_claim_under_its_relation_too_on_a_volatile_branch,
    it_stores_a_claim_under_its_relation_too_on_a_filesystem_branch
);

/// A fact in the primitive form is held to what the database claims of its
/// relation, whatever the document says beside it and whatever the session
/// read before (#1296): each document has one verdict in a session that has
/// just opened and in one told every claim.
async fn holds_a_primitive_write<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    const TEXT: &str = "(concept :c/t :the xyz.c/t :as text)";
    const ANY: &str = "(concept :c/raw :the xyz.c/t :as any)";
    const OTHER: &str = "(concept :c/s :the xyz.c/s :as text)
         (concept :c/a :the xyz.c/a :as any)
         (concept :c/k :the xyz.c.k :as {text natural})";
    let write = |the: &str, is: &str| {
        format!("(assert (:memory claim-one {{:the {the} :of c:1 :is {is}}}))")
    };
    let copy = |the: &str| {
        format!(
            "(induce {{:when #{{(:memory claim-one {{:the {the} :of ?e :is ?x}})}}
                       :assert #{{(?e :c/t ?x)}}}})"
        )
    };
    let seven = write(":xyz.c/t", "7");
    let read = "(select (?e :c/t ?x))";
    let entry = r#"{:domain :xyz.c.k :name "a"}"#;
    let mut told = Analyzer::new()?;
    let verdicts = async |told: &Analyzer, text: &str| -> Result<bool> {
        let new = desk.check(text).await?;
        let told = check_on(told, desk.branch, text, desk.operator).await?;
        let of = |checked: &Checked| -> Vec<String> {
            let refusals = checked.refusals().filter_map(|said| said.refusal.as_ref());
            refusals
                .map(|refusal| format!("{:?}", std::mem::discriminant(refusal)))
                .collect()
        };
        assert_eq!(of(&new), of(&told), "{text}");
        assert_eq!(rules(&new), rules(&told), "{text}");
        Ok(new.refusals().next().is_none())
    };

    desk.submit_with(&mut told, &format!("{TEXT} {OTHER}"))
        .await?;
    let stands = desk.branch.revision();
    for (text, taken) in [
        (seven.clone(), false),
        (format!("{seven} {read}"), false),
        (write(":xyz.c/t", r#""seven""#), true),
        (write(":xyz.c.k/a", r#""x""#), false),
        (write(entry, r#""x""#), false),
        (write(":xyz.c.k/a", "7"), true),
        (write(entry, "7"), true),
        // A text is read as one, and any value is not.
        (copy(":xyz.c/s"), true),
        (copy(":xyz.c/a"), false),
        // No claim is of it.
        (write(":xyz.c/none", "7"), true),
        // What is stored against its claim is taken back.
        (seven.replace("assert", "retract"), true),
    ] {
        assert_eq!(verdicts(&told, &text).await?, taken, "{text}");
    }
    let refused = desk.refused(&seven).await?;
    assert!(matches!(&refused, Error::Refused(_)), "{refused:?}");
    let checked = desk.check(&seven).await?;
    assert!(
        apply(&mut Analyzer::new()?, desk.branch, &checked, desk.operator)
            .await
            .is_err()
    );
    assert_eq!(desk.branch.revision(), stands);
    // It gives the document no name.
    let checked = desk.check(&write(":xyz.c/t", r#""seven""#)).await?;
    assert_eq!(checked.taken(), []);

    // One of its claims takes it, which the document does not say.
    desk.submit_with(&mut told, ANY).await?;
    assert!(verdicts(&told, &format!("{seven} {read}")).await?);
    assert!(verdicts(&told, &seven).await?);
    desk.submit(&seven).await?;
    assert_eq!(
        desk.submit("(select (?e :c/raw ?x))").await?,
        ["(c:1 :c/raw 7)"]
    );
    desk.submit_with(&mut told, &format!("(uninstall {})", stored(ANY)?.this))
        .await?;
    assert!(!verdicts(&told, &seven).await?);
    Ok(())
}

on_both!(
    holds_a_primitive_write,
    it_holds_a_primitive_write_to_the_claims_of_its_relation_on_a_volatile_branch,
    it_holds_a_primitive_write_to_the_claims_of_its_relation_on_a_filesystem_branch
);

/// What a peer stored under a relation is a claim of it whether or not a name
/// has it too, and holds a primitive write. What is no claim, or claims
/// another relation, is set aside and said, and holds nothing.
async fn holds_to_what_a_peer_claims<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let at = |of: &str, is: &Value| -> Result<Meta> {
        Ok(Meta {
            the: "dialog.concept/value".parse()?,
            of: of.parse()?,
            is: is.clone(),
        })
    };
    let write =
        |is: &str| format!("(assert (:memory claim-one {{:the :xyz.c/t :of c:1 :is {is}}}))");
    let named = "(select (?e :c/t ?x))";
    let claim = stored("(concept :c/t :the xyz.c/t :as text)")?;
    let elsewhere = stored("(concept :c/n :the xyz.c/n :as natural)")?;
    let junk = Value::String("no claim".into());
    let (junk, misplaced) = (at("xyz.c/t:", &junk)?, at("xyz.c/t:", &elsewhere.value)?);
    desk.arrive(|changes| {
        junk.assert(changes);
        misplaced.assert(changes);
    })
    .await?;
    let checked = desk.check(&write("7")).await?;
    no_refusal(&checked);
    let mut aside: Vec<_> = checked
        .set_aside()
        .iter()
        .map(|aside| (aside.name.as_str(), aside.why.to_string()))
        .collect();
    aside.sort();
    let mut expected = [Aside::Unread, Aside::Elsewhere].map(|why| ("xyz.c/t", why.to_string()));
    expected.sort();
    assert_eq!(aside, expected);
    let warned = checked.diagnostics().iter();
    let warned = warned.filter(|said| said.message.contains("set aside"));
    assert_eq!(warned.filter(|said| said.span.is_some()).count(), 2);

    // Under its relation alone, it is a claim no name means.
    let under = at("xyz.c/t:", &claim.value)?;
    desk.arrive(|changes| under.assert(changes)).await?;
    let refused = desk.refused(&write("7")).await?;
    assert!(matches!(&refused, Error::Refused(_)), "{refused:?}");
    no_refusal(&desk.check(&write(r#""seven""#)).await?);
    assert!(matches!(desk.refused(named).await?, Error::Undeclared(_)));

    // Under a name alone, it is what the name means where it is used.
    let (gone, name) = (at("xyz.c/t:", &claim.value)?, at("c/t:", &claim.value)?);
    desk.arrive(|changes| {
        gone.retract(changes);
        name.assert(changes);
    })
    .await?;
    no_refusal(&desk.check(&write("7")).await?);
    let refused = desk.refused(&format!("{} {named}", write("7"))).await?;
    assert!(matches!(&refused, Error::Refused(_)), "{refused:?}");
    Ok(())
}

on_both!(
    holds_to_what_a_peer_claims,
    it_holds_a_primitive_write_to_what_a_peer_claims_on_a_volatile_branch,
    it_holds_a_primitive_write_to_what_a_peer_claims_on_a_filesystem_branch
);

/// A claim is taken back by its entity, with its names. One retracted and
/// claimed again in one document stands.
async fn retracts<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let mut session = Analyzer::new()?;
    desk.submit_with(&mut session, &format!("{CLAIMS} {MILK}"))
        .await?;
    let own = "(concept :todo/title :the app.todo/title :as text)";
    let this = stored(own)?.this;
    desk.submit(&format!("(uninstall {this}) {own}")).await?;
    assert_eq!(desk.submit(TITLES).await?.len(), 1);
    desk.submit_with(&mut session, &format!("(uninstall {this})"))
        .await?;
    assert!(matches!(desk.refused(TITLES).await?, Error::Undeclared(_)));
    let told = check_on(&session, desk.branch, TITLES, desk.operator).await?;
    assert!(matches!(
        told.refusals().next().and_then(|said| said.refusal.clone()),
        Some(Error::Undeclared(_))
    ));
    // Under every name, whoever gave it one, and no other claim of them.
    let other = "(concept :todo/title :the app.todo/count :as natural)";
    desk.submit("(concept :todo/title :the app.todo/title :as text @name :task/label)")
        .await?;
    let theirs = StoredClaim {
        name: "peer/label".into(),
        ..stored(own)?
    };
    desk.arrive(|changes| {
        theirs.assert(changes);
        stored(other)
            .into_iter()
            .for_each(|claim| claim.assert(changes));
    })
    .await?;
    let label = "(select {:t ?t :x ?x} (?t :peer/label ?x) (?t :task/label ?x))";
    no_refusal(&desk.check(label).await?);
    desk.submit(&format!("(uninstall {this})")).await?;
    for name in ["peer/label", "task/label"] {
        let refused = desk.refused(&format!("(select (?t :{name} ?x))")).await?;
        assert!(matches!(&refused, Error::Undeclared(_)), "{refused:?}");
    }
    let checked = desk.check(TITLES).await?;
    let taken: Vec<&str> = checked.taken().iter().map(|one| &*one.claim).collect();
    assert_eq!(taken, [other]);
    Ok(())
}

on_both!(
    retracts,
    it_retracts_a_claim_by_its_entity_on_a_volatile_branch,
    it_retracts_a_claim_by_its_entity_on_a_filesystem_branch
);

/// No document writes what a claim is stored as, whatever it calls the
/// relation, and nothing of the document that tries is written.
async fn keeps_its_own<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let text =
        "(concept :c/v :the dialog.concept/value :as any) (concept :c/w :the app.c/w :as text)
         (assert (x:1 :c/w \"a\")) (assert (claim:x :c/v* 1))";
    let mut analyzer = Analyzer::new()?;
    let checked = check_on(&analyzer, desk.branch, text, desk.operator).await?;
    let refused = apply(&mut analyzer, desk.branch, &checked, desk.operator).await;
    assert!(
        matches!(&refused, Err(ApplyError::Refused(said))
            if matches!(said.refusal, Some(Error::DialogOwned(_)))),
        "{refused:?}"
    );
    assert!(matches!(
        desk.refused("(select (?x :c/w ?y))").await?,
        Error::Undeclared(_)
    ));
    Ok(())
}

on_both!(
    keeps_its_own,
    it_lets_no_document_write_what_a_claim_is_stored_as_on_a_volatile_branch,
    it_lets_no_document_write_what_a_claim_is_stored_as_on_a_filesystem_branch
);

/// The rule that a form of `word`, whose parts are `parts`, stands for `made`.
fn word(word: &str, parts: &str, made: &str) -> String {
    format!(
        "(deduce {{:when #{{(?f :syntax-form `({word} {parts}))}}
                   :assert #{{(?f :syntax-expansion* `{made})}}}})"
    )
}

/// A name a rule about syntax writes is looked up for the document that
/// defines the rule, which stores what it means: a later document that uses
/// the word asks for nothing, and means the same once the database holds
/// another claim of the name.
#[dialog_common::test]
async fn it_resolves_a_name_a_rule_about_syntax_writes() -> Result<()> {
    let (operator, branch) = volatile().await?;
    let desk = Desk {
        branch: &branch,
        operator: &operator,
    };
    desk.submit(CLAIMS).await?;
    let titled = word("app/titled", "?t ?x", "(assert (?t :todo/title ?x))");
    desk.submit(&format!("{titled} (app/titled todo:1 \"milk\")"))
        .await?;
    assert_eq!(desk.submit(TITLES).await?.len(), 1);
    desk.submit("(concept :todo/title :the other.todo/title :as text)")
        .await?;
    assert!(matches!(desk.refused(TITLES).await?, Error::Contested(..)));
    let used = desk.check("(app/titled todo:2 \"eggs\")").await?;
    no_refusal(&used);
    assert!(used.taken().is_empty(), "{:?}", used.taken());
    desk.submit("(app/titled todo:2 \"eggs\")").await?;
    assert_eq!(
        desk.submit(
            "(concept :todo/title :the app.todo/title :as text) (select (?t :todo/title ?x))"
        )
        .await?
        .len(),
        2
    );
    Ok(())
}

/// A name a rule about syntax writes that its author claims nowhere means what
/// it does in the document that uses the word: what the database holds under
/// it, though the document does not say the name, checked whole or form by
/// form.
#[dialog_common::test]
async fn it_resolves_a_name_that_only_an_expansion_says() -> Result<()> {
    let (operator, branch) = volatile().await?;
    let desk = Desk {
        branch: &branch,
        operator: &operator,
    };
    // To `app/late` the name is a part of another word's form, which may be
    // data, so it is stored with no claim of it.
    desk.submit(&word("app/note", "?t ?the ?x", "(assert (?t ?the ?x))"))
        .await?;
    desk.submit(&word("app/late", "?t ?x", "(app/note ?t :todo/title ?x)"))
        .await?;
    let late = "(app/late todo:1 \"milk\")";
    assert!(matches!(
        desk.refused(late).await?,
        Error::Undeclared(name) if name == ":todo/title"
    ));
    desk.submit(CLAIMS).await?;
    let used = desk.check(late).await?;
    no_refusal(&used);
    let taken: Vec<_> = used.taken().iter().map(|taken| &taken.name).collect();
    assert_eq!(taken, ["todo/title"]);
    no_refusal(&check_forms_on(&Analyzer::new()?, desk.branch, late, desk.operator).await?);
    desk.submit(late).await?;
    assert_eq!(
        desk.submit(TITLES).await?,
        ["(todo:1 :todo/title \"milk\")"]
    );
    // Two claims of it leave it open there as they do in the text.
    desk.submit("(concept :todo/title :the other.todo/title :as text)")
        .await?;
    assert!(matches!(desk.refused(late).await?, Error::Contested(..)));
    Ok(())
}

/// What a rule about syntax writes in the primitive form is held to the claims
/// the document knows of its relation. Where it knows none the relation is
/// said by name, whatever the database holds: it is not looked up, which would
/// wait once more.
#[dialog_common::test]
async fn it_says_which_relation_an_expansion_writes_unchecked() -> Result<()> {
    let (operator, branch) = volatile().await?;
    let desk = Desk {
        branch: &branch,
        operator: &operator,
    };
    let claim = "(concept :c/t :the xyz.c/t :as text)";
    let put = "(assert (:memory claim-one {:the :xyz.c/t :of ?t :is ?x}))";
    desk.submit(&word("app/put", "?t ?x", put)).await?;
    desk.submit(claim).await?;
    let unchecked = |checked: &Checked| {
        let said = checked.diagnostics().iter();
        said.filter(|said| {
            said.message
                .contains("`:xyz.c/t` here in the primitive form")
        })
        .count()
    };
    let used = desk.check("(app/put c:1 7)").await?;
    no_refusal(&used);
    assert_eq!(unchecked(&used), 1, "{:?}", used.diagnostics());
    let named = "(select (:memory claim-one {:the :xyz.c/t :of c:2 :is ?x}))";
    for known in [claim, named] {
        let refused = desk.refused(&format!("{known} (app/put c:1 7)")).await?;
        assert!(matches!(&refused, Error::Refused(_)), "{refused:?}");
        let used = desk
            .check(&format!("{known} (app/put c:1 \"seven\")"))
            .await?;
        no_refusal(&used);
        assert_eq!(unchecked(&used), 0);
    }
    Ok(())
}

/// What is said of a rule about syntax, `@my/tag`, is said under a name the
/// database holds a claim of, as an `assert` of the same fact is.
#[dialog_common::test]
async fn it_resolves_a_name_said_of_a_rule_about_syntax() -> Result<()> {
    let (operator, branch) = volatile().await?;
    let desk = Desk {
        branch: &branch,
        operator: &operator,
    };
    desk.submit(CLAIMS).await?;
    let tagged = "(rule (deduce (?f :syntax-expansion* `(?t :todo/title ?x))) @my/tag \"a\"
                    (?f :syntax-form `(app/titled ?t ?x)))";
    let refused = desk.refused(tagged).await?;
    assert!(
        matches!(&refused, Error::Undeclared(name) if name == ":my/tag"),
        "{refused:?}"
    );
    desk.submit("(concept :my/tag :the app.my/tag :as text)")
        .await?;
    desk.submit(tagged).await?;
    let tags = desk.submit("(select (?f :my/tag ?tag))").await?;
    assert_eq!(tags.len(), 1, "{tags:?}");
    Ok(())
}

/// What a claim is stored as does not turn on what it is called or on the
/// order its type was written in, and is what a use of it refers to. Every
/// type a claim may have is read back.
#[dialog_common::test]
async fn it_stores_a_claim_as_what_it_says() -> Result<()> {
    let same =
        |one: &str, other: &str| -> Result<bool> { Ok(stored(one)?.this == stored(other)?.this) };
    let record = "(concept :chat/say :the xyz.chat/say :as {:text text :at natural})";
    for other in [
        "(concept :chat/say :the xyz.chat/say :as {:at natural :text text})",
        "(concept :talk/say :the xyz.chat/say :as {:text text :at natural})",
        "(concept :chat/say :the xyz.chat/say :as {:text text :at natural})",
    ] {
        assert!(same(record, other)?, "{other}");
    }
    assert!(same(
        "(concept :t/state :the xyz.t/state :as #[:todo :done])",
        "(concept :t/state :the xyz.t/state :as #[:done :todo])"
    )?);
    for other in [
        "(concept :chat/say :the xyz.chat/say :as {:text natural :at natural})",
        "(concept :chat/say :the xyz.chat/say :as {:text text :at (option natural)})",
        "(concept :chat/say :the abc.chat/say :as {:text text :at natural})",
    ] {
        assert!(!same(record, other)?, "{other}");
    }

    let (operator, branch) = volatile().await?;
    let desk = Desk {
        branch: &branch,
        operator: &operator,
    };
    for (at, (kind, star, domain)) in [
        ("any", "", ""),
        ("text", "*", ""),
        ("keyword", "", ""),
        ("integer", "", ""),
        ("#[:todo :done]", "", ""),
        ("{:b (option integer) :c #[:x :y] :text text}", "", ""),
        ("{text entity}", "", "."),
        ("{position #[:a :b]}", "*", "."),
        ("(option text)", "", ""),
        ("(option #[:todo :done])", "", ""),
    ]
    .into_iter()
    .enumerate()
    {
        let slash = if domain.is_empty() { "/" } else { domain };
        let claim = format!("(concept :t/k{at} :the xyz.t{slash}k{at} :as {kind})");
        desk.submit(&claim).await?;
        let checked = desk
            .check(&format!("(select (?t :t/k{at}{star} _))"))
            .await?;
        assert_eq!(
            checked.set_aside(),
            [],
            "{claim} is read back as it was stored"
        );
        assert_eq!(checked.taken().len(), 1, "{claim}");
        assert_eq!(checked.taken()[0].this, stored(&claim)?.this, "{claim}");
    }
    Ok(())
}

/// The entity each type of claim is stored as, spelled out: it is what
/// another implementation has to make of the same claim, and a change to
/// how a claim is stored shows here.
#[dialog_common::test]
fn it_names_a_claim_by_these_entities() -> Result<()> {
    let mut found = Vec::new();
    for (claim, this) in ENTITIES {
        let made = stored(claim)?.this.to_string();
        if made != this {
            found.push((claim, made));
        }
    }
    assert_eq!(found, []);
    Ok(())
}

const ENTITIES: [(&str, &str); 11] = [
    (
        "(concept :t/k :the xyz.t/k :as (option text))",
        "concept:5uuvRmn5SJHvQvtpLXUFBMWozS8QyXc5gyJKnbjVs7gU",
    ),
    (
        "(concept :t/k :the xyz.t/k :as (option #[:todo :done]))",
        "concept:6Wm7YbFz9fYvDYSt9ft1PpxUdjbmR3PYkWdg2bXHqigQ",
    ),
    (
        "(concept :t/k :the xyz.t/k :as text)",
        "concept:DQZdMb9LdHs2XhVVaUSmDpic5v1p3Ego3fmzdWwpRCdG",
    ),
    (
        "(concept :t/k :the xyz.t/k :as text)",
        "concept:DQZdMb9LdHs2XhVVaUSmDpic5v1p3Ego3fmzdWwpRCdG",
    ),
    (
        "(concept :t/k :the xyz.t/k :as any)",
        "concept:3WyH6U84zgtQn6BCEmbekAQMPL8fkoRNmDvL2zbK5ED7",
    ),
    (
        "(concept :t/k :the xyz.t/k :as keyword)",
        "concept:Bw9YcCeK7Mj7afXBnjKvQ8gMCBNisoKDnNVtjDQFT4tB",
    ),
    (
        "(concept :t/k :the xyz.t/k :as integer)",
        "concept:HuwRSbh53P57bBnhiPZfqGjDxnppLkr6d2L4G7eMAGKe",
    ),
    (
        "(concept :t/k :the xyz.t/k :as #[:todo :done])",
        "concept:Cnr5N3GaHd3HrPD8dXeH3qdW3ukt5ratwtKtmzjcTpKi",
    ),
    (
        "(concept :t/k :the xyz.t/k :as {:b (option integer) :c #[:x :y] :text text})",
        "concept:EeWk3dRSqJLDf1Wzunyb738xeKcGMVgwHPn9K3fTQKAv",
    ),
    (
        "(concept :t/k :the xyz.t.k :as {text entity})",
        "concept:EUXVzmb48WFbTRgF3q66RtE1n5NtCXWSyNcsYoGApoEr",
    ),
    (
        "(concept :t/k :the xyz.t.k :as {position #[:a :b]})",
        "concept:2s92ajzQbP5guzXX4KE3sfiJUeiVCeA3zMsMnyAGJqji",
    ),
];

const SHOP: &str = "(concept :shop/name :the app.shop/name :as text)
     (concept :shop/note :the app.shop/note :as (option text))
     (assert (shop:corner :shop/name \"Corner\"))
     (assert (shop:market :shop/name \"Market\" :shop/note \"cash only\"))";
const NOTED: &str = "(concept :shop/note :the app.shop/note :as text)";
const PLAIN: &str = "(select {:s ?s :name ?name} (?s :shop/name ?name) (?s :shop/note ?note))";
const MARKED: &str =
    "(select {:s ?s :name ?name} (?s :shop/name ?name) (?s :shop/note (option ?note)))";

/// A concept says that a subject may have no value, and a program that knows
/// it from the database alone is held to it as its author's is: a plain read,
/// which would leave out who has none, is refused in every form, and nothing
/// is written.
async fn may_have_none<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.submit(SHOP).await?;
    let author = format!("(concept :shop/note :the app.shop/note :as (option text)) {PLAIN}");
    let refused = desk.refused(&author).await?;
    assert!(matches!(refused, Error::ReadUnmarked(_)), "{refused:?}");
    assert_eq!(desk.refused(PLAIN).await?, refused);
    let rule = "(rule (deduce (?s :shop/name ?note)) (?s :shop/name _) (?s :shop/note ?note))";
    assert!(matches!(desk.refused(rule).await?, Error::ReadUnmarked(_)));
    let before = desk.branch.revision();
    assert!(desk.submit(rule).await.is_err());
    assert_eq!(desk.branch.revision(), before);

    assert_eq!(desk.submit(MARKED).await?.len(), 2);
    // What may be missing may be left out of what is written.
    let copied = "(concept :shop/copy :the app.shop/copy :as {:from entity :to entity})
         (rule (_ :shop/copy! {:from ?s :to ?to}) (?s :shop/name ?name)
           (?s :shop/note (option ?note))
           (assert (?to :shop/name ?name :shop/note (option ?note))))";
    no_refusal(&desk.check(copied).await?);
    let taken = desk.check("(select (?s :shop/note _))").await?;
    assert_eq!(
        taken.taken()[0].claim,
        "(concept :shop/note :the app.shop/note :as (option text))"
    );
    Ok(())
}

on_both!(
    may_have_none,
    it_reads_a_stored_concept_that_may_have_no_value_as_its_author_on_a_volatile_branch,
    it_reads_a_stored_concept_that_may_have_no_value_as_its_author_on_a_filesystem_branch
);

/// A name stored with `(option …)` and without, as one is whose author added
/// the mark, or that a peer says otherwise of, is one concept: it is not left
/// open, and may have no value, whichever came first.
async fn says_both<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.submit(SHOP).await?;
    let marked = "(concept :shop/note :the app.shop/note :as (option text))";
    let (plain, optional) = (stored(NOTED)?, stored(marked)?);
    assert_ne!(plain.this, optional.this);
    for turn in 0..2 {
        // Without the mark first, then with it first.
        let (first, second) = match turn {
            0 => (plain.clone(), optional.clone()),
            _ => (optional.clone(), plain.clone()),
        };
        for of in [&plain, &optional] {
            let of = of.clone();
            desk.arrive(|changes| of.retract(changes)).await?;
        }
        desk.arrive(|changes| first.assert(changes)).await?;
        let mut told = Analyzer::new()?;
        desk.submit_with(&mut told, "(select (?s :shop/note _))")
            .await?;
        desk.arrive(|changes| second.assert(changes)).await?;

        assert!(matches!(desk.refused(PLAIN).await?, Error::ReadUnmarked(_)));
        assert_eq!(desk.submit(MARKED).await?.len(), 2);
        assert_eq!(desk.submit_with(&mut told, MARKED).await?.len(), 2);
        // It is written and taken back as any concept is.
        desk.submit("(assert (shop:corner :shop/note \"closed\"))")
            .await?;
        desk.submit("(retract (shop:corner :shop/note \"closed\"))")
            .await?;
        // A document that says it itself is read by what it says.
        assert_eq!(desk.submit(&format!("{NOTED} {PLAIN}")).await?.len(), 1);
    }

    // Once the one with the mark is taken back, the other is what is meant.
    desk.submit(&format!("(uninstall {})", optional.this))
        .await?;
    assert_eq!(desk.submit(PLAIN).await?.len(), 1);
    // A second type is another attribute still.
    desk.submit("(concept :shop/note :the app.shop/pages :as natural)")
        .await?;
    desk.submit(marked).await?;
    assert!(matches!(
        desk.refused("(select (?s :shop/note (option ?note)))")
            .await?,
        Error::Several(..) | Error::Contested(..)
    ));
    Ok(())
}

on_both!(
    says_both,
    it_takes_a_name_stored_with_option_and_without_for_one_on_a_volatile_branch,
    it_takes_a_name_stored_with_option_and_without_for_one_on_a_filesystem_branch
);

/// A program that declared a name in an earlier document is refused the plain
/// read of it once a peer's `(option …)` arrives. The same read in a document
/// that declares the name itself goes on.
async fn hears_of_none<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let mut running = Analyzer::new()?;
    let shops = SHOP.replace("(option text)", "text");
    desk.submit_with(&mut running, &shops).await?;
    assert_eq!(desk.submit_with(&mut running, PLAIN).await?.len(), 1);
    let optional = stored("(concept :shop/note :the app.shop/note :as (option text))")?;
    desk.arrive(|changes| optional.assert(changes)).await?;

    let checked = check_on(&running, desk.branch, PLAIN, desk.operator).await?;
    let refused: Vec<_> = checked
        .refusals()
        .map(|said| said.refusal.clone())
        .collect();
    assert!(
        matches!(&refused[..], [Some(Error::ReadUnmarked(_))]),
        "{refused:?}"
    );
    assert_eq!(desk.submit_with(&mut running, MARKED).await?.len(), 2);
    let own = format!("{NOTED} {PLAIN}");
    assert_eq!(desk.submit_with(&mut running, &own).await?.len(), 1);
    Ok(())
}

on_both!(
    hears_of_none,
    it_refuses_a_running_program_the_plain_read_a_peer_says_may_have_none_on_a_volatile_branch,
    it_refuses_a_running_program_the_plain_read_a_peer_says_may_have_none_on_a_filesystem_branch
);

/// A map a peer wrote with `(option …)` around what no concept says it of is
/// set aside, and a name declared beside it is read as before.
#[dialog_common::test]
async fn it_sets_aside_an_optional_record() -> Result<()> {
    let (operator, branch) = volatile().await?;
    let desk = Desk {
        branch: &branch,
        operator: &operator,
    };
    desk.submit(NOTED).await?;
    let text = |word: &str| Value::String(word.into());
    let record = Value::Composite(Composite::map([(
        text("record"),
        Value::Composite(Composite::map([(text("a"), text("text"))])?),
    )])?);
    let optional = Value::Composite(Composite::map([(text("option"), record)])?);
    let the = Value::Symbol("app.shop/note".parse()?);
    let value = Value::Composite(Composite::map([
        (text("the"), the),
        (text("type"), optional),
    ])?);
    let odd = StoredClaim {
        this: stored(NOTED)?.this,
        name: "shop/note".into(),
        value,
    };
    desk.arrive(|changes| odd.assert(changes)).await?;
    let checked = desk.check("(select (?s :shop/note ?note))").await?;
    no_refusal(&checked);
    assert_eq!(checked.set_aside().len(), 1);
    assert_eq!(checked.set_aside()[0].why, Aside::Unread);
    Ok(())
}

/// A name said of a claim is a short name, as a claim's own is.
#[dialog_common::test]
fn it_refuses_a_name_no_claim_can_have() -> Result<()> {
    for name in [":task/label*", ":task/label!", ":app.task/label"] {
        let text = format!("(concept :todo/title :the app.todo/title :as text @name {name})");
        let checked = compiler::check(&Analyzer::new()?, &text);
        assert!(
            matches!(
                checked.refusals().next().and_then(|said| said.refusal.clone()),
                Some(Error::SaidType(key, _, value)) if key == "name" && value == name
            ),
            "{text}: {:?}",
            checked.diagnostics()
        );
    }
    Ok(())
}

/// A space copied through a file answers by the names it had, and a value of
/// the file that is no claim this release reads is set aside in the copy, as
/// a peer's is.
#[dialog_common::test]
async fn it_reads_the_claims_of_a_copied_space() -> Result<()> {
    let (operator, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let mut branches = Vec::new();
    for _ in 0..2 {
        let repo = dialog_peer::helpers::test_repo(&operator, &peer).await;
        branches.push(repo.branch("main").open().perform(&operator).await?);
    }
    let [space, copy] = &branches[..] else {
        unreachable!("two are opened");
    };
    let operator = &operator;
    let desk = |branch| Desk { branch, operator };
    desk(space)
        .submit(&format!("{CLAIMS} {LOUD} {MILK}"))
        .await?;
    // Of a type no release has: a peer of a later one may write such.
    let mut later = stored("(concept :todo/shape :the app.todo/shape :as text)")?;
    let parts = [
        ("the", Value::Symbol("app.todo/shape".parse()?)),
        ("type", Value::UnsignedInt(7)),
    ];
    let parts = parts.map(|(part, is)| (Value::String(part.into()), is));
    later.value = Value::Composite(Composite::map(parts)?);
    desk(space).arrive(|changes| later.assert(changes)).await?;

    let mut file = Vec::new();
    let export = space.export(CsvExporter::from(&mut file));
    export.perform(operator).await?;
    let rows = CsvImporter::from(Cursor::new(file));
    let imported = copy.import(rows).perform(operator).await?;
    let left: Vec<String> = imported.left_out.iter().map(ToString::to_string).collect();
    assert!(
        left.iter()
            .all(|left| left.starts_with("dialog.db/revision of ")),
        "{left:?}"
    );
    copy.refresh(operator).await?;

    assert_eq!(
        desk(copy).submit(TITLES).await?,
        ["(todo:1 :todo/title \"milk\")"]
    );
    assert_eq!(
        desk(copy).submit("(select (?t :todo/loud ?x))").await?,
        ["(todo:1 :todo/loud \"milk\")"]
    );
    let shape = desk(copy).check("(select (?t :todo/shape ?x))").await?;
    let aside: Vec<_> = shape.set_aside().iter().map(|aside| &aside.why).collect();
    assert_eq!(aside, [&Aside::Unread]);
    Ok(())
}

/// Every kind of fact a document stores goes through a file: what the copy
/// leaves out is the history of the space alone.
#[dialog_common::test]
async fn it_copies_every_form_a_document_stores() -> Result<()> {
    let (operator, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let mut branches = Vec::new();
    for _ in 0..2 {
        let repo = dialog_peer::helpers::test_repo(&operator, &peer).await;
        branches.push(repo.branch("main").open().perform(&operator).await?);
    }
    let [space, copy] = &branches[..] else {
        unreachable!("two are opened");
    };
    let operator = &operator;
    let desk = |branch| Desk { branch, operator };
    desk(space).submit(CLAIMS).await?;
    let titled = word("app/titled", "?t ?x", "(assert (?t :todo/title ?x))");
    let forms = [
        "(concept :todo/state :the app.todo/state :as #[:open :done])",
        "(concept :todo/close :the app.todo/close :as {:todo entity})",
        "(concept :todo/card :the app.todo/card :as {:title text} @description \"One.\")",
        LOUD,
        "(rule (deduce (?t :todo/card {:title ?x})) @name :app/card (?t :todo/title ?x))",
        "(rule (_ :todo/close! {:todo ?t}) @name :app/closes
           (assert (?t :todo/state :done)))",
        &titled,
        MILK,
        "(assert (todo:1 :todo/state :open))",
    ];
    for form in forms {
        desk(space).submit(form).await?;
    }

    let written = async |branch: &Branch| -> Result<Vec<String>> {
        let mut file = Vec::new();
        let export = branch.export(CsvExporter::from(&mut file));
        export.perform(operator).await?;
        let rows = String::from_utf8(file)?;
        let mut rows: Vec<_> = rows.lines().map(ToString::to_string).collect();
        rows.retain(|row| !row.starts_with("dialog.db/revision,"));
        rows.sort();
        Ok(rows)
    };
    let mut file = Vec::new();
    let export = space.export(CsvExporter::from(&mut file));
    export.perform(operator).await?;
    let rows = CsvImporter::from(Cursor::new(file));
    let imported = copy.import(rows).perform(operator).await?;
    for left in &imported.left_out {
        let left = left.to_string();
        assert!(left.starts_with("dialog.db/revision of "), "{left}");
    }
    copy.refresh(operator).await?;
    assert_eq!(written(copy).await?, written(space).await?);

    // The copy runs what it holds: the macro, and the rules by their names.
    let desk = desk(copy);
    desk.submit("(app/titled todo:2 \"bread\")").await?;
    assert_eq!(
        desk.submit("(select (?t :todo/card {:title ?x}))").await?,
        [
            "(todo:1 :todo/card {:title \"milk\"})",
            "(todo:2 :todo/card {:title \"bread\"})"
        ]
    );
    desk.submit("(:todo/close! {:todo todo:1})").await?;
    assert_eq!(
        desk.submit("(select (?t :todo/state ?s))").await?,
        ["(todo:1 :todo/state :done)"]
    );
    Ok(())
}
