//! A document that uses a name it does not claim is read against the
//! claims the database holds (#1484, R54): [`check_on`].
//!
//! Every scenario that stores runs on the volatile and the filesystem
//! provider. What a peer wrote is landed by
//! [`arrive`](dialog_repository::helpers::arrive), the path a peer's data
//! takes, which refuses nothing.

use anyhow::{Result, anyhow};
use dialog_corpus::{Changes, Entity, Value};
use dialog_notation::apply::Writer;
use dialog_notation::live::Live;
use dialog_notation::{
    Analyzer, ApplyError, Aside, Checked, Declaration, Error, Meta, Step, StoredClaim, Syntax,
    apply, check, check_forms_on, check_on,
};
use dialog_query::Statement;
use dialog_repository::Branch;

#[path = "support/filesystem.rs"]
#[cfg(not(target_arch = "wasm32"))]
mod filesystem;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = "(claim (:todo/title text) :app.todo/title)
     (claim (:todo/loud any) :app.todo/loud)";
const LOUD: &str = "(deduce (?t :todo/loud ?x) (?t :todo/title ?x))";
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
    let checked = check(&Analyzer::new()?, text);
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
    let first = check(&Analyzer::new()?, &whole);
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
            ("todo/loud", "(claim (:todo/loud any) :app.todo/loud)"),
            ("todo/title", "(claim (:todo/title text) :app.todo/title)"),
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
        check(&analyzer, TITLES)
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

/// A concept is found by its name in a later document, with a claim of it
/// written beside its definition or with none. A claim written once it was
/// defined with none names another relation, so the name is open until the
/// first definition is taken back.
async fn finds_a_concept_claimed<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let card = "(concept (?t :todo/card* {:title ?x}) (?t :todo/title ?x))";
    let cards = "(select (?t :todo/card* ?r))";
    let milk = ["(todo:1 :todo/card* {:title \"milk\"})"];
    let first = desk.check(&format!("{CLAIMS} {card} {MILK}")).await?;
    desk.submit(&format!("{CLAIMS} {card} {MILK}")).await?;
    assert_eq!(desk.submit(cards).await?, milk);
    assert_eq!(desk.submit(&format!("{card} {cards}")).await?, milk);
    let claimed = format!("(claim (:todo/card* {{:title text}}) :app.todo/card) {card}");
    desk.submit(&claimed).await?;
    let refused = desk.refused(cards).await?;
    let Error::Contested(_, _, back) = &refused else {
        panic!("{refused:?}");
    };
    // It says what takes the first definition back, and that is one step.
    let [rule] = rules(&first).try_into().map_err(|of| anyhow!("{of:?}"))?;
    assert_eq!(back, &[format!("(retract {rule})")]);
    assert!(refused.to_string().contains(&back[0]), "{refused}");
    desk.submit(&back[0]).await?;
    assert_eq!(desk.submit(cards).await?, milk);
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
    let own = "(claim (:todo/title text) :app.todo/title)";
    let other = "(claim (:todo/title text) :peer.todo/title)";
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
    let open = Error::Contested(
        ":todo/title".into(),
        {
            let mut lines = [own, other].map(str::to_string);
            lines.sort();
            lines.to_vec()
        },
        Vec::new(),
    );
    // It is refused where it is read, written, derived from or into, the
    // document evaluated before among them.
    for text in [
        TITLES,
        MILK,
        LOUD,
        "(concept (?t :todo/title ?x) (?t :todo/loud ?x))",
        "(retract (effect :todo/title @name _))",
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
    let Error::Contested(_, lines, _) = &open else {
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
/// one document; one relation claimed one and many is not.
async fn types_and_cardinalities<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.submit("(claim (:n/size text) :xyz.n/label) (assert (n:1 :n/size \"big\"))")
        .await?;
    desk.submit("(claim (:n/size natural) :xyz.n/count) (assert (n:1 :n/size 3))")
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

    desk.submit("(claim (:badge/tag* keyword) :xyz.badge/tag)")
        .await?;
    no_refusal(&desk.check("(select (?b :badge/tag* ?t))").await?);
    assert!(matches!(
        desk.refused("(select (?b :badge/tag ?t))").await?,
        Error::Misnamed(..)
    ));
    let one = stored("(claim (:badge/tag keyword) :xyz.badge/tag)")?;
    desk.arrive(|changes| one.assert(changes)).await?;
    for name in ["badge/tag", "badge/tag*"] {
        let refused = desk.refused(&format!("(select (?b :{name} ?t))")).await?;
        assert!(
            matches!(&refused, Error::Contested(said, claims, _)
                if *said == format!(":{name}") && claims.len() == 2),
            "{refused:?}"
        );
    }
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
    let ours = "(claim (:m/in any) :app.m/in) (claim (:m/note any) :app.m/note)
        (claim (:m/size integer) :app.m/size)";
    let effect = "(effect (?t :m/in (text ?x)) (assert (?t :m/note (text ?x))))";
    desk.submit(&format!("{ours} {effect}")).await?;
    desk.submit("(assert (m:1 :m/in \"a\")) (assert (m:1 :m/size 3))")
        .await?;
    let notes = "(select (?t :m/note (text ?x)))";
    assert_eq!(desk.submit(notes).await?, ["(m:1 :m/note \"a\")"]);

    let theirs = [
        stored("(claim (:m/note text) :peer.m/note)")?,
        stored("(claim (:m/size natural) :peer.m/size)")?,
    ];
    desk.arrive(|changes| {
        for claim in theirs.clone() {
            claim.assert(changes);
        }
    })
    .await?;
    let lines = [
        "(claim (:m/note any) :app.m/note)".to_string(),
        "(claim (:m/note text) :peer.m/note)".to_string(),
    ];
    let open = Error::Contested(":m/note".into(), lines.to_vec(), Vec::new());
    let before = desk.branch.revision();
    for text in [
        effect,
        notes,
        "(select (?t :m/note ?x))",
        "(assert (m:2 :m/note \"b\"))",
        "(retract (m:1 :m/note \"a\"))",
        "(deduce (?t :m/note ?x) (?t :m/in (text ?x)))",
        "(concept (?t :m/note ?x) (?t :m/in (text ?x)))",
    ] {
        assert_eq!(desk.refused(text).await?, open, "{text}");
    }
    let sizes = "(select (?t :m/size (natural ?x)))";
    assert!(
        matches!(desk.refused(sizes).await?, Error::Contested(of, _, _) if of == ":m/size"),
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
    let renamed = "(claim (:task/label text) :app.todo/title)";
    desk.submit(renamed).await?;
    let second = desk.branch.revision();
    assert_ne!(second, first);
    desk.submit(renamed).await?;
    assert_eq!(desk.branch.revision(), second);
    // Neither is another name of it, or what a comment says of it.
    let said = format!(
        "; What is to be done.\n(claim (:my/tag text) :app.my/tag)
         (claim (:todo/title text) :app.todo/title @name :todo/what @my/tag \"a\") {TITLES}"
    );
    desk.submit(&said).await?;
    let third = desk.branch.revision();
    assert_ne!(third, second);
    desk.submit(&said).await?;
    assert_eq!(desk.branch.revision(), third);
    let this = stored(renamed)?.this;
    // Retracted and claimed again in one document, all of it stands.
    desk.submit(&format!("(retract {this}) {said}")).await?;
    let what = "(select (?t :todo/what ?x))";
    no_refusal(&desk.check(what).await?);
    desk.submit(&format!("(retract {this})")).await?;
    assert!(matches!(desk.refused(what).await?, Error::Undeclared(_)));
    desk.submit(renamed).await?;
    assert_eq!(desk.submit("(select (?t :task/label ?x))").await?.len(), 0);
    assert!(matches!(desk.refused(TITLES).await?, Error::Undeclared(_)));
    Ok(())
}

/// A retraction may take back what no claim of the name types, so with a
/// claim a peer wrote beside ours it says which it means, whichever of the
/// two types the value.
async fn a_retraction<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    for (at, (ours, theirs, value)) in [
        ("integer", "text", "\"old\""),
        ("integer", "text", "3"),
        ("{:a text}", "{:a text :b text}", "{:a \"old\" :b \"old\"}"),
        ("[:off :on]", "[:gone :on]", ":gone"),
        ("any", "text", "\"old\""),
    ]
    .into_iter()
    .enumerate()
    {
        let ours = format!("(claim (:r{at}/v {ours}) :app.r{at}/v)");
        let theirs = format!("(claim (:r{at}/v {theirs}) :peer.r{at}/v)");
        desk.submit(&format!(
            "(claim (:w{at}/ours any) :app.r{at}/v) (claim (:w{at}/theirs any) :peer.r{at}/v)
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
            matches!(&refused, Error::Contested(_, said, _) if *said == lines),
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
    let title = "(claim (:todo/title text) :app.todo/title)";
    let loud = "(claim (:todo/loud any) :app.todo/loud)";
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
    let ours = "(claim (:todo/title text) :app.todo/title)";
    let other = "(claim (:todo/title text) :other.todo/title)";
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
        .map(|at| stored(&format!("(claim (:m/note text) :peer.m/note{at})")))
        .collect::<Result<_>>()?;
    let nothing: Vec<Meta> = (0..200)
        .map(|at| -> Result<Meta> {
            Ok(Meta {
                the: "dialog.claim/value".parse()?,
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
    assert!(matches!(&refused, Error::Contested(_, lines, _) if lines.len() == 200));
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

const CARD: &str = "(concept (?t :todo/card* {:title ?x}) (?t :todo/title ?x))";
const NOTED: &str =
    "(concept (?t :todo/card* {:note ?x :title ?y}) (?t :todo/loud ?x :todo/title ?y))";
const SAID: &str = "(claim (:todo/said* any) :app.todo/said)";
const CARDS: &str = "(select (?t :todo/card* ?r))";

/// What `text` is stored as a rule by, checked alone.
async fn made<E: Writer>(desk: &Desk<'_, E>, text: &str) -> Result<Vec<Entity>> {
    let checked = desk.check(text).await?;
    assert_eq!(checked.refusals().next(), None, "{text}");
    Ok(rules(&checked))
}

/// A concept no claim is written for is read by its name from a later
/// document. Its name means its relation, and not the shape its definitions
/// have: a rule that reads it is one rule with one of them there, with two,
/// and written beside them.
async fn a_concept_by_its_name<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let claims = format!(
        "{CLAIMS} {SAID} (claim (:todo/label* text) :app.todo/label)
         (claim (:todo/count* integer) :app.todo/count) (claim (:todo/on* entity) :app.todo/on)"
    );
    let readers = [
        "(deduce (?t :todo/said* ?x) (?t :todo/card* {:title ?x}))",
        "(concept (?t :todo/shown* {:card ?r}) (?t :todo/card* ?r))",
        "(effect (?t :todo/card* {:title ?x}) (assert (?t :todo/said* ?x)))",
        // What a reader writes types what it reads, one way everywhere.
        "(effect (?t :todo/card* {:title ?x}) (assert (?t :todo/label* ?x)))",
        "(deduce (?t :todo/label* ?x) (?t :todo/card* {:title ?x}))",
        "(deduce (?t :todo/count* ?x) (?t :todo/card* {:title ?x}))",
        "(deduce (?t :todo/on* ?x) (?t :todo/card* {:title ?x}))",
        "(effect (?t :todo/loud ?y) (?t :todo/card* {:title ?x}) (assert (?t :todo/label* ?x)))",
        "(induce {:when #{(?t :todo/card* {:title ?x})} :assert #{(?t :todo/label* ?x)}})",
        "(deduce (?t :todo/count* ?y)
             (?t :todo/card* {:title (integer ?x)}) ({:of ?x :with 1} math/sum ?y))",
    ];
    let first = format!("{claims} {CARD} {MILK}");
    // What a rule written beside the definition is.
    let mut beside = Vec::new();
    for reader in readers {
        let all = made(&desk, &format!("{claims} {CARD} {reader}")).await?;
        let own = made(&desk, &format!("{CLAIMS} {CARD}")).await?;
        beside.push(
            all.into_iter()
                .filter(|rule| !own.contains(rule))
                .collect::<Vec<_>>(),
        );
    }
    assert!(beside.iter().all(|rules| rules.len() == 1), "{beside:?}");
    desk.submit(&first).await?;
    assert_eq!(
        desk.submit(CARDS).await?,
        ["(todo:1 :todo/card* {:title \"milk\"})"]
    );
    assert_eq!(
        desk.submit("(select (?t :todo/card* {:title ?x}))").await?,
        ["(todo:1 :todo/card* {:title \"milk\"})"]
    );
    let checked = desk.check(CARDS).await?;
    let [taken] = checked.taken() else {
        panic!("{:?}", checked.taken());
    };
    // The line that pins it reads the same.
    assert_eq!(
        desk.submit(&format!("{} {CARDS}", taken.claim))
            .await?
            .len(),
        1,
        "{}",
        taken.claim
    );
    // Nor is one refused there and taken here: a member is of no type in
    // either, so a sum of it is of none.
    let sum =
        "(deduce (?t :todo/count* ?y) (?t :todo/card* {:title ?x}) ({:of ?x :with 1} math/sum ?y))";
    let one = check(&Analyzer::new()?, &format!("{claims} {CARD} {sum}"));
    let one = one.refusals().next().and_then(|sum| sum.refusal.clone());
    assert!(matches!(&one, Some(Error::Unsupported(_))), "{one:?}");
    assert_eq!(Some(desk.refused(sum).await?), one);
    let mut with_one = Vec::new();
    for reader in readers {
        with_one.push(made(&desk, reader).await?);
    }
    assert_eq!(with_one, beside);

    // A peer's second definition, of another shape: one concept still.
    let theirs = desk.check(&format!("{CLAIMS} {NOTED}")).await?;
    let theirs: Vec<_> = theirs
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some((**rule).clone()),
            _ => None,
        })
        .collect();
    let [noted] = theirs.as_slice() else {
        panic!("{theirs:?}");
    };
    desk.arrive(|changes| noted.clone().assert(changes)).await?;
    for (reader, one) in readers.into_iter().zip(&with_one) {
        assert_eq!(&made(&desk, reader).await?, one, "{reader}");
    }
    assert_eq!(desk.submit(CARDS).await?.len(), 1);

    // A star is part of how it is used, as in one document.
    assert!(matches!(
        desk.refused("(select (?t :todo/card ?r))").await?,
        Error::Misnamed(..)
    ));

    // The concept goes with its rules, and leaves no name behind. The line
    // that pinned it was a claim like any other, and is taken back as one.
    desk.submit(&format!("(retract {})", taken.this)).await?;
    desk.arrive(|changes| noted.clone().retract(changes))
        .await?;
    let own = made(&desk, &format!("{CLAIMS} {CARD}")).await?;
    let [own] = own.as_slice() else {
        panic!("{own:?}");
    };
    desk.submit(&format!("(retract {own})")).await?;
    assert!(matches!(desk.refused(CARDS).await?, Error::Undeclared(_)));
    Ok(())
}

/// What a peer files under a concept's relation that is no rule deriving
/// into it defines nothing, and the documents that use other names go on.
async fn no_concept<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let fact = |the: &str, of: &Entity, is: Value| -> Result<Meta> {
        Ok(Meta {
            the: the.parse()?,
            of: of.clone(),
            is,
        })
    };
    desk.submit(&format!("{CLAIMS} {CARD} {MILK}")).await?;
    let card = made(&desk, &format!("{CLAIMS} {CARD}")).await?;
    let source = {
        let checked = desk.check(&format!("{CLAIMS} {CARD}")).await?;
        checked.steps().iter().find_map(|step| match step {
            Step::Deduce(rule) => Some(rule.encode()),
            _ => None,
        })
    };
    let source = Value::Bytes(source.ok_or_else(|| anyhow!("the rule has a body"))?);
    let on = Value::Entity("on:concept.todo/other".parse()?);
    let (absent, junk, forged): (Entity, Entity, Entity) = (
        "rule:absent".parse()?,
        "rule:junk".parse()?,
        "rule:forged".parse()?,
    );
    let written = [
        fact("dialog.rule/derives", &absent, on.clone())?,
        fact("dialog.rule/derives", &junk, on.clone())?,
        fact("dialog.rule/source", &junk, Value::Bytes(vec![255, 0, 1]))?,
        fact("dialog.rule/derives", &forged, on.clone())?,
        fact("dialog.rule/source", &forged, source)?,
        // A rule that is one, filed under a relation it does not derive.
        fact("dialog.rule/derives", &card[0], on)?,
    ];
    desk.arrive(|changes| written.into_iter().for_each(|fact| fact.assert(changes)))
        .await?;
    assert!(matches!(
        desk.refused("(select (?t :todo/other* ?r))").await?,
        Error::Undeclared(_)
    ));
    assert_eq!(desk.submit(CARDS).await?.len(), 1);
    desk.submit("(assert (todo:2 :todo/title \"eggs\"))")
        .await?;
    assert_eq!(desk.submit(CARDS).await?.len(), 2);
    Ok(())
}

on_both!(
    no_concept,
    it_finds_no_concept_in_what_a_peer_misfiled_on_a_volatile_branch,
    it_finds_no_concept_in_what_a_peer_misfiled_on_a_filesystem_branch
);

on_both!(
    a_concept_by_its_name,
    it_reads_a_concept_by_its_name_on_a_volatile_branch,
    it_reads_a_concept_by_its_name_on_a_filesystem_branch
);

/// A claim of a concept's name under another relation leaves the name open,
/// and what was made before goes on.
async fn a_claim_beside_a_concept<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.submit(&format!("{CLAIMS} {SAID} {CARD} {MILK}"))
        .await?;
    desk.submit("(deduce (?t :todo/said* ?x) (?t :todo/card* {:title ?x}))")
        .await?;
    for claim in [
        "(claim (:todo/card* {:title text}) :peer.todo/card)",
        "(claim (:todo/card* any) :peer.todo/card)",
    ] {
        let theirs = stored(claim)?;
        let back = "(retract (todo:1 :todo/card* {:title \"milk\"}))";
        // A concept is only read, found by its rules as well.
        let read = desk.refused(back).await?;
        assert!(matches!(&read, Error::Derived(_)), "{read:?}");
        desk.arrive(|changes| theirs.clone().assert(changes))
            .await?;
        let refused = desk.refused(CARDS).await?;
        let Error::Contested(_, lines, _) = &refused else {
            panic!("{refused:?}");
        };
        assert!(lines.iter().any(|line| line == claim), "{lines:?}");
        // Each line it gives says which is meant.
        let mut found = Vec::new();
        for line in lines {
            found.push(desk.submit(&format!("{line} {CARDS}")).await?.len());
        }
        found.sort();
        assert_eq!(found, [0, 1], "{lines:?}");
        assert_eq!(desk.submit("(select (?t :todo/said* ?x))").await?.len(), 1);
        desk.arrive(|changes| theirs.clone().retract(changes))
            .await?;
    }
    Ok(())
}

/// A concept found by its rules is read and never written, as in the document
/// that defines it: what writes or takes back by its name is refused, and
/// where a claim of ours has the name, means that claim.
async fn never_writes_a_concept<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let claims = format!("{CLAIMS} {SAID}");
    desk.submit(&format!("{claims} {CARD} {MILK}")).await?;
    for writes in [
        "(assert (todo:9 :todo/card* {:title \"mine\"}))",
        "(retract (todo:1 :todo/card* {:title \"milk\"}))",
        "(effect (?t :todo/title ?x) (assert (?t :todo/card* {:title ?x})))",
        "(effect (?t :todo/title ?x) (assert (?t :todo/card* {})))",
    ] {
        for refused in [
            desk.refused(writes).await?,
            check(&Analyzer::new()?, &format!("{claims} {CARD} {writes}"))
                .refusals()
                .next()
                .and_then(|refused| refused.refusal.clone())
                .ok_or_else(|| anyhow!("{writes}"))?,
        ] {
            assert!(
                matches!(&refused, Error::Derived(_)),
                "{writes}: {refused:?}"
            );
        }
    }
    assert_eq!(desk.submit(CARDS).await?.len(), 1);
    // One more definition of it is taken in both, whatever its shape.
    let another = "(deduce (?t :todo/card* {:loud ?x}) (?t :todo/loud ?x))";
    let beside = made(&desk, &format!("{claims} {CARD} {another}")).await?;
    let later = made(&desk, another).await?;
    assert_eq!(later.len(), 1);
    assert!(beside.contains(&later[0]));

    // Ours is of integers. A peer's concept has the name.
    desk.submit("(claim (:todo/size integer) :app.todo/size) (assert (todo:1 :todo/size 3))")
        .await?;
    let theirs = check(
        &Analyzer::new()?,
        &format!("{CLAIMS} (concept (?t :todo/size {{:v ?x}}) (?t :todo/title ?x))"),
    );
    let rule = theirs.steps().iter().find_map(|step| match step {
        Step::Deduce(rule) => Some((**rule).clone()),
        _ => None,
    });
    let rule = rule.ok_or_else(|| anyhow!("a concept is a rule"))?;
    desk.arrive(|changes| rule.assert(changes)).await?;
    for wrong in ["\"q\"", "{:v 1}"] {
        let refused = desk
            .refused(&format!("(assert (todo:2 :todo/size {wrong}))"))
            .await?;
        assert!(matches!(&refused, Error::Refused(_)), "{refused:?}");
    }
    desk.submit("(assert (todo:2 :todo/size 4))").await?;
    desk.submit("(retract (todo:1 :todo/size 3))").await?;
    let sizes = "(claim (:todo/size integer) :app.todo/size) (select (?t :todo/size ?x))";
    assert_eq!(desk.submit(sizes).await?, ["(todo:2 :todo/size 4)"]);
    Ok(())
}

on_both!(
    never_writes_a_concept,
    it_never_writes_a_concept_by_its_name_on_a_volatile_branch,
    it_never_writes_a_concept_by_its_name_on_a_filesystem_branch
);

/// What a claim that is stored says of the relation of a concept's own types
/// no use of it: a rule that reads the concept is the same rule with the
/// claim there, and a read answers the same.
async fn a_claim_of_a_concept<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.submit(&format!("{CLAIMS} {SAID} {CARD} {MILK}"))
        .await?;
    let reader = "(deduce (?t :todo/said* ?x) (?t :todo/card* {:title ?x}))";
    let title = "(select (?t :todo/card* {:title ?x}))";
    let whole = made(&desk, reader).await?;
    let rows = desk.submit(title).await?;
    assert_eq!(rows.len(), 1);
    for claimed in ["{:title text}", "{:title integer}", "text", "{:size any}"] {
        let claim = format!("(claim (:todo/card* {claimed}) :concept.todo/card)");
        let theirs = stored(&claim)?;
        desk.arrive(|changes| theirs.clone().assert(changes))
            .await?;
        // An analyzer that read the claim in an earlier document reads what
        // a new one does.
        let mut told = Analyzer::new()?;
        let earlier = check(&told, &claim);
        no_refusal(&earlier);
        told.applied(&earlier);
        for analyzer in [Analyzer::new()?, told] {
            let checked = check_on(&analyzer, desk.branch, reader, desk.operator).await?;
            no_refusal(&checked);
            assert_eq!(rules(&checked), whole, "{claim}");
        }
        assert_eq!(desk.submit(title).await?, rows, "{claim}");
        assert_eq!(desk.submit(CARDS).await?, rows, "{claim}");
        desk.arrive(|changes| theirs.clone().retract(changes))
            .await?;
    }
    Ok(())
}

/// A concept is found where a claim is, in the primary: one whose rules a
/// session alone holds is not found by its name.
async fn a_concept_in_session<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let defined = check(&Analyzer::new()?, &format!("{CLAIMS} {CARD}"));
    let rule = defined.steps().iter().find_map(|step| match step {
        Step::Deduce(rule) => Some((**rule).clone()),
        _ => None,
    });
    let rule = rule.ok_or_else(|| anyhow!("a concept is a rule"))?;
    let mut held = Changes::new();
    rule.assert(&mut held);
    let stack = desk.branch.stack().perform(desk.operator).await?;
    let session = dialog_repository::SESSION.parse::<Entity>()?;
    stack.session(&session)?.apply(held.clone())?;
    let checked = check_on(&Analyzer::new()?, &stack, CARDS, desk.operator).await?;
    let refused = checked
        .refusals()
        .next()
        .and_then(|one| one.refusal.clone());
    assert!(
        matches!(&refused, Some(Error::Undeclared(_))),
        "{refused:?}"
    );
    desk.branch.overlay().apply(held)?;
    let refused = desk.refused(CARDS).await?;
    assert!(matches!(&refused, Error::Undeclared(_)), "{refused:?}");
    Ok(())
}

on_both!(
    a_concept_in_session,
    it_finds_no_concept_a_session_alone_defines_on_a_volatile_branch,
    it_finds_no_concept_a_session_alone_defines_on_a_filesystem_branch
);

on_both!(
    a_claim_of_a_concept,
    it_reads_a_concept_alike_whatever_a_claim_says_of_it_on_a_volatile_branch,
    it_reads_a_concept_alike_whatever_a_claim_says_of_it_on_a_filesystem_branch
);

on_both!(
    a_claim_beside_a_concept,
    it_leaves_open_a_concept_a_peer_claims_the_name_of_on_a_volatile_branch,
    it_leaves_open_a_concept_a_peer_claims_the_name_of_on_a_filesystem_branch
);

/// `@name` on a claim is a second short name of it: both are the one claim,
/// and a document using both reads one relation.
async fn two_names<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.submit(&format!(
        "(claim (:todo/title text) :app.todo/title @name :task/label) {MILK}"
    ))
    .await?;
    let both = "(select (?t :todo/title ?x) (?t :task/label ?x))";
    let checked = desk.check(both).await?;
    no_refusal(&checked);
    let this = stored("(claim (:todo/title text) :app.todo/title)")?.this;
    assert_eq!(checked.taken().len(), 2);
    assert!(checked.taken().iter().all(|taken| taken.this == this));
    assert_eq!(desk.submit(both).await?, ["(todo:1 :todo/title \"milk\")"]);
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
            the: "dialog.claim/value".parse()?,
            of: title.clone(),
            is: is.clone(),
        })
    };
    let this = |value: &Value| -> Result<Entity> {
        use base58::ToBase58;
        let reference = value.reference().as_bytes().to_base58();
        Ok(format!("claim:{reference}").parse()?)
    };
    // What is no claim, and a claim whose line would not be read as the claim
    // it is.
    let junk = Value::String("no claim".into());
    let unwritable = {
        use dialog_corpus::Composite;
        let text = |text: &str| Value::String(text.into());
        let map = |entries: Vec<(Value, Value)>| Composite::map(entries).map(Value::Composite);
        let record = map(vec![(text("a b) c"), text("text"))])?;
        map(vec![
            (text("the"), Value::Symbol("app.todo/title".parse()?)),
            (text("many"), Value::Boolean(false)),
            (text("type"), map(vec![(text("record"), record)])?),
        ])?
    };
    let theirs = stored("(claim (:todo/title text) :peer.todo/title)")?;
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

/// A claim is taken back by its entity, with its names. One retracted and
/// claimed again in one document stands.
async fn retracts<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let mut session = Analyzer::new()?;
    desk.submit_with(&mut session, &format!("{CLAIMS} {MILK}"))
        .await?;
    let own = "(claim (:todo/title text) :app.todo/title)";
    let this = stored(own)?.this;
    desk.submit(&format!("(retract {this}) {own}")).await?;
    assert_eq!(desk.submit(TITLES).await?.len(), 1);
    desk.submit_with(&mut session, &format!("(retract {this})"))
        .await?;
    assert!(matches!(desk.refused(TITLES).await?, Error::Undeclared(_)));
    let told = check_on(&session, desk.branch, TITLES, desk.operator).await?;
    assert!(matches!(
        told.refusals().next().and_then(|said| said.refusal.clone()),
        Some(Error::Undeclared(_))
    ));
    // Under every name, whoever gave it one, and no other claim of them.
    let other = "(claim (:todo/title natural) :app.todo/count)";
    desk.submit("(claim (:todo/title text) :app.todo/title @name :task/label)")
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
    let label = "(select (?t :peer/label ?x) (?t :task/label ?x))";
    no_refusal(&desk.check(label).await?);
    desk.submit(&format!("(retract {this})")).await?;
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
    let text = "(claim (:c/v* any) :dialog.claim/value) (claim (:c/w text) :app.c/w)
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

/// A name a word's rule writes is asked for where the word is used, in the
/// document that defines it and in a later one of the same session.
#[dialog_common::test]
async fn it_resolves_a_name_a_rule_about_syntax_writes() -> Result<()> {
    let (operator, branch) = volatile().await?;
    let desk = Desk {
        branch: &branch,
        operator: &operator,
    };
    desk.submit(CLAIMS).await?;
    let word = "(deduce {:when #{(expand (app/titled ?t ?x))}
                          :assert #{(syntax (assert (?t :todo/title ?x)))}
                          :name :app/titled})";
    let mut session = Analyzer::new()?;
    desk.submit_with(
        &mut session,
        &format!("{word} (app/titled todo:1 \"milk\")"),
    )
    .await?;
    desk.submit_with(&mut session, "(app/titled todo:2 \"eggs\")")
        .await?;
    assert_eq!(desk.submit(TITLES).await?.len(), 2);
    Ok(())
}

/// What a claim is stored as does not turn on what it is called or on the
/// order its type was written in, and is what a use of it refers to. Every
/// type a claim may have is read back.
#[dialog_common::test]
async fn it_stores_a_claim_as_what_it_says() -> Result<()> {
    let same =
        |one: &str, other: &str| -> Result<bool> { Ok(stored(one)?.this == stored(other)?.this) };
    let record = "(claim (:chat/say {:text text :at natural}) :xyz.chat/say)";
    for other in [
        "(claim (:chat/say {:at natural :text text}) :xyz.chat/say)",
        "(claim (:talk/say {:text text :at natural}) :xyz.chat/say)",
        "(claim (:chat/say {:text text :at natural}) {:the :xyz.chat/say :cardinality :one})",
    ] {
        assert!(same(record, other)?, "{other}");
    }
    assert!(same(
        "(claim (:t/state [:todo :done]) :xyz.t/state)",
        "(claim (:t/state [:done :todo]) :xyz.t/state)"
    )?);
    for other in [
        "(claim (:chat/say {:text natural :at natural}) :xyz.chat/say)",
        "(claim (:chat/say {:text text :at (option natural)}) :xyz.chat/say)",
        "(claim (:chat/say* {:text text :at natural}) :xyz.chat/say)",
        "(claim (:chat/say {:text text :at natural}) :abc.chat/say)",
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
        ("[:todo :done]", "", ""),
        ("{:b (option integer) :c [:x :y] :text text}", "", ""),
        ("{text entity}", "", "."),
        ("{position [:a :b]}", "*", "."),
    ]
    .into_iter()
    .enumerate()
    {
        let slash = if domain.is_empty() { "/" } else { domain };
        let claim = format!("(claim (:t/k{at}{star} {kind}) :xyz.t{slash}k{at})");
        desk.submit(&claim).await?;
        let checked = desk
            .check(&format!("(select (?t :t/k{at}{star} ?v))"))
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

const ENTITIES: [(&str, &str); 9] = [
    (
        "(claim (:t/k text) :xyz.t/k)",
        "claim:7ghFS5eiHoeQGohW2cmctpVzBuGpdGnvhQrt5LpsYdX",
    ),
    (
        "(claim (:t/k* text) :xyz.t/k)",
        "claim:CNDPQudWF2aYBoHfRryS1i6aTU3yKpMYPdo5AYnh3chZ",
    ),
    (
        "(claim (:t/k any) :xyz.t/k)",
        "claim:FYHxMKNTvSTsmvbAMFUNFcQu2Acacnci9BQTd1BHNT4G",
    ),
    (
        "(claim (:t/k keyword) :xyz.t/k)",
        "claim:3iuYdxLyNtaPg8PikX8aFHpftxbet5XJw7qr2JgqyrPA",
    ),
    (
        "(claim (:t/k integer) :xyz.t/k)",
        "claim:54PSrxzg4e1k8FrgpszsvNBFz6pFfTqp8vWRF8XKAaDu",
    ),
    (
        "(claim (:t/k [:todo :done]) :xyz.t/k)",
        "claim:5t5GqJgs2UEbV1bJ2mP6bLBLLKkSJBrzuC5qv9QUC2C3",
    ),
    (
        "(claim (:t/k {:b (option integer) :c [:x :y] :text text}) :xyz.t/k)",
        "claim:CL33WqgorSZKrt2uqhM9Krc6uiCkFoRTqeWnjXkCajLw",
    ),
    (
        "(claim (:t/k {text entity}) :xyz.t.k)",
        "claim:9HH9sB4g98ajpBAgxNdaHj3gJPASGSW3FJa3rmBpq5Wr",
    ),
    (
        "(claim (:t/k* {position [:a :b]}) :xyz.t.k)",
        "claim:BCU6GNnKR5iVeVXyJVSY3fekVytAWtptpVUctgFdoNbS",
    ),
];

/// A name said of a claim is a short name, as a claim's own is.
#[dialog_common::test]
fn it_refuses_a_name_no_claim_can_have() -> Result<()> {
    for name in [":task/label*", ":task/label!", ":app.task/label"] {
        let text = format!("(claim (:todo/title text) :app.todo/title @name {name})");
        let checked = check(&Analyzer::new()?, &text);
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

const POINTS: &str = "(claim (:todo/points integer) :app.todo/points)
     (claim (:todo/label text) :app.todo/label)";

/// The ways two definitions come to a branch: written in one document, in a
/// document each, and as a peer's.
async fn defined<E: Writer>(desk: &Desk<'_, E>, way: usize, defines: [&str; 2]) -> Result<()> {
    match way {
        0 => {
            desk.submit(&format!("{POINTS} {} {}", defines[0], defines[1]))
                .await?;
        }
        1 => {
            for text in defines {
                desk.submit(&format!("{POINTS} {text}")).await?;
            }
        }
        _ => {
            for text in defines {
                let theirs = check(&Analyzer::new()?, &format!("{POINTS} {text}"));
                no_refusal(&theirs);
                for step in theirs.steps() {
                    if let Step::Deduce(rule) = step {
                        let rule = (**rule).clone();
                        desk.arrive(|changes| rule.assert(changes)).await?;
                    }
                }
            }
        }
    }
    Ok(())
}

/// Two concepts of one name and different types stand beside each other. A
/// read that names a type, or whose form decides one, answers that concept
/// alone, and one that names none answers both. It is so however the two came
/// and in whichever order. A plain value of a relation of one value is elected
/// among those of the type read; a member of a record is not yet, #1761, so
/// no todo here has both cards.
async fn two_types<E: Writer>(desk: Desk<'_, E>, way: usize, turned: bool) -> Result<()> {
    desk.submit(&format!(
        "{POINTS} (assert (todo:1 :todo/points 3)) (assert (todo:2 :todo/label \"L\"))
         (assert (todo:3 :todo/points 5)) (assert (todo:3 :todo/label \"M\"))"
    ))
    .await?;
    for (number, text) in [
        (
            "(concept (?t :todo/card {:v ?n}) (?t :todo/points ?n) (?n < 5))",
            "(concept (?t :todo/card {:v ?l}) (?t :todo/label ?l) (unless (?t :todo/points 5)))",
        ),
        (
            "(concept (?t :todo/rank* ?n) (?t :todo/points ?n))",
            "(concept (?t :todo/rank* ?l) (?t :todo/label ?l))",
        ),
        (
            "(concept (?t :todo/one ?n) (?t :todo/points ?n))",
            "(concept (?t :todo/one ?l) (?t :todo/label ?l))",
        ),
    ] {
        let defines = if turned {
            [text, number]
        } else {
            [number, text]
        };
        defined(&desk, way, defines).await?;
    }
    let numbers = ["(todo:1 :todo/rank* 3)", "(todo:3 :todo/rank* 5)"];
    let texts = ["(todo:2 :todo/rank* \"L\")", "(todo:3 :todo/rank* \"M\")"];
    let both = [texts[0], texts[1], numbers[0], numbers[1]];
    let one = |rows: &[&str]| -> Vec<String> {
        rows.iter().map(|row| row.replace("rank*", "one")).collect()
    };
    let card = "(todo:1 :todo/card {:v 3})";
    let label = "(todo:2 :todo/card {:v \"L\"})";
    for (read, wanted) in [
        (
            "(?t :todo/card {:v ?x})",
            vec![card.to_string(), label.into()],
        ),
        ("(?t :todo/card {:v (integer ?x)})", vec![card.into()]),
        ("(?t :todo/card {:v (text ?x)})", vec![label.into()]),
        ("(?t :todo/card {:v ?x}) (?x > 2)", vec![card.into()]),
        (
            "(?t :todo/card {:v ?x}) (?t :todo/label ?x)",
            vec![label.into()],
        ),
        ("(?t :todo/card {:v \"L\"})", vec![label.into()]),
        ("(?t :todo/rank* ?x)", both.map(String::from).to_vec()),
        (
            "(?t :todo/rank* (integer ?x))",
            numbers.map(String::from).to_vec(),
        ),
        (
            "(?t :todo/rank* (text ?x))",
            texts.map(String::from).to_vec(),
        ),
        (
            "(?t :todo/rank* ?x) (?x > 2)",
            numbers.map(String::from).to_vec(),
        ),
        (
            "(?t :todo/rank* ?x) (?t :todo/label ?x)",
            texts.map(String::from).to_vec(),
        ),
        ("(?t :todo/one (integer ?x))", one(&numbers)),
        ("(?t :todo/one (text ?x))", one(&texts)),
        ("(?t :todo/one ?x) (?x > 2)", one(&numbers)),
        ("(?t :todo/one ?x) (?t :todo/label ?x)", one(&texts)),
        ("(?t :todo/one 5)", one(&numbers[1..])),
        ("(?t :todo/one \"M\")", one(&texts[1..])),
    ] {
        let mut wanted = wanted;
        wanted.sort();
        let rows = desk
            .submit(&format!("{POINTS} (select {read})"))
            .await
            .map_err(|error| anyhow!("{read}: {error}"))?;
        assert_eq!(rows, wanted, "{read}, way {way}, turned {turned}");
    }
    let any = desk.submit("(select (?t :todo/one ?x))").await?;
    assert_eq!(any.len(), 3, "one value a subject: {any:?}");
    Ok(())
}

/// A rule that reads two concepts of one name is one rule, and answers both,
/// in every order of the three, in one document, in three and after a pull;
/// and it is that rule with one of them alone there. In three documents a
/// rule that reads a name nothing has defined yet is refused.
async fn one_reader<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let number = "(concept (?x :k/p* {:m ?v}) (?x :todo/points ?v))";
    let text = "(concept (?x :k/p* {:m ?v}) (?x :todo/label ?v))";
    let reader = "(concept (?x :k/q* ?v) (?x :k/p* {:m ?v}))";
    for refused in [reader, "(select (?x :k/p* {:m ?v}))"] {
        assert!(matches!(desk.refused(refused).await?, Error::Undeclared(_)));
    }
    let mut whole = Vec::new();
    for order in [
        [number, text, reader],
        [number, reader, text],
        [text, number, reader],
        [text, reader, number],
        [reader, number, text],
        [reader, text, number],
    ] {
        let mut made = made(&desk, &format!("{POINTS} {}", order.join(" "))).await?;
        made.sort_by_key(ToString::to_string);
        assert_eq!(made.len(), 3);
        whole.push(made);
    }
    assert!(whole.iter().all(|made| made == &whole[0]), "{whole:?}");
    desk.submit(&format!(
        "{POINTS} (assert (x:1 :todo/points 3)) (assert (x:1 :todo/label \"L\"))"
    ))
    .await?;
    defined(&desk, 1, [number, number]).await?;
    let alone = made(&desk, reader).await?;
    assert_eq!(alone.len(), 1);
    assert!(whole[0].contains(&alone[0]));
    desk.submit(reader).await?;
    defined(&desk, 2, [text, text]).await?;
    assert_eq!(made(&desk, reader).await?, alone);
    assert_eq!(
        desk.submit("(select (?x :k/q* ?v))").await?,
        ["(x:1 :k/q* \"L\")", "(x:1 :k/q* 3)"]
    );
    Ok(())
}

on_both!(
    one_reader,
    it_makes_one_reader_of_concepts_of_two_types_on_a_volatile_branch,
    it_makes_one_reader_of_concepts_of_two_types_on_a_filesystem_branch
);

#[dialog_common::test]
async fn it_keeps_concepts_of_two_types_apart_on_a_volatile_branch() -> Result<()> {
    for way in 0..3 {
        for turned in [false, true] {
            let (operator, branch) = volatile().await?;
            let (branch, operator) = (&branch, &operator);
            two_types(Desk { branch, operator }, way, turned).await?;
        }
    }
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_concepts_of_two_types_apart_on_a_filesystem_branch() -> Result<()> {
    for way in 0..3 {
        for turned in [false, true] {
            let root = tempfile::tempdir()?;
            let (operator, branch) = filesystem::branch(root.path()).await?;
            let (branch, operator) = (&branch, &operator);
            two_types(Desk { branch, operator }, way, turned).await?;
        }
    }
    Ok(())
}
