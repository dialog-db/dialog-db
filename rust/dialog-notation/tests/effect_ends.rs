//! An effect has to end the matches it acts on. Once a commit has settled,
//! no match an effect acted on in it may still hold with the same values.
//! Where one does, the commit that installs the effect is refused, and an
//! effect that was there before is set aside for that match and reported: the
//! commit lands without what it wrote for it.
//!
//! An effect ends a match by retracting what it read, or by writing what its
//! `unless` looks for. A command ends its own, as it is gone with the commit.
//! So an effect fires where its guard is lifted, too: that is a match that
//! holds and was not acted on.
//!
//! Each runs on the volatile and the filesystem providers.

use anyhow::Result;
use dialog_notation::ApplyError;
use dialog_notation::apply::Writer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_repository::{CommitError, Download};
use std::collections::BTreeSet;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

type Repository = dialog_repository::Repository<dialog_credentials::Credential>;

const CLAIMS: &str = r#"(concept :g/title :the app.g/title :as text)
(concept :g/aisle :the app.g/aisle :as text)
(concept :g/shelf :the app.g/shelf :as text)
(concept :g/inbox :the app.g/inbox :as text)
(concept :g/queue :the app.g/queue :as text)
(concept :g/count :the app.g/count :as integer)
(concept :g/bought :the app.g/bought :as boolean)
(concept :g/ready :the app.g/ready :as text)
(concept :g/note :the app.g/note :as text)
(concept :g/other :the app.g/other :as text)
(concept :g/next :the app.g/next :as entity)
(concept :g/add :the app.g/add :as {:item entity :title text})
(concept :g/ask :the app.g/ask :as {:item entity :title text})
(concept :g/asked :the app.g/asked :as text)
(concept :g/me :the app.g/me :as text)
(concept :g/owner :the app.g/owner :as text)
(concept :rule/aside :the dialog.rule/set-aside :as text)"#;

/// Files an item that has no aisle.
const FILES: &str = r#"(rule (?i :g/title _) (unless (?i :g/aisle _))
    (assert (?i :g/aisle "unsorted")))"#;

/// The same, with nothing that says when it is done.
const ALWAYS: &str = r#"(rule (?i :g/title _) (assert (?i :g/aisle "unsorted")))"#;

async fn replica<S: PeerSpace + 'static>(
    operator: &Peer<S, Session>,
    repository: &Repository,
    rules: &str,
) -> Result<Notebook<Peer<S, Session>>>
where
    Peer<S, Session>: Writer,
{
    let name = dialog_peer::helpers::unique_name("branch");
    let branch = repository.branch(name).open().perform(operator).await?;
    let mut replica = Notebook::on(operator.clone(), branch)?;
    replica.submit(&format!("{CLAIMS}\n{rules}")).await?;
    Ok(replica)
}

/// Pull `from` into `into`, and commit there what fires what arrived.
async fn pull<S: PeerSpace + 'static>(
    into: &mut Notebook<Peer<S, Session>>,
    from: &Notebook<Peer<S, Session>>,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let upstream = into.branch.set_upstream(&from.branch);
    upstream.perform(&into.operator).await?;
    let pull = into.branch.pull(Download::MinimalRanges);
    pull.perform(&into.operator).await?;
    into.submit(r#"(assert (x:1 :g/other "next"))"#).await?;
    into.submit(r#"(retract (x:1 :g/other "next"))"#).await?;
    Ok(())
}

async fn rows<E: Writer>(replica: &mut Notebook<E>, select: &str) -> Result<Vec<String>> {
    Ok(replica.submit(select).await?.0)
}

/// Why each effect set aside here was.
async fn aside<E: Writer>(replica: &mut Notebook<E>) -> Result<Vec<String>> {
    rows(replica, "(select (?r :rule/aside* ?why :in :session))").await
}

/// Two replicas that both hold `rules`, and have read one another.
async fn two<S: PeerSpace + 'static>(
    operator: &Peer<S, Session>,
    repository: &Repository,
    rules: &str,
) -> Result<[Notebook<Peer<S, Session>>; 2]>
where
    Peer<S, Session>: Writer,
{
    let theirs = replica(operator, repository, rules).await?;
    let mut ours = replica(operator, repository, "").await?;
    pull(&mut ours, &theirs).await?;
    Ok([theirs, ours])
}

/// Whether `done` was refused for an effect whose match still holds.
fn is_held<T>(done: Result<T>) -> bool {
    let error = done.err();
    matches!(
        error.as_ref().and_then(|error| error.downcast_ref()),
        Some(dialog_notation::Error::Unending(facts)) if facts.contains(":g/")
    )
}

/// An effect that never ends its match. Installed over a fact that meets it,
/// it is refused and nothing is written, also where its write changes
/// nothing. Stored before, it is set aside when a fact comes: the commit
/// lands, what the effect wrote does not, and another effect writes.
async fn refuses_one_that_never_ends<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    for held in ["", r#"(assert (i:milk :g/aisle "unsorted"))"#] {
        let mut desk = replica(&operator, &repository, held).await?;
        desk.submit(r#"(assert (i:milk :g/title "Milk"))"#).await?;
        let revision = desk.branch.revision();
        assert!(is_held(desk.submit(ALWAYS).await), "{held}");
        assert_eq!(desk.branch.revision(), revision, "{held}");
    }

    let beside = r#"(rule (?i :g/title ?t) (unless (?i :g/note _)) (assert (?i :g/note ?t)))"#;
    let mut desk = replica(&operator, &repository, &format!("{ALWAYS}\n{beside}")).await?;
    desk.submit(r#"(assert (i:milk :g/title "Milk"))"#).await?;
    assert_eq!(
        rows(&mut desk, "(select (i:milk :g/title ?t))")
            .await?
            .len(),
        1
    );
    assert_eq!(
        rows(&mut desk, "(select (i:milk :g/note ?t))").await?.len(),
        1
    );
    assert!(
        rows(&mut desk, "(select (i:milk :g/aisle ?a))")
            .await?
            .is_empty()
    );
    let why = aside(&mut desk).await?;
    let [why] = why.as_slice() else {
        anyhow::bail!("one is set aside: {why:?}");
    };
    for said in ["(i:milk app.g/title", "holds as before", "unless"] {
        assert!(why.contains(said), "{said}: {why}");
    }
    Ok(())
}

/// One match without an end stops no other. An effect moves what is in the
/// inbox, and a rule keeps one text there, as a peer's may: that one is not
/// moved and is reported, and the one beside it is. Another replica that
/// pulls the two does the same.
async fn stops_nothing_beside_what_has_no_end<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let rules = r#"(rule (?m :g/inbox ?text) (assert (?m :g/queue ?text)) (retract (?m :g/inbox ?text)))
        (rule (deduce (?m :g/inbox ?text)) (?m :g/note ?text))"#;
    let queued = "(select (?m :g/queue ?text))";
    let mut desk = replica(&operator, &repository, rules).await?;
    desk.submit(r#"(assert (m:b :g/note "b")) (assert (m:a :g/inbox "a"))"#)
        .await?;
    assert_eq!(rows(&mut desk, queued).await?, [r#"(m:a :g/queue "a")"#]);
    assert_eq!(
        rows(&mut desk, "(select (?m :g/inbox ?text))").await?,
        [r#"(m:b :g/inbox "b")"#]
    );
    let why = aside(&mut desk).await?;
    assert_eq!(why.len(), 1, "{why:?}");
    assert!(why[0].contains("(m:b app.g/inbox"), "{why:?}");
    // It moves once nothing keeps it there but a fact.
    desk.submit(r#"(retract (m:b :g/note "b")) (assert (m:b :g/inbox "b"))"#)
        .await?;
    assert_eq!(rows(&mut desk, queued).await?.len(), 2);

    let [mut theirs, mut ours] = two(&operator, &repository, rules).await?;
    theirs.submit(r#"(assert (m:b :g/note "b"))"#).await?;
    ours.submit(r#"(assert (m:a :g/title "a"))"#).await?;
    pull(&mut ours, &theirs).await?;
    ours.submit(r#"(assert (m:a :g/inbox "a"))"#).await?;
    assert_eq!(rows(&mut ours, queued).await?, [r#"(m:a :g/queue "a")"#]);
    Ok(())
}

/// Leaving a match out can keep the next from ending: each item of a chain
/// readies the one after it, and nothing readies the first. A chain of a few is
/// left out one after the other. One longer than the rounds go on for sets the
/// effect aside whole, and says so, and the commit lands.
async fn leaves_out_a_chain<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let rules = r#"(rule (?i :g/next ?after) (unless (?i :g/ready "yes"))
        (assert (?after :g/ready "yes")))"#;
    for (length, whole) in [(4, false), (24, true)] {
        let mut desk = replica(&operator, &repository, rules).await?;
        let chain: Vec<String> = (0..length)
            .map(|at| format!("(assert (i:{at} :g/next i:{}))", at + 1))
            .collect();
        desk.submit(&chain.join(" ")).await?;
        let linked = rows(&mut desk, "(select (?i :g/next ?after))").await?;
        assert_eq!(linked.len(), length, "the commit lands");
        let ready = rows(&mut desk, "(select (?i :g/ready ?ready))").await?;
        assert!(ready.is_empty(), "{length}: {ready:?}");
        let why = aside(&mut desk).await?;
        assert_eq!(why.len(), 1, "{length}: {why:?}");
        assert_eq!(why[0].contains("16 times over"), whole, "{why:?}");
    }
    Ok(())
}

/// A record a rule writes is named first and guarded by that name.
async fn guards_a_record_by_its_name<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let rules = r#"(concept :g/card :the app.g/card :as {:name text})
        (rule (?i :g/title _) (?card = {:name "B"}) (unless (?i :g/card ?card))
          (assert (?i :g/card ?card)))"#;
    let mut desk = replica(&operator, &repository, rules).await?;
    desk.submit(r#"(assert (i:1 :g/title "milk"))"#).await?;
    let cards = rows(&mut desk, "(select (?i :g/card ?card))").await?;
    assert_eq!(cards, [r#"(i:1 :g/card {:name "B"})"#]);
    assert!(aside(&mut desk).await?.is_empty());
    Ok(())
}

/// A match that names no entity holds as long as any entity meets it: the one
/// it was read of may be gone.
async fn holds_by_another_entity<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let copies = "(rule (_ :g/inbox ?text) (assert (x:1 :g/note ?text)))";
    let takes = "(rule (?m :g/inbox ?text) (?m :g/title _) (retract (?m :g/inbox ?text)))";
    let mut desk = replica(&operator, &repository, takes).await?;
    desk.submit(r#"(assert (m:b :g/inbox "hi"))"#).await?;
    let installed = desk
        .submit(&format!(
            r#"{copies} (assert (m:a :g/inbox "hi")) (assert (m:a :g/title "a"))"#
        ))
        .await;
    assert!(is_held(installed));
    desk.submit(r#"(retract (m:b :g/inbox "hi"))"#).await?;
    desk.submit(&format!(
        r#"{copies} (assert (m:a :g/inbox "hi")) (assert (m:a :g/title "a"))"#
    ))
    .await?;
    assert_eq!(
        rows(&mut desk, "(select (x:1 :g/note ?text))").await?.len(),
        1
    );
    assert!(aside(&mut desk).await?.is_empty());
    Ok(())
}

/// The ways to end a match: take what was read, guard what is written, or let
/// another effect take it a round later. None is set aside.
async fn takes_every_way_to_end<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let moves =
        r#"(rule (?m :g/inbox ?text) (assert (?m :g/queue ?text)) (retract (?m :g/inbox ?text)))"#;
    let steps = r#"(rule (?m :g/inbox ?text) (assert (?m :g/note ?text)))
        (rule (?m :g/note ?text) (assert (?m :g/queue ?text)) (retract (?m :g/note ?text)) (retract (?m :g/inbox ?text)))"#;
    let guards =
        r#"(rule (?m :g/inbox ?text) (unless (?m :g/queue ?text)) (assert (?m :g/queue ?text)))"#;
    let twice = r#"(rule (?m :g/inbox* ?text) (unless (?m :g/queue _)) (assert (?m :g/queue ?text)) (retract (?m :g/inbox ?text)))"#;
    for (rules, left) in [(moves, 0), (steps, 0), (guards, 1), (twice, 0)] {
        let mut desk = replica(&operator, &repository, rules).await?;
        for text in ["a", "b"] {
            desk.submit(&format!("(assert (m:{text} :g/inbox \"{text}\"))"))
                .await?;
            let queued = rows(&mut desk, &format!("(select (m:{text} :g/queue ?t))")).await?;
            assert_eq!(queued.len(), 1, "{rules}");
            let inbox = rows(&mut desk, &format!("(select (m:{text} :g/inbox ?t))")).await?;
            assert_eq!(inbox.len(), left, "{rules}");
        }
        assert!(aside(&mut desk).await?.is_empty(), "{rules}");
        // The same over what is there already.
        let mut desk = replica(&operator, &repository, "").await?;
        desk.submit(r#"(assert (m:a :g/inbox "a"))"#).await?;
        desk.submit(rules).await?;
        assert_eq!(
            rows(&mut desk, "(select (m:a :g/queue ?t))").await?.len(),
            1
        );
    }

    // A move without the retraction: the example of the message queue.
    let mut desk = replica(&operator, &repository, r#"(assert (m:a :g/inbox "a"))"#).await?;
    let copies = "(rule (?m :g/inbox ?text) (assert (?m :g/queue ?text)))";
    assert!(is_held(desk.submit(copies).await));
    Ok(())
}

/// A command ends its match by itself, whatever the effect writes, and also
/// one an effect sends.
async fn lets_a_command_pass<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let rules = r#"(rule (_ :g/add! {:item ?i :title ?t}) (assert (?i :g/title ?t)))
        (rule (_ :g/add! {:item ?i}) (?i :g/count ?n) ({:of ?n :with 1} math-sum ?m) (assert (?i :g/count ?m)))"#;
    let mut desk = replica(&operator, &repository, rules).await?;
    desk.submit("(assert (i:milk :g/count 0))").await?;
    for count in 1..=2 {
        desk.submit(r#"(:g/add! {:item i:milk :title "Milk"})"#)
            .await?;
        let counted = rows(&mut desk, "(select (i:milk :g/count ?n))").await?;
        assert_eq!(counted, [format!("(i:milk :g/count {count})")]);
    }
    assert!(aside(&mut desk).await?.is_empty());
    Ok(())
}

/// A guard that names any value lets what a person writes stand; the effect
/// writes again when nothing is there. One that names a value puts it back.
/// A fact said again writes nothing.
async fn fires_when_its_guard_is_lifted<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    const AISLE: &str = "(select (i:milk :g/aisle ?a))";
    let unsorted = ["(i:milk :g/aisle \"unsorted\")"];
    let mut desk = replica(&operator, &repository, FILES).await?;
    desk.submit(r#"(assert (i:milk :g/title "Milk"))"#).await?;
    assert_eq!(rows(&mut desk, AISLE).await?, unsorted);
    desk.submit(r#"(assert (i:milk :g/aisle "3"))"#).await?;
    desk.submit(r#"(assert (i:milk :g/title "Whole milk"))"#)
        .await?;
    assert_eq!(rows(&mut desk, AISLE).await?, ["(i:milk :g/aisle \"3\")"]);
    desk.submit(r#"(retract (i:milk :g/aisle "3"))"#).await?;
    assert_eq!(rows(&mut desk, AISLE).await?, unsorted);

    let back = r#"(rule (?i :g/shelf ?a) (unless (?i :g/aisle ?a)) (assert (?i :g/aisle ?a)))"#;
    let mut desk = replica(&operator, &repository, back).await?;
    desk.submit(r#"(assert (i:milk :g/shelf "7"))"#).await?;
    for write in [
        r#"(assert (i:milk :g/aisle "3"))"#,
        r#"(retract (i:milk :g/aisle "7"))"#,
        r#"(assert (i:milk :g/shelf "7"))"#,
    ] {
        desk.submit(write).await?;
        let read = rows(&mut desk, AISLE).await?;
        assert_eq!(read, ["(i:milk :g/aisle \"7\")"], "{write}");
    }
    assert!(aside(&mut desk).await?.is_empty());

    // A guard over what a rule concludes, and one said of another entity.
    let derived = r#"(rule (deduce (?i :g/ready ?t)) (?i :g/note ?t))
        (rule (?i :g/title _) (unless (?i :g/ready _)) (assert (?i :g/note "new")))"#;
    let mut desk = replica(&operator, &repository, derived).await?;
    desk.submit(r#"(assert (i:milk :g/title "Milk"))"#).await?;
    desk.submit(r#"(assert (i:milk :g/note "old"))"#).await?;
    assert_eq!(
        rows(&mut desk, "(select (i:milk :g/ready ?t))").await?,
        ["(i:milk :g/ready \"old\")"]
    );
    desk.submit(r#"(retract (i:milk :g/note "old"))"#).await?;
    assert_eq!(
        rows(&mut desk, "(select (i:milk :g/ready ?t))").await?,
        ["(i:milk :g/ready \"new\")"]
    );

    let elsewhere = r#"(rule (?i :g/title ?t) (unless (_ :g/inbox ?t)) (unless (?i :g/bought true)) (assert (?i :g/bought true)))"#;
    let mut desk = replica(&operator, &repository, elsewhere).await?;
    desk.submit(r#"(assert (m:1 :g/inbox "Milk")) (assert (i:milk :g/title "Milk"))"#)
        .await?;
    assert!(
        rows(&mut desk, "(select (i:milk :g/bought ?b))")
            .await?
            .is_empty()
    );
    desk.submit(r#"(retract (m:1 :g/inbox "Milk"))"#).await?;
    assert_eq!(
        rows(&mut desk, "(select (i:milk :g/bought ?b))")
            .await?
            .len(),
        1
    );
    Ok(())
}

/// Two effects that lift each other's guard. Each ends its own matches, and
/// nothing says that a title will come, so they are accepted where no fact
/// meets them. Over one that does, the commit that installs them is refused,
/// and so is one of them that comes to meet the other. Where a fact comes
/// later, the commit lands: one is set aside and reported, the same one
/// whatever the value was, and the other writes.
async fn sets_aside_one_that_lifts_the_others_guard<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    const AISLE: &str = "(select (i:milk :g/aisle ?a))";
    let puts = |aisle: &str| {
        format!(
            "(rule (?i :g/title _) (unless (?i :g/aisle \"{aisle}\")) \
             (assert (?i :g/aisle \"{aisle}\")))"
        )
    };
    let (three, seven) = (puts("3"), puts("7"));
    let title = r#"(assert (i:milk :g/title "Milk"))"#;
    let turns = |done: Result<_>| {
        let error = done.err();
        matches!(
            error.as_ref().and_then(|error| error.downcast_ref()),
            Some(ApplyError::Commit(CommitError::InductionDivergence(_)))
        )
    };

    let mut settled = BTreeSet::new();
    for rules in [format!("{three}\n{seven}"), format!("{seven}\n{three}")] {
        for before in [
            "",
            r#"(assert (i:milk :g/aisle "3"))"#,
            r#"(assert (i:milk :g/aisle "7"))"#,
        ] {
            let mut desk = replica(&operator, &repository, &rules).await?;
            if !before.is_empty() {
                desk.submit(before).await?;
            }
            desk.submit(title).await?;
            assert_eq!(aside(&mut desk).await?.len(), 1, "{before}");
            settled.insert(rows(&mut desk, AISLE).await?);
        }

        let mut desk = replica(&operator, &repository, "").await?;
        desk.submit(title).await?;
        assert!(turns(desk.submit(&rules).await));
        assert!(rows(&mut desk, AISLE).await?.is_empty());
        desk.submit(&three).await?;
        assert!(turns(desk.submit(&seven).await));
        assert_eq!(rows(&mut desk, AISLE).await?, ["(i:milk :g/aisle \"3\")"]);
        assert!(aside(&mut desk).await?.is_empty());
    }
    assert_eq!(settled.len(), 1, "{settled:?}");
    Ok(())
}

/// An optional read is part of a match: the effect fires on a change of it,
/// and has to end that match as any other.
async fn fires_on_an_optional_read<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let rules = r#"(rule (?i :g/title ?t) (?i :g/shelf (option ?s)) ({:source ?s :fallback "none"} coalesce ?a)
        (unless (?i :g/note ?a)) (assert (?i :g/note ?a)))"#;
    let mut desk = replica(&operator, &repository, rules).await?;
    let steps = [
        (r#"(assert (i:milk :g/title "Milk"))"#, "none"),
        (r#"(assert (i:milk :g/shelf "3"))"#, "3"),
        (r#"(assert (i:milk :g/shelf "4"))"#, "4"),
        (r#"(retract (i:milk :g/shelf "4"))"#, "none"),
    ];
    for (write, note) in steps {
        desk.submit(write).await?;
        let read = rows(&mut desk, "(select (i:milk :g/note ?a))").await?;
        assert_eq!(read, [format!("(i:milk :g/note \"{note}\")")], "{write}");
    }
    assert!(aside(&mut desk).await?.is_empty());
    Ok(())
}

/// A match a rule holds, and a count, end as a stored one does.
async fn ends_what_a_rule_holds<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let rule = "(rule (deduce (?i :g/ready ?t)) (?i :g/title ?t) (?i :g/shelf _))";
    let ends = "(rule (?i :g/ready ?t) (assert (?i :g/note ?t)) (retract (?i :g/title ?t)))";
    let holds = "(rule (?i :g/ready ?t) (assert (?i :g/note ?t)))";
    let facts = r#"(assert (i:milk :g/title "Milk")) (assert (i:milk :g/shelf "3"))"#;
    let mut desk = replica(&operator, &repository, &format!("{rule} {ends}")).await?;
    desk.submit(facts).await?;
    assert_eq!(
        rows(&mut desk, "(select (i:milk :g/note ?t))").await?.len(),
        1
    );
    assert!(aside(&mut desk).await?.is_empty());
    let mut desk = replica(&operator, &repository, &format!("{rule} {holds}")).await?;
    desk.submit(facts).await?;
    assert!(
        rows(&mut desk, "(select (i:milk :g/note ?t))")
            .await?
            .is_empty()
    );
    assert_eq!(aside(&mut desk).await?.len(), 1);
    Ok(())
}

/// Over a sync: a match two replicas complete between them fires once it is
/// whole, an edit stands on both, an unguarded effect a peer wrote is set
/// aside and the pull lands, and replicas that hold the same make no new
/// version by turns.
async fn ends_over_a_sync<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    const AISLE: &str = "(select (i:milk :g/aisle* ?a))";
    let both = r#"(rule (?i :g/title _) (?i :g/shelf _) (unless (?i :g/aisle _)) (assert (?i :g/aisle "unsorted")))"#;
    let [mut theirs, mut ours] = two(&operator, &repository, both).await?;
    theirs
        .submit(r#"(assert (i:milk :g/title "Milk"))"#)
        .await?;
    ours.submit(r#"(assert (i:milk :g/shelf "3"))"#).await?;
    pull(&mut ours, &theirs).await?;
    assert_eq!(rows(&mut ours, AISLE).await?.len(), 1);
    ours.submit(r#"(assert (i:milk :g/aisle "7"))"#).await?;
    for _ in 0..2 {
        pull(&mut theirs, &ours).await?;
        pull(&mut ours, &theirs).await?;
    }
    for desk in [&mut theirs, &mut ours] {
        assert_eq!(rows(desk, AISLE).await?, ["(i:milk :g/aisle* \"7\")"]);
        assert!(aside(desk).await?.is_empty());
    }

    let [mut theirs, mut ours] = two(&operator, &repository, ALWAYS).await?;
    theirs
        .submit(r#"(assert (i:milk :g/title "Milk"))"#)
        .await?;
    pull(&mut ours, &theirs).await?;
    assert_eq!(
        rows(&mut ours, "(select (i:milk :g/title ?t))")
            .await?
            .len(),
        1
    );
    assert!(rows(&mut ours, AISLE).await?.is_empty());
    ours.submit(r#"(assert (i:milk :g/note "works"))"#).await?;
    Ok(())
}

/// An effect asks the outside world by a command, and keeps in this session
/// that it asked: it asks once, not again as other facts come, and the answer
/// is written by the command that brings it.
async fn asks_once<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    // The command is heard by an effect that counts what it hears.
    let hears = "(rule (_ :g/ask! {:item ?i}) (?i :g/count ?n) ({:of ?n :with 1} math-sum ?m) (assert (?i :g/count ?m)))";
    let asks =
        "(rule (?i :g/title ?t) (unless (?i :g/note _)) (unless (?i :g/asked ?t :in :session))
        (assert (:g/ask! {:item ?i :title ?t})) (assert (?i :g/asked ?t :in :session)))";
    let [mut theirs, mut ours] = two(&operator, &repository, &format!("{hears} {asks}")).await?;
    let count = "(select (i:milk :g/count ?n))";
    theirs
        .submit(r#"(assert (i:milk :g/count 0)) (assert (i:milk :g/title "Milk"))"#)
        .await?;
    assert_eq!(rows(&mut theirs, count).await?, ["(i:milk :g/count 1)"]);
    theirs
        .submit(r#"(assert (i:milk :g/title "Milk"))"#)
        .await?;
    theirs.submit(r#"(assert (i:milk :g/shelf "3"))"#).await?;
    assert_eq!(rows(&mut theirs, count).await?, ["(i:milk :g/count 1)"]);
    pull(&mut ours, &theirs).await?;
    assert_eq!(
        rows(&mut ours, count).await?,
        ["(i:milk :g/count 2)"],
        "each asks"
    );
    ours.submit(r#"(assert (i:milk :g/note "answered"))"#)
        .await?;
    pull(&mut theirs, &ours).await?;
    assert_eq!(rows(&mut theirs, count).await?, ["(i:milk :g/count 2)"]);
    for desk in [&mut theirs, &mut ours] {
        assert!(aside(desk).await?.is_empty());
    }
    Ok(())
}

/// An effect stored with fewer relations than it reads fires on those alone,
/// also where its guard is lifted.
async fn stays_with_the_relations_it_names<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let rules = r#"(induce {:on :g/title
        :when #{(?i :g/title _) (?i :g/shelf _) (unless (?i :g/aisle _))}
        :assert #{(?i :g/aisle "unsorted")}})"#;
    let mut desk = replica(&operator, &repository, rules).await?;
    desk.submit(r#"(assert (i:milk :g/title "Milk"))"#).await?;
    desk.submit(r#"(assert (i:milk :g/shelf "3"))"#).await?;
    desk.submit(r#"(assert (i:milk :g/aisle "3"))"#).await?;
    desk.submit(r#"(retract (i:milk :g/aisle "3"))"#).await?;
    let aisle = "(select (i:milk :g/aisle ?a))";
    assert!(rows(&mut desk, aisle).await?.is_empty());
    desk.submit(r#"(assert (i:milk :g/title "Milk"))"#).await?;
    assert_eq!(rows(&mut desk, aisle).await?.len(), 1);
    Ok(())
}

/// What an effect writes comes from a value that does not sync, so two
/// replicas write different ones. Guarded by any owner, both keep the one that
/// won as they met, and no sync after that writes a version.
async fn agrees_on_what_a_device_says<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let owns = "(rule (?i :g/title _) (x:here :g/me ?me :in :session) (unless (?i :g/owner _))
        (assert (?i :g/owner ?me)))";
    let owner = "(select (i:milk :g/owner* ?me))";
    for apart in [true, false] {
        let mut both = two(&operator, &repository, owns).await?;
        for (desk, me) in both.iter_mut().zip(["one", "two"]) {
            desk.submit(&format!(r#"(assert (x:here :g/me "{me}" :in :session))"#))
                .await?;
        }
        let [theirs, ours] = &mut both;
        theirs
            .submit(r#"(assert (i:milk :g/title "Milk"))"#)
            .await?;
        if apart {
            ours.submit(r#"(assert (i:milk :g/title "Milk"))"#).await?;
        }
        let mut read = Vec::new();
        for _ in 0..4 {
            pull(ours, theirs).await?;
            pull(theirs, ours).await?;
            read.push([rows(ours, owner).await?, rows(theirs, owner).await?]);
        }
        let last = &read[3];
        assert_eq!(last[0], last[1], "apart {apart}");
        assert_eq!(&read[1], last, "apart {apart}: it settles");
        if !apart {
            assert_eq!(last[0], ["(i:milk :g/owner* \"one\")"]);
        }
        for desk in [theirs, ours] {
            assert!(aside(desk).await?.is_empty());
        }
    }
    Ok(())
}

/// What a session keeps does not outlive it. An effect that notes there that
/// it asked does not ask by itself once the branch is opened again, but does
/// when what it reads is written again.
async fn asks_again_once_opened_again<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let rules =
        "(rule (_ :g/ask! {:item ?i}) (?i :g/count ?n) ({:of ?n :with 1} math-sum ?m) (assert (?i :g/count ?m)))
        (rule (?i :g/title ?t) (unless (?i :g/asked ?t :in :session))
        (assert (:g/ask! {:item ?i :title ?t})) (assert (?i :g/asked ?t :in :session)))";
    let name = dialog_peer::helpers::unique_name("branch");
    let open = || repository.branch(name.clone()).open().perform(&operator);
    let count = "(select (i:milk :g/count ?n))";
    let mut desk = Notebook::on(operator.clone(), open().await?)?;
    desk.submit(&format!("{CLAIMS}\n{rules}")).await?;
    let title = r#"(assert (i:milk :g/title "Milk"))"#;
    desk.submit(&format!("(assert (i:milk :g/count 0)) {title}"))
        .await?;
    desk.submit(title).await?;
    assert_eq!(rows(&mut desk, count).await?, ["(i:milk :g/count 1)"]);

    let mut desk = Notebook::on(operator.clone(), open().await?)?;
    desk.submit(CLAIMS).await?;
    desk.submit(r#"(assert (i:milk :g/shelf "3"))"#).await?;
    assert_eq!(rows(&mut desk, count).await?, ["(i:milk :g/count 1)"]);
    desk.submit(title).await?;
    assert_eq!(rows(&mut desk, count).await?, ["(i:milk :g/count 2)"]);
    Ok(())
}

/// A path that arrives whole and is longer than a run follows. The rule that
/// goes on along it is set aside, and the commit lands with the direct links
/// alone. So a query says that the rest is missing, and of which rule, also
/// after a commit that has nothing to do with it. One link less, and every
/// pair is written and nothing is said.
async fn says_of_a_path_that_it_is_cut<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let claims = "(concept :p/link :the app.p/link :as entity)
        (concept :p/reach :the app.p/reach :as entity)";
    let direct = "(rule (?a :p/link* ?b) (unless (?a :p/reach* ?b)) (assert (?a :p/reach* ?b)))";
    let along = "(rule (?a :p/reach* ?b) (?b :p/link* ?c) (unless (?a :p/reach* ?c))
        (assert (?a :p/reach* ?c)))";
    let path = |links: usize| {
        let link = |at: usize| format!("(assert (p:{at} :p/link* p:{}))", at + 1);
        (0..links).map(link).collect::<String>()
    };
    let reach = "(select (?a :p/reach* ?b))";

    let mut desk = replica(&operator, &repository, claims).await?;
    desk.submit(&format!("{direct} {along}")).await?;
    desk.submit(&path(15)).await?;
    assert_eq!(rows(&mut desk, reach).await?.len(), 120);
    assert_eq!(aside(&mut desk).await?, Vec::<String>::new());

    let mut desk = replica(&operator, &repository, claims).await?;
    let checked = desk.check(along);
    let cut = checked.steps().iter().find_map(|step| match step {
        dialog_notation::Step::Induce(rule) => Some(rule.this()),
        _ => None,
    });
    let Some(cut) = cut else {
        anyhow::bail!("one effect: {checked:?}");
    };
    desk.submit(&format!("{direct} {along}")).await?;
    desk.submit(&path(16)).await?;
    for next in [None, Some(r#"(assert (x:1 :g/other "next"))"#)] {
        if let Some(next) = next {
            desk.submit(next).await?;
        }
        assert_eq!(rows(&mut desk, reach).await?.len(), 16, "{next:?}");
        let why = aside(&mut desk).await?;
        let [why] = why.as_slice() else {
            anyhow::bail!("one is set aside, after {next:?}: {why:?}");
        };
        for said in [cut.to_string().as_str(), "did not settle"] {
            assert!(why.contains(said), "{said}: {why}");
        }
    }
    Ok(())
}

async fn volatile() -> Result<(
    Peer<dialog_storage::provider::storage::VolatileSpace, Session>,
    Repository,
)> {
    let (operator, profile) = dialog_peer::helpers::test_session_with_peer().await;
    let repository = dialog_peer::helpers::test_repo(&operator, &profile).await;
    Ok((operator, repository))
}

/// Each scenario as two tests: on the volatile provider, and on the
/// filesystem one. The second is native only: in the browser a branch is
/// kept in IndexedDB and OPFS, and the web run of the first pins the same
/// scenario there.
macro_rules! on_both_providers {
    ($($scenario:ident: $volatile:ident, $filesystem:ident;)*) => {$(
        #[dialog_common::test]
        async fn $volatile() -> Result<()> {
            let (operator, repository) = volatile().await?;
            $scenario(operator, repository).await
        }

        #[cfg(not(target_arch = "wasm32"))]
        #[dialog_common::test]
        async fn $filesystem() -> Result<()> {
            let root = tempfile::tempdir()?;
            let (operator, repository) = filesystem::repository(root.path()).await?;
            $scenario(operator, repository).await
        }
    )*};
}

on_both_providers! {
    refuses_one_that_never_ends:
        it_refuses_one_that_never_ends_on_a_volatile_branch,
        it_refuses_one_that_never_ends_on_a_filesystem_branch;
    stops_nothing_beside_what_has_no_end:
        it_stops_nothing_beside_what_has_no_end_on_a_volatile_branch,
        it_stops_nothing_beside_what_has_no_end_on_a_filesystem_branch;
    leaves_out_a_chain:
        it_leaves_out_a_chain_on_a_volatile_branch,
        it_leaves_out_a_chain_on_a_filesystem_branch;
    guards_a_record_by_its_name:
        it_guards_a_record_by_its_name_on_a_volatile_branch,
        it_guards_a_record_by_its_name_on_a_filesystem_branch;
    holds_by_another_entity:
        it_holds_by_another_entity_on_a_volatile_branch,
        it_holds_by_another_entity_on_a_filesystem_branch;
    takes_every_way_to_end:
        it_takes_every_way_to_end_on_a_volatile_branch,
        it_takes_every_way_to_end_on_a_filesystem_branch;
    lets_a_command_pass:
        it_lets_a_command_pass_on_a_volatile_branch,
        it_lets_a_command_pass_on_a_filesystem_branch;
    fires_when_its_guard_is_lifted:
        it_fires_when_its_guard_is_lifted_on_a_volatile_branch,
        it_fires_when_its_guard_is_lifted_on_a_filesystem_branch;
    sets_aside_one_that_lifts_the_others_guard:
        it_sets_aside_one_that_lifts_the_others_guard_on_a_volatile_branch,
        it_sets_aside_one_that_lifts_the_others_guard_on_a_filesystem_branch;
    fires_on_an_optional_read:
        it_fires_on_an_optional_read_on_a_volatile_branch,
        it_fires_on_an_optional_read_on_a_filesystem_branch;
    ends_what_a_rule_holds:
        it_ends_what_a_rule_holds_on_a_volatile_branch,
        it_ends_what_a_rule_holds_on_a_filesystem_branch;
    ends_over_a_sync:
        it_ends_over_a_sync_on_a_volatile_branch,
        it_ends_over_a_sync_on_a_filesystem_branch;
    asks_once:
        it_asks_once_on_a_volatile_branch,
        it_asks_once_on_a_filesystem_branch;
    agrees_on_what_a_device_says:
        it_agrees_on_what_a_device_says_on_a_volatile_branch,
        it_agrees_on_what_a_device_says_on_a_filesystem_branch;
    asks_again_once_opened_again:
        it_asks_again_once_opened_again_on_a_volatile_branch,
        it_asks_again_once_opened_again_on_a_filesystem_branch;
    stays_with_the_relations_it_names:
        it_stays_with_the_relations_it_names_on_a_volatile_branch,
        it_stays_with_the_relations_it_names_on_a_filesystem_branch;
    says_of_a_path_that_it_is_cut:
        it_says_of_a_path_that_it_is_cut_on_a_volatile_branch,
        it_says_of_a_path_that_it_is_cut_on_a_filesystem_branch;
}
