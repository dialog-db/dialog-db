//! What an effect does for a fact a pull brought, where somebody changed what
//! it wrote since (#2164).
//!
//! An effect runs on every replica its fact reaches. For a fact that arrived
//! it does not write a value that was replaced or taken back after the fact,
//! nor take back one written after it. Every other write it makes as for a
//! fact written here.
//!
//! Each runs on the volatile and the filesystem providers.

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Update as _, Value};
use dialog_notation::apply::Writer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_repository::{Branch, Download, LayerDeclaration, LayerType};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

type Repository = dialog_repository::Repository<dialog_credentials::Credential>;

const CLAIMS: &str = r#"(claim :g/name :the app.g/name :as text)
(claim :g/known :the app.g/known :as text)
(claim :g/aisle :the app.g/aisle :as text)
(claim :g/tag :the app.g/tag :as text)
(claim :g/stock :the app.g/stock :as text)
(claim :g/list :the app.g/list :as entity)
(claim :g/price :the app.g/price :as integer)
(claim :g/items :the app.g/items :as integer)
(claim :g/total :the app.g/total :as integer)
(claim :g/sum :the app.g/sum :as integer)
(claim :g/other :the app.g/other :as text)
(claim :g/add :the app.g/add :as {:item entity :name text})
(claim :g/file :the app.g/file :as {:item entity :aisle text})"#;

/// What a new item is filed under.
const FILES: &str = r#"(effect (?i :g/name _) (assert (?i :g/aisle "unsorted")))"#;

/// A replica holding the claims and `rules`.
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
    fire(into).await
}

/// Commit in `into` what fires what arrived.
async fn fire<E: Writer>(into: &mut Notebook<E>) -> Result<()> {
    into.submit(r#"(assert (x:1 :g/other "next"))"#).await?;
    into.submit(r#"(retract (x:1 :g/other "next"))"#).await?;
    Ok(())
}

async fn rows<E: Writer>(replica: &mut Notebook<E>, select: &str) -> Result<Vec<String>> {
    Ok(replica.submit(select).await?.0)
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

/// `steps` are written at one replica, apart; then the two exchange what they
/// hold until neither has news, and `select` answers `expected` in both all
/// along.
async fn exchange<S: PeerSpace + 'static>(
    [theirs, ours]: &mut [Notebook<Peer<S, Session>>; 2],
    steps: &[&str],
    select: &str,
    expected: &[&str],
    case: &str,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    for step in steps {
        theirs.submit(step).await?;
    }
    assert_eq!(rows(theirs, select).await?, expected, "{case}: written");
    for round in 1..=2 {
        pull(ours, theirs).await?;
        assert_eq!(rows(ours, select).await?, expected, "{case}: ours, {round}");
        pull(theirs, ours).await?;
        let read = rows(theirs, select).await?;
        assert_eq!(read, expected, "{case}: theirs, {round}");
    }
    Ok(())
}

/// One replica names the milk and the other has it in stock, which only
/// together file it. Whichever hears of the other first files it, a person
/// moves it there, and it stays where they put it on both, whether the other
/// replica had completed the match by itself or meets it as it pulls.
async fn completes_a_match_from_both_sides<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let files = r#"(effect (?i :g/name _) (?i :g/stock "yes")
        (assert (?i :g/aisle "unsorted")))"#;
    let (name, stock) = (
        r#"(assert (i:milk :g/name "milk"))"#,
        r#"(assert (i:milk :g/stock "yes"))"#,
    );
    let aisle = "(select (i:milk :g/aisle* ?a))";
    let filed = |at: &str| vec![format!("(i:milk :g/aisle* {at:?})")];
    for [mine, others] in [[name, stock], [stock, name]] {
        let mut both = two(&operator, &repository, files).await?;
        let [theirs, ours] = &mut both;
        theirs.submit(mine).await?;
        ours.submit(others).await?;
        assert!(rows(theirs, aisle).await?.is_empty(), "{mine}");
        assert!(rows(ours, aisle).await?.is_empty(), "{mine}");
        pull(theirs, ours).await?;
        assert_eq!(rows(theirs, aisle).await?, filed("unsorted"), "{mine}");
        let step = r#"(assert (i:milk :g/aisle "dairy"))"#;
        let stays = r#"(i:milk :g/aisle* "dairy")"#;
        exchange(&mut both, &[step], aisle, &[stays], mine).await?;
    }

    // Each completes it apart, and one moves it before they meet.
    let mut both = two(&operator, &repository, files).await?;
    for replica in &mut both {
        replica.submit(name).await?;
        replica.submit(stock).await?;
        assert_eq!(rows(replica, aisle).await?, filed("unsorted"));
    }
    let [theirs, ours] = &mut both;
    pull(ours, theirs).await?;
    assert_eq!(rows(ours, aisle).await?, filed("unsorted"));
    pull(theirs, ours).await?;
    let step = r#"(assert (i:milk :g/aisle "dairy"))"#;
    let stays = r#"(i:milk :g/aisle* "dairy")"#;
    exchange(&mut both, &[step], aisle, &[stays], "apart").await
}

/// Butter is added, filed under "unsorted" by the effect and under "dairy" by
/// a person. It stays there on both replicas, whatever the effect fires on: a
/// stored fact, one concluded from it, one a command had stored, and a command
/// another effect sends for it.
async fn keeps_an_edit<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let concluded = r#"(assert (?i :g/known ?n) (?i :g/name ?n))
        (effect (?i :g/known _) (assert (?i :g/aisle "unsorted")))"#;
    let command =
        format!("(effect (_ :g/add! {{:item ?i :name ?n}}) (assert (?i :g/name ?n)))\n{FILES}");
    let sent = r#"(effect (?i :g/name _) (assert (:g/file! {:item ?i :aisle "unsorted"})))
        (effect (_ :g/file! {:item ?i :aisle ?a}) (assert (?i :g/aisle ?a)))"#;
    let adds = r#"(assert (item:1 :g/name "butter"))"#;
    let invokes = r#"(:g/add! {:item item:1 :name "butter"})"#;
    for (case, rules, add) in [
        ("stored", FILES, adds),
        ("concluded", concluded, adds),
        ("stored by a command", &command, invokes),
        ("sent on as a command", sent, adds),
    ] {
        let mut both = two(&operator, &repository, rules).await?;
        let edit = r#"(assert (item:1 :g/aisle "dairy"))"#;
        let read = "(select (?i :g/aisle* ?a))";
        let dairy = [r#"(item:1 :g/aisle* "dairy")"#];
        exchange(&mut both, &[add, edit], read, &dairy, case).await?;
    }

    // Among so many facts that what a pull brings waits in the root of the
    // tree, and is read from there.
    let mut both = two(&operator, &repository, FILES).await?;
    let read = "(select (item:1 :g/aisle* ?a))";
    let many: String = (0..400)
        .map(|at| format!("(assert (x:{at} :g/other \"note {at}\"))\n"))
        .collect();
    exchange(&mut both, &[&many], read, &[], "many").await?;
    let edit = r#"(assert (item:1 :g/aisle "dairy"))"#;
    let dairy = [r#"(item:1 :g/aisle* "dairy")"#];
    exchange(&mut both, &[adds, edit], read, &dairy, "among many").await?;
    Ok(())
}

/// Pull `from` into `into`, and commit `then` there.
async fn bring<S: PeerSpace + 'static>(
    into: &mut Notebook<Peer<S, Session>>,
    from: &Notebook<Peer<S, Session>>,
    then: &str,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let upstream = into.branch.set_upstream(&from.branch);
    upstream.perform(&into.operator).await?;
    let pull = into.branch.pull(Download::MinimalRanges);
    pull.perform(&into.operator).await?;
    into.submit(then).await?;
    Ok(())
}

/// The edit stays whatever the first commit after the pull writes: another
/// item the effect runs for too, a rule, or an effect. The other item is
/// answered as ever, and so is one the commit itself brings back.
async fn keeps_an_edit_beside_own_writes<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let concluded = r#"(assert (?i :g/known ?n) (?i :g/name ?n))
        (effect (?i :g/known _) (assert (?i :g/aisle "unsorted")))"#;
    let adds = r#"(assert (item:1 :g/name "butter"))"#;
    let edit = r#"(assert (item:1 :g/aisle "dairy"))"#;
    let read = "(select (item:1 :g/aisle* ?a))";
    let dairy = [r#"(item:1 :g/aisle* "dairy")"#];
    for rules in [FILES, concluded] {
        for then in [
            r#"(assert (item:9 :g/name "jam"))"#,
            "(assert (?i :g/stock ?n) (?i :g/other ?n))",
            r#"(effect (?i :g/price _) (assert (?i :g/other "priced")))"#,
        ] {
            let [mut theirs, mut ours] = two(&operator, &repository, rules).await?;
            theirs.submit(adds).await?;
            theirs.submit(edit).await?;
            bring(&mut ours, &theirs, then).await?;
            assert_eq!(rows(&mut ours, read).await?, dairy, "{rules}: {then}");
            let jam = rows(&mut ours, "(select (item:9 :g/aisle ?a))").await?;
            let filed = [r#"(item:9 :g/aisle "unsorted")"#];
            let expected: &[&str] = if then.contains("jam") { &filed } else { &[] };
            assert_eq!(jam, expected, "{rules}: {then}");
            bring(&mut theirs, &ours, r#"(assert (x:1 :g/other "next"))"#).await?;
            assert_eq!(rows(&mut theirs, read).await?, dairy, "{rules}: {then}");
        }
    }

    // The item is known again by what the commit takes away: the effect runs
    // for the commit.
    let hides = r#"(assert (?i :g/known ?n) (?i :g/name ?n) (unless (?i :g/tag "hidden")))
        (effect (?i :g/known _) (assert (?i :g/aisle "unsorted")))"#;
    let [mut theirs, mut ours] = two(&operator, &repository, hides).await?;
    theirs.submit(adds).await?;
    theirs.submit(edit).await?;
    theirs
        .submit(r#"(assert (item:1 :g/tag "hidden"))"#)
        .await?;
    bring(&mut ours, &theirs, r#"(retract (item:1 :g/tag "hidden"))"#).await?;
    let unsorted = [r#"(item:1 :g/aisle* "unsorted")"#];
    assert_eq!(rows(&mut ours, read).await?, unsorted, "known again");
    Ok(())
}

/// Butter was hidden, and is known again once it is not: the effect that runs
/// for it then runs for a name both had long before the pull, which brings no
/// fact older than the edit it brings. The edit stays all the same.
async fn keeps_an_edit_after_an_old_fact<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let hides = r#"(assert (?i :g/known ?n) (?i :g/name ?n) (unless (?i :g/tag "hidden")))
        (effect (?i :g/known _) (assert (?i :g/aisle "unsorted")))"#;
    let read = "(select (item:1 :g/aisle* ?a))";
    let edit = r#"(assert (item:1 :g/aisle "dairy"))"#;
    for (edits, expected) in [
        (false, r#"(item:1 :g/aisle* "unsorted")"#),
        (true, r#"(item:1 :g/aisle* "dairy")"#),
    ] {
        let mut both = two(&operator, &repository, hides).await?;
        let hidden = r#"(assert (item:1 :g/tag "hidden"))
            (assert (item:1 :g/name "butter"))"#;
        exchange(&mut both, &[hidden], read, &[], "hidden").await?;
        let shown = r#"(retract (item:1 :g/tag "hidden"))"#;
        let steps: &[&str] = if edits { &[shown, edit] } else { &[shown] };
        exchange(&mut both, steps, read, &[expected], "known again").await?;
    }
    Ok(())
}

/// An edit in the first commit after the pull, the one the effect runs in,
/// stays too, whatever the effect would write over it or take back. A value
/// the commit adds beside others leaves what the effect writes there.
async fn keeps_an_edit_in_the_same_commit<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let concluded = r#"(assert (?i :g/known ?n) (?i :g/name ?n))
        (effect (?i :g/known _) (assert (?i :g/aisle "unsorted")))"#;
    let tags = r#"(effect (?i :g/name _) (assert (?i :g/tag* "new")))"#;
    let takes = r#"(effect (?i :g/name _) (retract (?i :g/tag "new")))"#;
    let name = r#"(assert (item:1 :g/name "butter"))"#;
    let dairy = r#"(assert (item:1 :g/aisle "dairy"))"#;
    let new = r#"(assert (item:1 :g/tag "new"))"#;
    let old = r#"(assert (item:1 :g/tag* "old"))"#;
    let untag = r#"(retract (item:1 :g/tag "new"))"#;
    let is_dairy = [r#"(item:1 :g/aisle* "dairy")"#];
    let is_new = [r#"(item:1 :g/tag* "new")"#];
    let is_both = [r#"(item:1 :g/tag* "new")"#, r#"(item:1 :g/tag* "old")"#];
    let aisles = "(select (item:1 :g/aisle* ?a))";
    let read = "(select (item:1 :g/tag* ?t))";
    let cases: [(&str, &str, &str, &[&str]); 5] = [
        (FILES, dairy, aisles, &is_dairy),
        (concluded, dairy, aisles, &is_dairy),
        (tags, untag, read, &[]),
        (tags, old, read, &is_both),
        (takes, new, read, &is_new),
    ];
    for (rules, then, select, expected) in cases {
        // Whether the effect ran where the item was added, or runs here first.
        for ran in [true, false] {
            let case = format!("{rules}: {then}: ran {ran}");
            let there = if ran { rules } else { "" };
            let mut theirs = replica(&operator, &repository, there).await?;
            let mut ours = replica(&operator, &repository, rules).await?;
            pull(&mut ours, &theirs).await?;
            theirs.submit(name).await?;
            bring(&mut ours, &theirs, then).await?;
            let mut held = rows(&mut ours, select).await?;
            held.sort();
            assert_eq!(held, expected, "{case}: ours");
            if !ran {
                // The effect is new there, and runs over what it finds.
                continue;
            }
            pull(&mut theirs, &ours).await?;
            let mut held = rows(&mut theirs, select).await?;
            held.sort();
            assert_eq!(held, expected, "{case}: theirs");
        }
    }
    Ok(())
}

/// One effect notes a new item, and another files what is noted and takes the
/// note away. The note comes and goes in one commit, so a pull does not bring
/// it, and what is done for it here is as old as the item.
async fn keeps_an_edit_through_a_note<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let rules = r#"(effect (?i :g/name _) (assert (?i :g/tag* "new")))
        (effect (?i :g/tag "new")
          (assert (?i :g/aisle "unsorted")) (retract (?i :g/tag "new")))"#;
    let steps = [
        r#"(assert (item:1 :g/name "butter"))"#,
        r#"(assert (item:1 :g/aisle "dairy"))"#,
    ];
    let mut both = two(&operator, &repository, rules).await?;
    let dairy = [r#"(item:1 :g/aisle* "dairy")"#];
    let read = "(select (item:1 :g/aisle* ?a))";
    exchange(&mut both, &steps, read, &dairy, "noted").await?;
    let tags = rows(&mut both[1], "(select (item:1 :g/tag* ?t))").await?;
    assert_eq!(tags, [""; 0], "the note is gone");
    Ok(())
}

/// Each of two replicas counts one, two, and one again. Together there are
/// two, though each replaced its own two in the commit that wrote its last
/// fact.
async fn writes_a_count_both_had_replaced<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let rules = r#"(assert (?l :g/items (count ?i)) (?i :g/list ?l) (?i :g/tag "in"))
        (induce {:on :g/other
                 :when #{(?i :g/other _) (?i :g/list ?l) (?l :g/items ?n)}
                 :assert #{(?l :g/total ?n)}})"#;
    let read = "(select (list:1 :g/total ?n))";
    let [mut theirs, mut ours] = two(&operator, &repository, rules).await?;
    for (side, [stays, leaves]) in [(&mut ours, [1, 2]), (&mut theirs, [3, 4])] {
        for item in [stays, leaves] {
            side.submit(&format!(
                r#"(assert (item:{item} :g/list list:1)) (assert (item:{item} :g/tag* "in"))
                   (assert (item:{item} :g/other "a"))"#
            ))
            .await?;
        }
        side.submit(&format!(
            r#"(retract (item:{leaves} :g/tag "in")) (assert (item:{leaves} :g/other "b"))"#
        ))
        .await?;
        assert_eq!(rows(side, read).await?, ["(list:1 :g/total 1)"], "alone");
    }
    pull(&mut ours, &theirs).await?;
    assert_eq!(rows(&mut ours, read).await?, ["(list:1 :g/total 2)"]);
    pull(&mut theirs, &ours).await?;
    assert_eq!(rows(&mut theirs, read).await?, ["(list:1 :g/total 2)"]);
    Ok(())
}

/// What the effect added and a person took back stays away. A fact that calls
/// for it again brings it back, on both replicas.
async fn keeps_a_retraction<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let rules = r#"(effect (?i :g/stock "low") (assert (?i :g/tag* "buy")))"#;
    let low = r#"(assert (item:1 :g/stock "low"))"#;
    let filled = r#"(assert (item:1 :g/stock "full")) (retract (item:1 :g/tag "buy"))"#;
    let read = "(select (?i :g/tag* ?t))";
    let mut both = two(&operator, &repository, rules).await?;
    let taken = r#"(retract (item:1 :g/tag "buy"))"#;
    exchange(&mut both, &[low, taken], read, &[], "taken back").await?;

    let mut both = two(&operator, &repository, rules).await?;
    exchange(&mut both, &[low, filled], read, &[], "filled").await?;
    let buy = [r#"(item:1 :g/tag* "buy")"#];
    exchange(&mut both, &[low], read, &buy, "low again").await?;

    let mut both = two(&operator, &repository, rules).await?;
    exchange(&mut both, &[low, filled, low], read, &buy, "in one pull").await
}

/// An effect that takes a value back leaves one written after its fact, and
/// takes one written before it.
async fn keeps_what_was_written_after<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let takes = r#"(effect (?i :g/name _) (retract (?i :g/tag "new")))"#;
    let name = r#"(assert (item:1 :g/name "butter"))"#;
    let tag = r#"(assert (item:1 :g/tag "new"))"#;
    let new = r#"(item:1 :g/tag "new")"#;
    for (case, steps, expected) in [
        ("after", [name, tag], vec![new]),
        ("before", [tag, name], vec![]),
    ] {
        let mut theirs = replica(&operator, &repository, "").await?;
        let mut ours = replica(&operator, &repository, takes).await?;
        for step in steps {
            theirs.submit(step).await?;
        }
        pull(&mut ours, &theirs).await?;
        let read = rows(&mut ours, "(select (?i :g/tag ?t))").await?;
        assert_eq!(read, expected, "{case}");
    }
    Ok(())
}

/// Two replicas each add an item, and an effect, on the price or on the result
/// itself, writes what a rule says of the whole list. The one that pulls
/// writes it for both items, though the other wrote its own result after its
/// item.
async fn writes_a_result_over_both<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let priced = "(induce {:on :g/price
        :when #{(?i :g/price _) (?i :g/list ?l) (?l :g/items ?n)}
        :assert #{(?l :g/total ?n)}})";
    let folded = "(effect (?l :g/items ?n) (assert (?l :g/total ?n)))";
    let folds = [("(count ?i)", [1, 1], 2), ("(max ?p)", [3, 5], 5)];
    let cases = folds
        .into_iter()
        .flat_map(|fold| [priced, folded].map(|effect| (fold, effect)));
    for ((fold, alone, together), effect) in cases {
        let rules =
            format!("(assert (?l :g/items {fold}) (?i :g/list ?l) (?i :g/price ?p))\n{effect}");
        let read = "(select (?l :g/total ?n))";
        let total = |n: i32| [format!("(list:1 :g/total {n})")];
        for [ours_first, theirs_first] in [[0, 0], [0, 3], [3, 0]] {
            let case = format!("{fold}: {effect}: {ours_first} and {theirs_first} saves before");
            let [mut theirs, mut ours] = two(&operator, &repository, &rules).await?;
            let sides = [(&mut ours, ours_first), (&mut theirs, theirs_first)];
            for (at, (side, saves)) in sides.into_iter().enumerate() {
                for save in 0..saves {
                    let note = format!(r#"(assert (x:2 :g/other "{save}"))"#);
                    side.submit(&note).await?;
                }
                let (item, price) = (at + 1, 3 + 2 * at);
                side.submit(&format!(
                    "(assert (item:{item} :g/list list:1)) (assert (item:{item} :g/price {price}))"
                ))
                .await?;
                assert_eq!(rows(side, read).await?, total(alone[at]), "{case}: alone");
            }
            pull(&mut ours, &theirs).await?;
            let read_there = rows(&mut ours, read).await?;
            assert_eq!(read_there, total(together), "{case}: ours");
            pull(&mut theirs, &ours).await?;
            let read_there = rows(&mut theirs, read).await?;
            assert_eq!(read_there, total(together), "{case}: theirs");
        }
    }
    Ok(())
}

/// Two replicas write apart, each what `written` gives it after as many other
/// saves, then exchange what they hold until neither has news. Answers what
/// `read` gives in the first after its first pull, and in both at the end.
/// Where it `pushes`, the first pull is followed by a push, as a sync is, and
/// what arrived fires only then.
async fn apart<S: PeerSpace + 'static>(
    [ours, theirs]: [&mut Notebook<Peer<S, Session>>; 2],
    written: [(usize, &[&str]); 2],
    pushes: bool,
    read: &str,
) -> Result<[Vec<String>; 3]>
where
    Peer<S, Session>: Writer,
{
    for (side, (saves, steps)) in [&mut *ours, &mut *theirs].into_iter().zip(written) {
        for save in 0..saves {
            let note = format!(r#"(assert (x:2 :g/other "{save}"))"#);
            side.submit(&note).await?;
        }
        for step in steps {
            side.submit(step).await?;
        }
    }
    if pushes {
        let upstream = ours.branch.set_upstream(&theirs.branch);
        upstream.perform(&ours.operator).await?;
        let pull = ours.branch.pull(Download::MinimalRanges);
        pull.perform(&ours.operator).await?;
        ours.branch.push().perform(&ours.operator).await?;
        theirs.branch.refresh(&theirs.operator).await?;
        fire(ours).await?;
    } else {
        pull(ours, theirs).await?;
    }
    let first = rows(ours, read).await?;
    for _ in 0..2 {
        pull(theirs, ours).await?;
        pull(ours, theirs).await?;
    }
    Ok([first, rows(ours, read).await?, rows(theirs, read).await?])
}

/// Butter is added on one replica and filed by a person on the other, before
/// either has news. The filing stands on both where it is newer than the fact,
/// whichever replica pulls first and whether the one that holds the filing held
/// the effect too. Where it is older the effect's stands.
async fn keeps_a_newer_edit<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let concluded = r#"(assert (?i :g/known ?n) (?i :g/name ?n))
        (effect (?i :g/known _) (assert (?i :g/aisle "unsorted")))"#;
    let sent = r#"(effect (?i :g/name _) (assert (:g/file! {:item ?i :aisle "unsorted"})))
        (effect (_ :g/file! {:item ?i :aisle ?a}) (assert (?i :g/aisle ?a)))"#;
    let adds: &[&str] = &[r#"(assert (item:1 :g/name "butter"))"#];
    let files: &[&str] = &[r#"(assert (item:1 :g/aisle "dairy"))"#];
    let read = "(select (item:1 :g/aisle ?a))";
    let mut wrong = Vec::new();
    for (what, rules) in [("stored", FILES), ("concluded", concluded), ("sent", sent)] {
        for newer in [true, false] {
            for filer_pulls in [true, false] {
                for (held, pushes) in [(true, false), (false, false), (true, true)] {
                    let [adder, filer] = match held {
                        true => two(&operator, &repository, rules).await?,
                        false => [
                            replica(&operator, &repository, rules).await?,
                            replica(&operator, &repository, "").await?,
                        ],
                    };
                    let (mut adder, mut filer) = (adder, filer);
                    let (added, filed) = match newer {
                        true => ((0, adds), (4, files)),
                        false => ((4, adds), (0, files)),
                    };
                    let reads = match filer_pulls {
                        true => {
                            apart([&mut filer, &mut adder], [filed, added], pushes, read).await?
                        }
                        false => {
                            apart([&mut adder, &mut filer], [added, filed], pushes, read).await?
                        }
                    };
                    let aisle = if newer { "dairy" } else { "unsorted" };
                    let expected = vec![format!(r#"(item:1 :g/aisle "{aisle}")"#)];
                    if reads.iter().any(|read| *read != expected) {
                        wrong.push(format!(
                            "{what}, newer {newer}, filer pulls first {filer_pulls}, \
                             filer held the effect {held}, pushes {pushes}: {reads:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// What an effect stored over what one replica held is written again when an
/// older fact arrives, though it is newer than the fact: a product of two
/// facts, and a count over what both hold, also where the other replica took
/// one back.
async fn writes_its_own_answer_again<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let product = "(assert (?i :g/sum ?s) (?i :g/price ?p) (?i :g/items ?q) ({:of ?p :times ?q} math-product ?s))
        (effect (?i :g/sum ?s) (assert (?i :g/total ?s)))";
    let count = r#"(assert (list:1 :g/items (count ?i)) (?i :g/tag "in"))
        (effect (?l :g/items ?n) (assert (?l :g/total ?n)))"#;
    let first = "(assert (item:1 :g/price 3)) (assert (item:1 :g/items 2))";
    let price: &[&str] = &["(assert (item:1 :g/price 4))"];
    let items: &[&str] = &["(assert (item:1 :g/items 5))"];
    let one: &[&str] = &[r#"(assert (item:1 :g/tag* "in"))"#];
    let two_more: &[&str] = &[
        r#"(assert (item:4 :g/tag* "in"))"#,
        r#"(assert (item:5 :g/tag* "in"))"#,
    ];
    let two_then_one: &[&str] = &[
        r#"(assert (item:2 :g/tag* "in"))"#,
        r#"(assert (item:3 :g/tag* "in"))"#,
        r#"(retract (item:2 :g/tag "in"))"#,
    ];
    let mut wrong = Vec::new();
    for (what, rules, first, [here, there], read, expected) in [
        (
            "product",
            product,
            Some(first),
            [price, items],
            "(select (item:1 :g/total ?n))",
            "(item:1 :g/total 20)",
        ),
        (
            "count",
            count,
            None,
            [one, two_then_one],
            "(select (list:1 :g/total ?n))",
            "(list:1 :g/total 2)",
        ),
        (
            "count nobody had",
            count,
            None,
            [two_more, two_then_one],
            "(select (list:1 :g/total ?n))",
            "(list:1 :g/total 3)",
        ),
    ] {
        for saves in [[0, 0], [6, 0], [0, 6]] {
            for (turned, pushes) in [(false, false), (true, false), (false, true), (true, true)] {
                let [mut theirs, mut ours] = two(&operator, &repository, rules).await?;
                if let Some(first) = first {
                    theirs.submit(first).await?;
                    pull(&mut ours, &theirs).await?;
                    pull(&mut theirs, &ours).await?;
                }
                let sides = match turned {
                    true => [(saves[0], there), (saves[1], here)],
                    false => [(saves[0], here), (saves[1], there)],
                };
                let reads = apart([&mut ours, &mut theirs], sides, pushes, read).await?;
                if reads.iter().any(|read| *read != [expected]) {
                    wrong.push(format!(
                        "{what}, saves {saves:?}, turned {turned}, pushes {pushes}: {reads:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// What stands in the cell is not always an edit: a value a person writes that
/// is the effect's answer all the same is written again with it, what another
/// effect wrote for a newer fact stays, and an effect that writes only where
/// nothing stands finds the edit itself.
async fn tells_whose_value_stands<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let product = "(assert (?i :g/sum ?s) (?i :g/price ?p) (?i :g/items ?q) ({:of ?p :times ?q} math-product ?s))
        (effect (?i :g/sum ?s) (assert (?i :g/total ?s)))";
    let stocks = format!(r#"{FILES} (effect (?i :g/stock _) (assert (?i :g/aisle "stocked")))"#);
    let empty = r#"(effect (?i :g/name _) (unless (?i :g/aisle _))
        (assert (?i :g/aisle "unsorted")))"#;
    let name: &[&str] = &[r#"(assert (item:1 :g/name "butter"))"#];
    let mut wrong = Vec::new();
    for (what, rules, [here, there], read, expected) in [
        (
            "typed",
            product,
            [
                &[
                    "(assert (item:1 :g/price 3)) (assert (item:1 :g/items 2))",
                    "(assert (item:1 :g/total 6))",
                ][..],
                &["(assert (item:1 :g/items 5)) (assert (item:1 :g/price 4))"],
            ],
            "(select (item:1 :g/total ?n))",
            None,
        ),
        (
            "another effect",
            stocks.as_str(),
            [&[r#"(assert (item:1 :g/stock "full"))"#], name],
            "(select (item:1 :g/aisle ?a))",
            Some(r#"(item:1 :g/aisle "stocked")"#),
        ),
        (
            "where nothing stands",
            empty,
            [&[r#"(assert (item:1 :g/aisle "dairy"))"#], name],
            "(select (item:1 :g/aisle ?a))",
            Some(r#"(item:1 :g/aisle "dairy")"#),
        ),
    ] {
        for turned in [false, true] {
            let [mut ours, mut theirs] = two(&operator, &repository, rules).await?;
            let sides = match turned {
                true => [(0, there), (4, here)],
                false => [(4, here), (0, there)],
            };
            let mut reads = apart([&mut ours, &mut theirs], sides, false, read)
                .await?
                .to_vec();
            let expected = match expected {
                Some(expected) => vec![expected.to_string()],
                // The product of what stands.
                None => {
                    let sum = rows(&mut ours, "(select (item:1 :g/sum ?n))").await?;
                    sum.iter()
                        .map(|row| row.replace(":g/sum", ":g/total"))
                        .collect()
                }
            };
            reads.retain(|read| *read != expected);
            if !reads.is_empty() {
                wrong.push(format!(
                    "{what}, turned {turned}: {reads:?} for {expected:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// An effect only the replica that pulls holds still fires for what arrives.
async fn fires_for_who_has_none<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let mut theirs = replica(&operator, &repository, "").await?;
    let mut ours = replica(&operator, &repository, FILES).await?;
    theirs
        .submit(r#"(assert (item:1 :g/name "butter"))"#)
        .await?;
    pull(&mut ours, &theirs).await?;
    let read = rows(&mut ours, "(select (?i :g/aisle ?a))").await?;
    assert_eq!(read, [r#"(item:1 :g/aisle "unsorted")"#]);
    Ok(())
}

/// `is` as the `the` of `item:1` in `layer`.
fn layered(layer: &str, the: &str, is: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    let is = Value::String(is.into());
    if layer == "memory:" {
        changes.associate(the.parse()?, "item:1".parse()?, is, Cardinality::One);
        return Ok(changes);
    }
    changes.associate_in(
        layer.parse()?,
        the.parse()?,
        "item:1".parse()?,
        is,
        Cardinality::One,
    );
    Ok(changes)
}

/// `changes` committed through a stack of `branch` opened for it.
async fn stacked<S: PeerSpace + 'static>(
    operator: &Peer<S, Session>,
    branch: &Branch,
    changes: Changes,
) -> Result<()> {
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    stack.assert(changes).perform(operator).await?;
    branch.refresh(operator).await?;
    Ok(())
}

/// The same in a durable layer, where the fact, what the effect writes and the
/// edit are of the layer, and in the primary beside one.
async fn keeps_an_edit_in_a_layer<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let stored = r#"(effect (?i :g/name _ :in memory:a)
        (assert (?i :g/aisle "unsorted" :in memory:a)))"#;
    let concluded = r#"(assert (?i :g/known ?n :in memory:a) (?i :g/name ?n :in memory:a))
        (effect (?i :g/known _ :in memory:a) (assert (?i :g/aisle "unsorted" :in memory:a)))"#;
    let beside = r#"(assert (?i :g/known ?n) (?i :g/name ?n))
        (effect (?i :g/known _) (assert (?i :g/aisle "unsorted")))"#;
    let cases = [
        (stored, "memory:a"),
        (concluded, "memory:a"),
        (beside, "memory:"),
    ];
    let edited = [("none", "unsorted"), ("there", "dairy"), ("here", "dairy")];
    for ((rules, held), (edits, expected)) in cases
        .into_iter()
        .flat_map(|case| edited.map(|edit| (case, edit)))
    {
        let theirs = replica(&operator, &repository, rules).await?;
        let layer = LayerDeclaration::new("memory:a".parse()?, LayerType::Branch);
        let stack = theirs.branch.stack().perform(&operator).await?;
        stack.assert(layer).perform(&operator).await?;
        theirs.branch.refresh(&operator).await?;
        let ours = replica(&operator, &repository, "").await?;
        let upstream = ours.branch.set_upstream(&theirs.branch);
        upstream.perform(&operator).await?;
        let pull = || ours.branch.pull(Download::MinimalRanges).perform(&operator);
        pull().await?;
        stacked(&operator, &ours.branch, layered(held, "app.g/other", "a")?).await?;

        stacked(
            &operator,
            &theirs.branch,
            layered(held, "app.g/name", "butter")?,
        )
        .await?;
        if edits == "there" {
            stacked(
                &operator,
                &theirs.branch,
                layered(held, "app.g/aisle", "dairy")?,
            )
            .await?;
        }
        if edits == "here" {
            for save in ["1", "2", "3"] {
                stacked(&operator, &ours.branch, layered(held, "app.g/other", save)?).await?;
            }
            let edit = layered(held, "app.g/aisle", "dairy")?;
            stacked(&operator, &ours.branch, edit).await?;
        }
        pull().await?;
        stacked(&operator, &ours.branch, layered(held, "app.g/other", "b")?).await?;
        let stack = ours.branch.stack().perform(&operator).await?;
        let held = aisles(&operator, &stack).await?;
        assert_eq!(held, [expected], "{rules}: edited: {edits}");
    }
    Ok(())
}

/// A count over what a durable layer holds, stored in the layer: ours has two
/// items, and the peer, which adds two and takes one back, says one last.
async fn counts_in_a_layer<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let rules = r#"(assert (list:1 :g/items (count ?i) :in memory:a) (?i :g/tag "in" :in memory:a))
        (effect (?l :g/items ?n :in memory:a) (assert (?l :g/total ?n :in memory:a)))"#;
    let item = |at: usize, taken: bool| -> Result<Changes> {
        let mut changes = Changes::new();
        let (the, of) = ("app.g/tag".parse()?, format!("item:{at}").parse()?);
        let (layer, is) = ("memory:a".parse()?, Value::String("in".into()));
        match taken {
            true => changes.dissociate_in(layer, the, of, is),
            false => changes.associate_in(layer, the, of, is, Cardinality::Many),
        }
        Ok(changes)
    };
    let mut wrong = Vec::new();
    for synced in [false, true] {
        let theirs = replica(&operator, &repository, rules).await?;
        let layer = LayerDeclaration::new("memory:a".parse()?, LayerType::Branch);
        let stack = theirs.branch.stack().perform(&operator).await?;
        stack.assert(layer).perform(&operator).await?;
        theirs.branch.refresh(&operator).await?;
        let ours = replica(&operator, &repository, "").await?;
        let upstream = ours.branch.set_upstream(&theirs.branch);
        upstream.perform(&operator).await?;
        let pull = || ours.branch.pull(Download::MinimalRanges).perform(&operator);
        pull().await?;
        for at in [1, 2] {
            stacked(&operator, &ours.branch, item(at, false)?).await?;
        }
        for save in ["1", "2", "3", "4", "5", "6"] {
            let other = layered("memory:a", "app.g/other", save)?;
            stacked(&operator, &theirs.branch, other).await?;
        }
        for (at, taken) in [(3, false), (4, false), (3, true)] {
            stacked(&operator, &theirs.branch, item(at, taken)?).await?;
        }
        let stack = theirs.branch.stack().perform(&operator).await?;
        assert_eq!(
            held(&operator, &stack, "app.g/total").await?,
            ["1"],
            "alone"
        );
        if synced {
            ours.branch.refresh(&operator).await?;
            let stack = ours.branch.stack().perform(&operator).await?;
            stack
                .sync(Download::MinimalRanges)
                .perform(&operator)
                .await?;
            ours.branch.refresh(&operator).await?;
        } else {
            pull().await?;
        }
        stacked(
            &operator,
            &ours.branch,
            layered("memory:a", "app.g/other", "b")?,
        )
        .await?;
        let stack = ours.branch.stack().perform(&operator).await?;
        let total = held(&operator, &stack, "app.g/total").await?;
        if total != ["3"] {
            wrong.push(format!("synced {synced}: {total:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The same in a durable layer: butter was hidden in it, and is known again once
/// it is not, for a name both replicas had there long before the pull. The rule
/// that concludes it reads the layer, and so does the effect.
async fn keeps_an_edit_in_a_layer_after_an_old_fact<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let hides = r#"(assert (?i :g/known ?n :in memory:a) (?i :g/name ?n :in memory:a)
            (unless (?i :g/tag "hidden" :in memory:a)))
        (effect (?i :g/known _ :in memory:a) (assert (?i :g/aisle "unsorted" :in memory:a)))"#;
    let mut wrong = Vec::new();
    // Where this replica wrote into the layer itself, it stands at two trees
    // after the pull.
    for (edited, held) in [
        (false, "memory:"),
        (true, "memory:"),
        (false, "memory:a"),
        (true, "memory:a"),
    ] {
        let expected = if edited { "dairy" } else { "unsorted" };
        let theirs = replica(&operator, &repository, hides).await?;
        let layer = LayerDeclaration::new("memory:a".parse()?, LayerType::Branch);
        let stack = theirs.branch.stack().perform(&operator).await?;
        stack.assert(layer).perform(&operator).await?;
        theirs.branch.refresh(&operator).await?;
        let there = |changes| stacked(&operator, &theirs.branch, changes);
        there(layered("memory:a", "app.g/tag", "hidden")?).await?;
        there(layered("memory:a", "app.g/name", "butter")?).await?;
        let ours = replica(&operator, &repository, "").await?;
        let upstream = ours.branch.set_upstream(&theirs.branch);
        upstream.perform(&operator).await?;
        let pull = || ours.branch.pull(Download::MinimalRanges).perform(&operator);
        let here = |changes| stacked(&operator, &ours.branch, changes);
        pull().await?;
        here(layered(held, "app.g/other", "a")?).await?;
        assert_eq!(
            aisles(&operator, &ours.branch.stack().perform(&operator).await?).await?,
            [""; 0]
        );

        let mut shown = Changes::new();
        shown.dissociate_in(
            "memory:a".parse()?,
            "app.g/tag".parse()?,
            "item:1".parse()?,
            Value::String("hidden".into()),
        );
        there(shown).await?;
        if edited {
            there(layered("memory:a", "app.g/aisle", "dairy")?).await?;
        }
        pull().await?;
        here(layered(held, "app.g/other", "b")?).await?;
        let stack = ours.branch.stack().perform(&operator).await?;
        let read = aisles(&operator, &stack).await?;
        if read != [expected] {
            wrong.push(format!("edited {edited}, written in {held}: {read:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The aisles of `item:1` through `stack`.
async fn aisles<S: PeerSpace + 'static>(
    operator: &Peer<S, Session>,
    stack: &dialog_repository::Stack,
) -> Result<Vec<String>>
where
    Peer<S, Session>: Writer,
{
    held(operator, stack, "app.g/aisle").await
}

/// The values a cell of `the` reads as through `stack`.
async fn held<S: PeerSpace + 'static>(
    operator: &Peer<S, Session>,
    stack: &dialog_repository::Stack,
    the: &str,
) -> Result<Vec<String>>
where
    Peer<S, Session>: Writer,
{
    use dialog_query::attribute::Relation as AttributeRelation;
    use dialog_query::query::Output as _;
    use dialog_query::{Any, AttributeQuery, Term};
    let the = AttributeRelation::from(the.parse::<dialog_corpus::Relation>()?);
    let query = AttributeQuery::new(
        Term::from(the),
        Term::<dialog_corpus::Entity>::var("of"),
        Term::<Any>::var("is"),
        Term::<Vec<u8>>::blank(),
        Some(dialog_corpus::Cardinality::One),
    );
    let reader = stack.query();
    let rows = reader.select(query).perform(operator).try_vec().await?;
    let text = |value: &Value| match value {
        Value::String(text) => text.clone(),
        Value::SignedInt(number) => number.to_string(),
        Value::UnsignedInt(number) => number.to_string(),
        other => format!("{other:?}"),
    };
    Ok(rows.iter().map(|row| text(row.is())).collect())
}

/// A session and a fresh repository, on the volatile provider.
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
    keeps_an_edit_in_a_layer_after_an_old_fact:
        it_keeps_an_edit_in_a_layer_after_an_old_fact_on_a_volatile_branch,
        it_keeps_an_edit_in_a_layer_after_an_old_fact_on_a_filesystem_branch;
    completes_a_match_from_both_sides:
        it_completes_a_match_from_both_sides_on_a_volatile_branch,
        it_completes_a_match_from_both_sides_on_a_filesystem_branch;
    tells_whose_value_stands:
        it_tells_whose_value_stands_on_a_volatile_branch,
        it_tells_whose_value_stands_on_a_filesystem_branch;
    counts_in_a_layer:
        it_counts_in_a_layer_on_a_volatile_branch,
        it_counts_in_a_layer_on_a_filesystem_branch;
    keeps_a_newer_edit:
        it_keeps_a_newer_edit_on_a_volatile_branch,
        it_keeps_a_newer_edit_on_a_filesystem_branch;
    writes_its_own_answer_again:
        it_writes_its_own_answer_again_on_a_volatile_branch,
        it_writes_its_own_answer_again_on_a_filesystem_branch;
    keeps_an_edit:
        it_keeps_an_edit_on_a_volatile_branch,
        it_keeps_an_edit_on_a_filesystem_branch;
    keeps_a_retraction:
        it_keeps_a_retraction_on_a_volatile_branch,
        it_keeps_a_retraction_on_a_filesystem_branch;
    keeps_what_was_written_after:
        it_keeps_what_was_written_after_on_a_volatile_branch,
        it_keeps_what_was_written_after_on_a_filesystem_branch;
    writes_a_result_over_both:
        it_writes_a_result_over_both_on_a_volatile_branch,
        it_writes_a_result_over_both_on_a_filesystem_branch;
    fires_for_who_has_none:
        it_fires_for_who_has_none_on_a_volatile_branch,
        it_fires_for_who_has_none_on_a_filesystem_branch;
    keeps_an_edit_beside_own_writes:
        it_keeps_an_edit_beside_own_writes_on_a_volatile_branch,
        it_keeps_an_edit_beside_own_writes_on_a_filesystem_branch;
    keeps_an_edit_after_an_old_fact:
        it_keeps_an_edit_after_an_old_fact_on_a_volatile_branch,
        it_keeps_an_edit_after_an_old_fact_on_a_filesystem_branch;
    keeps_an_edit_in_the_same_commit:
        it_keeps_an_edit_in_the_same_commit_on_a_volatile_branch,
        it_keeps_an_edit_in_the_same_commit_on_a_filesystem_branch;
    keeps_an_edit_through_a_note:
        it_keeps_an_edit_through_a_note_on_a_volatile_branch,
        it_keeps_an_edit_through_a_note_on_a_filesystem_branch;
    writes_a_count_both_had_replaced:
        it_writes_a_count_both_had_replaced_on_a_volatile_branch,
        it_writes_a_count_both_had_replaced_on_a_filesystem_branch;
    keeps_an_edit_in_a_layer:
        it_keeps_an_edit_in_a_layer_on_a_volatile_branch,
        it_keeps_an_edit_in_a_layer_on_a_filesystem_branch;
}
