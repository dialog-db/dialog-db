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

const CLAIMS: &str = r#"(concept :g/name :the app.g/name :as text)
(concept :g/known :the app.g/known :as text)
(concept :g/aisle :the app.g/aisle :as text)
(concept :g/tag :the app.g/tag :as text)
(concept :g/stock :the app.g/stock :as text)
(concept :g/list :the app.g/list :as entity)
(concept :g/price :the app.g/price :as integer)
(concept :g/items :the app.g/items :as integer)
(concept :g/total :the app.g/total :as integer)
(concept :g/other :the app.g/other :as text)
(concept :g/add :the app.g/add :as {:item entity :name text})
(concept :g/file :the app.g/file :as {:item entity :aisle text})"#;

/// What a new item is filed under. One that has an aisle is left there.
const FILES: &str = r#"(rule (?i :g/name _) (unless (?i :g/aisle _))
    (assert (?i :g/aisle "unsorted")))"#;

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
    let files = r#"(rule (?i :g/name _) (?i :g/stock "yes")
        (unless (?i :g/aisle _)) (assert (?i :g/aisle "unsorted")))"#;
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
    let concluded = r#"(rule (deduce (?i :g/known ?n)) (?i :g/name ?n))
        (rule (?i :g/known _) (unless (?i :g/aisle _)) (assert (?i :g/aisle "unsorted")))"#;
    let command =
        format!("(rule (_ :g/add! {{:item ?i :name ?n}}) (assert (?i :g/name ?n)))\n{FILES}");
    let sent = r#"(rule (?i :g/name _) (unless (?i :g/aisle _))
          (assert (:g/file! {:item ?i :aisle "unsorted"})))
        (rule (_ :g/file! {:item ?i :aisle ?a}) (assert (?i :g/aisle ?a)))"#;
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
    let concluded = r#"(rule (deduce (?i :g/known ?n)) (?i :g/name ?n))
        (rule (?i :g/known _) (unless (?i :g/aisle _)) (assert (?i :g/aisle "unsorted")))"#;
    let adds = r#"(assert (item:1 :g/name "butter"))"#;
    let edit = r#"(assert (item:1 :g/aisle "dairy"))"#;
    let read = "(select (item:1 :g/aisle* ?a))";
    let dairy = [r#"(item:1 :g/aisle* "dairy")"#];
    for rules in [FILES, concluded] {
        for then in [
            r#"(assert (item:9 :g/name "jam"))"#,
            "(rule (deduce (?i :g/stock ?n)) (?i :g/other ?n))",
            r#"(rule (?i :g/price _) (unless (?i :g/other "priced")) (assert (?i :g/other "priced")))"#,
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

    // The item is known again by what the commit takes away. It has an aisle
    // still, so the effect does not run.
    let hides = r#"(rule (deduce (?i :g/known ?n)) (?i :g/name ?n) (unless (?i :g/tag "hidden")))
        (rule (?i :g/known _) (unless (?i :g/aisle _)) (assert (?i :g/aisle "unsorted")))"#;
    let [mut theirs, mut ours] = two(&operator, &repository, hides).await?;
    theirs.submit(adds).await?;
    theirs.submit(edit).await?;
    theirs
        .submit(r#"(assert (item:1 :g/tag "hidden"))"#)
        .await?;
    bring(&mut ours, &theirs, r#"(retract (item:1 :g/tag "hidden"))"#).await?;
    assert_eq!(rows(&mut ours, read).await?, dairy, "known again");
    Ok(())
}

/// An edit in the first commit after the pull, the one the effect runs in,
/// stays where the effect asks whether there is a value. One that asks for a
/// tag writes it beside a tag the commit adds, and again where the commit takes
/// it away; one that takes a tag away takes it from the commit too.
async fn keeps_an_edit_in_the_same_commit<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let concluded = r#"(rule (deduce (?i :g/known ?n)) (?i :g/name ?n))
        (rule (?i :g/known _) (unless (?i :g/aisle _)) (assert (?i :g/aisle "unsorted")))"#;
    let tags = r#"(rule (?i :g/name _) (unless (?i :g/tag* "new"))
        (assert (?i :g/tag* "new")))"#;
    let takes = r#"(rule (?i :g/name _) (?i :g/tag* "new") (retract (?i :g/tag* "new")))"#;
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
        (tags, untag, read, &is_new),
        (tags, old, read, &is_both),
        (takes, new, read, &[]),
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
    let rules = r#"(rule (?i :g/name _) (assert (?i :g/tag* "new")))
        (rule (?i :g/tag "new")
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
    let rules = r#"(rule (deduce (?l :g/items (count ?i))) (_ :g/list ?l) (?i :g/list ?l) (?i :g/tag "in"))
        (induce {:on :g/other
                 :when #{(?i :g/other _) (?i :g/list ?l) (?l :g/items ?n)
                          (unless (?l :g/total ?n))}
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

/// A tag taken back while the item is still low is added again: the effect
/// says that what is low is tagged. Once the item is full the tag stays away,
/// and a later "low" brings it back, on both replicas.
async fn follows_what_it_reads<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let rules = r#"(rule (?i :g/stock "low") (unless (?i :g/tag* "buy"))
        (assert (?i :g/tag* "buy")))"#;
    let low = r#"(assert (item:1 :g/stock "low"))"#;
    let filled = r#"(assert (item:1 :g/stock "full")) (retract (item:1 :g/tag "buy"))"#;
    let read = "(select (?i :g/tag* ?t))";
    let buy = [r#"(item:1 :g/tag* "buy")"#];
    let mut both = two(&operator, &repository, rules).await?;
    let taken = r#"(retract (item:1 :g/tag "buy"))"#;
    exchange(&mut both, &[low, taken], read, &buy, "taken back").await?;

    let mut both = two(&operator, &repository, rules).await?;
    exchange(&mut both, &[low, filled], read, &[], "filled").await?;
    exchange(&mut both, &[low], read, &buy, "low again").await?;

    let mut both = two(&operator, &repository, rules).await?;
    exchange(&mut both, &[low, filled, low], read, &buy, "in one pull").await
}

/// An effect that takes a tag from what has a name takes it whichever of the
/// two was written first.
async fn takes_whichever_came_first<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let takes = r#"(rule (?i :g/name _) (?i :g/tag* "new") (retract (?i :g/tag* "new")))"#;
    let name = r#"(assert (item:1 :g/name "butter"))"#;
    let tag = r#"(assert (item:1 :g/tag "new"))"#;
    for (case, steps) in [("after", [name, tag]), ("before", [tag, name])] {
        let mut theirs = replica(&operator, &repository, "").await?;
        let mut ours = replica(&operator, &repository, takes).await?;
        for step in steps {
            theirs.submit(step).await?;
        }
        pull(&mut ours, &theirs).await?;
        let read = rows(&mut ours, "(select (?i :g/tag ?t))").await?;
        assert_eq!(read, [""; 0], "{case}");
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
        :when #{(?i :g/price _) (?i :g/list ?l) (?l :g/items ?n) (unless (?l :g/total ?n))}
        :assert #{(?l :g/total ?n)}})";
    let folded = "(rule (?l :g/items ?n) (unless (?l :g/total ?n)) (assert (?l :g/total ?n)))";
    let folds = [("(count ?i)", [1, 1], 2), ("(max ?p)", [3, 5], 5)];
    let cases = folds
        .into_iter()
        .flat_map(|fold| [priced, folded].map(|effect| (fold, effect)));
    for ((fold, alone, together), effect) in cases {
        let rules = format!(
            "(rule (deduce (?l :g/items {fold})) (_ :g/list ?l) (?i :g/list ?l) (?i :g/price ?p))\n{effect}"
        );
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
    let stored = r#"(rule (?i :g/name _ :in memory:a)
        (unless (?i :g/aisle _ :in memory:a)) (assert (?i :g/aisle "unsorted" :in memory:a)))"#;
    let concluded = r#"(rule (deduce (?i :g/known ?n :in memory:a)) (?i :g/name ?n :in memory:a))
        (rule (?i :g/known _ :in memory:a) (unless (?i :g/aisle _ :in memory:a))
          (assert (?i :g/aisle "unsorted" :in memory:a)))"#;
    let beside = r#"(rule (deduce (?i :g/known ?n)) (?i :g/name ?n))
        (rule (?i :g/known _) (unless (?i :g/aisle _)) (assert (?i :g/aisle "unsorted")))"#;
    let cases = [
        (stored, "memory:a"),
        (concluded, "memory:a"),
        (beside, "memory:"),
    ];
    let edited = [(false, "unsorted"), (true, "dairy")];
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
        if edits {
            stacked(
                &operator,
                &theirs.branch,
                layered(held, "app.g/aisle", "dairy")?,
            )
            .await?;
        }
        pull().await?;
        stacked(&operator, &ours.branch, layered(held, "app.g/other", "b")?).await?;
        let stack = ours.branch.stack().perform(&operator).await?;
        let held = aisles(&operator, &stack).await?;
        assert_eq!(held, [expected], "{rules}: edited: {edits}");
    }
    Ok(())
}

/// The same for a fact that did not arrive: both replicas had the name in the
/// layer long before, and it is known again once butter is not hidden any more
/// (#2262). Where this replica wrote into the layer itself, it stands at two
/// trees after the pull.
async fn keeps_an_edit_in_a_layer_after_an_old_fact<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let within = r#"(rule (deduce (?i :g/known ?n :in memory:a)) (?i :g/name ?n :in memory:a)
          (unless (?i :g/tag "hidden" :in memory:a)))
        (rule (?i :g/known _ :in memory:a) (unless (?i :g/aisle _ :in memory:a))
          (assert (?i :g/aisle "unsorted" :in memory:a)))"#;
    let above = r#"(rule (deduce (?i :g/known ?n)) (?i :g/name ?n :in memory:a)
          (unless (?i :g/tag "hidden" :in memory:a)))
        (rule (?i :g/known _) (unless (?i :g/aisle _))
          (assert (?i :g/aisle "unsorted")))"#;
    let mut wrong = Vec::new();
    for (rules, into) in [(within, "memory:a"), (above, "memory:")] {
        // Nobody files it, or a person does before it is shown, or after.
        let cases = ["never", "before", "after"];
        let cases = cases.map(|edits| ["memory:", "memory:a"].map(|written| (edits, written)));
        for (edits, written) in cases.into_iter().flatten() {
            let theirs = replica(&operator, &repository, rules).await?;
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
            here(layered(written, "app.g/other", "a")?).await?;
            let stack = ours.branch.stack().perform(&operator).await?;
            assert!(aisles(&operator, &stack).await?.is_empty(), "hidden");

            if edits == "before" {
                there(layered(into, "app.g/aisle", "dairy")?).await?;
            }
            let mut shown = Changes::new();
            let (the, of) = ("app.g/tag".parse()?, "item:1".parse()?);
            let hidden = Value::String("hidden".into());
            shown.dissociate_in("memory:a".parse()?, the, of, hidden);
            there(shown).await?;
            if edits == "after" {
                there(layered(into, "app.g/aisle", "dairy")?).await?;
            }
            pull().await?;
            here(layered(written, "app.g/other", "b")?).await?;
            let stack = ours.branch.stack().perform(&operator).await?;
            let read = aisles(&operator, &stack).await?;
            let expected = match edits {
                "never" => "unsorted",
                _ => "dairy",
            };
            if read != [expected] {
                wrong.push(format!(
                    "{into}, edited {edits}, wrote in {written}: {read:?}"
                ));
            }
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
    use dialog_query::attribute::Relation as AttributeRelation;
    use dialog_query::query::Output as _;
    use dialog_query::{Any, AttributeQuery, Term};
    let the = AttributeRelation::from("app.g/aisle".parse::<dialog_corpus::Relation>()?);
    let query = AttributeQuery::new(
        Term::from(the),
        Term::<dialog_corpus::Entity>::var("of"),
        Term::<Any>::var("is"),
        Term::<Vec<u8>>::blank(),
        None,
    );
    let reader = stack.query();
    let rows = reader.select(query).perform(operator).try_vec().await?;
    let text = |value: &Value| match value {
        Value::String(text) => text.clone(),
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
    completes_a_match_from_both_sides:
        it_completes_a_match_from_both_sides_on_a_volatile_branch,
        it_completes_a_match_from_both_sides_on_a_filesystem_branch;
    keeps_an_edit:
        it_keeps_an_edit_on_a_volatile_branch,
        it_keeps_an_edit_on_a_filesystem_branch;
    follows_what_it_reads:
        it_follows_what_it_reads_on_a_volatile_branch,
        it_follows_what_it_reads_on_a_filesystem_branch;
    takes_whichever_came_first:
        it_takes_whichever_came_first_on_a_volatile_branch,
        it_takes_whichever_came_first_on_a_filesystem_branch;
    writes_a_result_over_both:
        it_writes_a_result_over_both_on_a_volatile_branch,
        it_writes_a_result_over_both_on_a_filesystem_branch;
    fires_for_who_has_none:
        it_fires_for_who_has_none_on_a_volatile_branch,
        it_fires_for_who_has_none_on_a_filesystem_branch;
    keeps_an_edit_beside_own_writes:
        it_keeps_an_edit_beside_own_writes_on_a_volatile_branch,
        it_keeps_an_edit_beside_own_writes_on_a_filesystem_branch;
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
    keeps_an_edit_in_a_layer_after_an_old_fact:
        it_keeps_an_edit_in_a_layer_after_an_old_fact_on_a_volatile_branch,
        it_keeps_an_edit_in_a_layer_after_an_old_fact_on_a_filesystem_branch;
}
