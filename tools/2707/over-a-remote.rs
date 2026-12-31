//! A review's count of the trips #2681 adds: `REVIEW_OFF=1` is without it.
use super::*;

/// How the first device moves.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Library { Converted, Replaced }

async fn moves(first: &Joined, how: Library, rules: usize) -> Result<()> {
    let (branch, env) = (&first.branch, &first.env);
    if how == Library::Converted {
        branch.migrate().perform(env).await?;
    } else {
        let begun = branch.migration().perform(env).await?;
        let Migration { batch, rules: old, .. } = begun.expect("the branch has a head");
        let mut transaction = batch.transaction();
        for rule in old { transaction = transaction.retract(rule); }
        let batch = transaction.commit().perform(env).await?;
        let mut transaction = batch.transaction();
        for at in (1..rules).step_by(2) {
            let (out, more) = (format!("app.out/r{at}"), format!("app.more/r{at}"));
            transaction = transaction.assert(writer(&format!("app.in/r{at}"), &[&out, &more])?);
        }
        let batch = transaction.commit().perform(env).await?;
        batch.migrate().perform(env).await?;
    }
    branch.refresh(env).await?;
    branch.push().perform(env).await?;
    Ok(())
}

/// An edit that is not sent, on a device whose rules 0.5 last ran.
async fn edits(device: &Joined, head: &Revision, says: &str) -> Result<()> {
    let (branch, env) = (&device.branch, &device.env);
    let mut changes = Changes::new();
    changes.associate("plain/note".parse()?, format!("id:{says}").parse()?, text(says), Cardinality::One);
    arrive(branch, env, changes).await?;
    branch.refresh(env).await?;
    // What a test writes is of this release: the mark says 0.5 ran here.
    let mark = Revision { format: head.format.clone(), ..branch.revision().expect("a head") };
    let cell = branch.induction_cell();
    cell.resolve().perform(env).await?;
    cell.publish(mark).perform(env).await?;
    Ok(())
}


/// The first move of a space by a device that joined it and read nothing, or wrote an
/// edit it did not send: pull, migrate and push, beside #2707's call. `raced`: another
/// device moved and pushed before it, or (for the call only) between its pull and push.
#[dialog_common::test]
async fn t3_the_call_beside_the_three() -> Result<()> {
    for (rules, packed) in SHARED {
        for own in [false, true] {
            for theirs in [false, true] {
                for call in [false, true] {
                    for order in Order::ALL {
                        let first = Joined::open(packed).await?;
                        let device = Joined::again_as(first.shared.path(), 77).await?;
                        let (branch, env) = (&device.branch, &device.env);
                        let head = branch.revision().expect("a head");
                        let cell = branch.induction_cell();
                        cell.resolve().perform(env).await?;
                        cell.publish(head.clone()).perform(env).await?;
                        if own { edits(&device, &head, "mine").await?; }
                        if theirs { moves(&first, Library::Converted, rules).await?; }
                        env.reset();
                        let trips = if call {
                            let (done, trips) = env.rounds(order, branch.migrate().sync(Download::MinimalRanges).perform(env)).await;
                            done?;
                            trips
                        } else {
                            let work = async {
                                branch.pull(Download::MinimalRanges).perform(env).await?;
                                branch.refresh(env).await?;
                                if branch.needs_migration(env).await? { branch.migrate().perform(env).await?; }
                                branch.refresh(env).await?;
                                branch.push().perform(env).await?;
                                anyhow::Ok(())
                            };
                            let (done, trips) = env.rounds(order, work).await;
                            done?;
                            trips
                        };
                        branch.refresh(env).await?;
                        assert!(!branch.needs_migration(env).await?);
                        println!("T3 rules={rules} own edit {own}, another moved first {theirs}, {} {order:?}: {} trips {trips:?} blocks {}", if call { "CALL " } else { "THREE" }, trips.len(), trips.iter().sum::<usize>());
                    }
                }
            }
        }
    }
    Ok(())
}

/// Over a remote that is no branch of the same store: the call stops at each local
/// cell write, before or after it is taken; another device moves and edits; then again.
#[dialog_common::test]
async fn t4_stopped_over_a_remote() -> Result<()> {
    use crate::helpers::Refusal;
    let (_, packed) = SHARED[0];
    for refusal in [Refusal::Cell, Refusal::CellTaken] {
        for other_goes_on in [false, true] {
            for at in 1.. {
                let first = Joined::open(packed).await?;
                let device = Joined::again_as(first.shared.path(), 77).await?;
                let head = device.branch.revision().expect("a head");
                edits(&device, &head, "mine").await?;
                let env = crate::helpers::Failing::cold(device.env.clone());
                env.refuse(refusal, at);
                let stopped = device.replica.branch("main").open().perform(&env).await?;
                let synced = stopped.migrate().sync(Download::MinimalRanges).perform(&env).await;
                drop(stopped);
                if synced.is_ok() { println!("T4 {refusal:?} other {other_goes_on}: {} stops", at - 1); break }
                if other_goes_on {
                    first.branch.migrate().sync(Download::MinimalRanges).perform(&first.env).await?;
                    first.branch.refresh(&first.env).await?;
                    let mut changes = Changes::new();
                    changes.associate("app.out/r1".parse()?, "id:one".parse()?, text("Later"), Cardinality::One);
                    first.branch.transaction().assert(changes).commit().publish().perform(&first.env).await?;
                    first.branch.refresh(&first.env).await?;
                    first.branch.push().perform(&first.env).await?;
                }
                let branch = device.replica.branch("main").open().perform(&device.env).await?;
                let was = branch.revision();
                let again = branch.migrate().sync(Download::MinimalRanges).perform(&device.env).await;
                if let Err(e) = &again { println!("T4 {refusal:?} {at} other {other_goes_on}: AGAIN FAILED {e:#}"); continue }
                branch.refresh(&device.env).await?;
                for joined in [&first, &device] {
                    let branch = joined.replica.branch("main").open().perform(&joined.env).await?;
                    branch.migrate().sync(Download::MinimalRanges).perform(&joined.env).await?;
                    joined.branch.refresh(&joined.env).await?;
                }
                let due = [first.branch.needs_migration(&first.env).await?, device.branch.needs_migration(&device.env).await?];
                let trees = [&first, &device].map(|joined| joined.branch.revision().expect("a head").tree);
                let mut read = vec![];
                for joined in [&first, &device] {
                    for (the, of) in [("app.out/r1", "id:one"), ("plain/note", "id:mine")] {
                        let cell = Selector::new().the(the.parse()?).of(of.parse()?);
                        let facts = joined.branch.claims().select(cell).to_owned().perform(&joined.env);
                        let facts: Vec<Fact> = facts.await?.try_collect().await?;
                        read.push(facts.into_iter().map(|fact| format!("{:?}", fact.is)).collect::<Vec<_>>().join("+"));
                    }
                }
                println!("T4 {refusal:?} {at} other {other_goes_on}: head had moved {}, level {}, due {due:?}, reads {read:?}", was.as_ref() != Some(&head), trees[0] == trees[1]);
            }
        }
    }
    Ok(())
}
