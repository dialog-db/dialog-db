//! A review's count of the trips #2681 adds: `REVIEW_OFF=1` is without it.
use super::*;

/// How the first device moves.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Library { Converted, Replaced, InstalledAgain }

async fn moves(first: &Joined, how: Library, rules: usize) -> Result<()> {
    let (branch, env) = (&first.branch, &first.env);
    if how == Library::Converted {
        branch.migrate().perform(env).await?;
    } else {
        let begun = branch.migration().perform(env).await?;
        let Migration { batch, rules: old, .. } = begun.expect("the branch has a head");
        let mut transaction = batch.transaction();
        for rule in old.clone() { transaction = transaction.retract(rule); }
        let batch = transaction.commit().perform(env).await?;
        let mut transaction = batch.transaction();
        if how == Library::InstalledAgain {
            for rule in old { transaction = transaction.assert(rule); }
        } else {
            for at in (1..rules).step_by(2) {
                let (out, more) = (format!("app.out/r{at}"), format!("app.more/r{at}"));
                transaction = transaction.assert(writer(&format!("app.in/r{at}"), &[&out, &more])?);
            }
        }
        let batch = transaction.commit().perform(env).await?;
        batch.migrate().perform(env).await?;
    }
    branch.refresh(env).await?;
    branch.push().perform(env).await?;
    Ok(())
}

/// Each phase: the blocks of each round trip.
#[dialog_common::test]
async fn t1_trips() -> Result<()> {
    let off = std::env::var_os("REVIEW_OFF").is_some();
    for (rules, packed) in SHARED {
        for how in [Library::Converted, Library::Replaced, Library::InstalledAgain] {
            for own in ["nothing", "an edit on 0.5", "its own move"] {
                let first = Joined::open(packed).await?;
                let device = Joined::again_as(first.shared.path(), 77).await?;
                let (branch, env) = (&device.branch, &device.env);
                let head = branch.revision().expect("a head");
                let cell = branch.induction_cell();
                cell.resolve().perform(env).await?;
                cell.publish(head.clone()).perform(env).await?;
                match own {
                    "an edit on 0.5" => {
                        let mut changes = Changes::new();
                        changes.associate("plain/note".parse()?, "id:one".parse()?, text("mine"), Cardinality::One);
                        arrive(branch, env, changes).await?;
                        branch.refresh(env).await?;
                        // What a test writes is of this release: the mark says 0.5 ran here.
                        let mark = Revision { format: head.format.clone(), ..branch.revision().expect("a head") };
                        cell.publish(mark).perform(env).await?;
                    }
                    "its own move" => {
                        branch.migrate().perform(env).await?;
                        branch.refresh(env).await?;
                    }
                    _ => {}
                }
                moves(&first, how, rules).await?;
                env.reset();
                let pull = branch.pull(Download::MinimalRanges).perform(env);
                let (pulled, pull) = env.rounds(Order::Together, pull).await;
                if let Err(e) = pulled { println!("T1 rules={rules} library {how:?}, here {own}: pull FAILED {e:#}"); continue }
                branch.refresh(env).await?;
                let due = branch.needs_migration(env).await?;
                let mut waits = vec![];
                let mut minted = false;
                if due {
                    let migrate = branch.migrate().perform(env);
                    let (migrated, trips) = env.rounds(Order::Together, migrate).await;
                    if let Err(e) = migrated { println!("T1 rules={rules} library {how:?}, here {own}: migration FAILED {e:#}"); continue }
                    waits = trips;
                    let was = branch.revision();
                    branch.refresh(env).await?;
                    minted = was != branch.revision();
                }
                println!("T1 {} rules={rules} library {how:?}, here {own}: pull {} trips {pull:?}; due {due}, migration {} trips {waits:?} minted {minted}",
                    if off { "OFF" } else { "ON " }, pull.len(), waits.len());
            }
        }
    }
    Ok(())
}
