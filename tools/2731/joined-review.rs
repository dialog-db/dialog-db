//! A review's own count for #2731: a device that held the space on 0.5 pulls what
//! another one moved, with nothing of its own, a note, or a renamed view.
use super::*;

/// Run it with and without `REVIEW_OFF=1`, which leaves out what #2731 asks.
#[dialog_common::test]
async fn w1_a_device_that_pulls_a_moved_space() -> Result<()> {
    for (rules, packed) in SHARED {
        for cells in [30, 300] {
            for edit in ["nothing", "a note", "a view by its earlier name"] {
                let device = labelled(packed, false, cells, NAMED.0).await?;
                let (branch, env) = (&device.branch, &device.env);
                let mover = Joined::again_as(device.shared.path(), 88).await?;
                let then = branch.induction_cell();
                then.resolve().perform(env).await?;
                let mark = then.content().expect("a mark");
                ran_at(&mover.branch, mark, &mover.env).await?;
                renames(&mover, Order::Together).await?;
                mover.branch.refresh(&mover.env).await?;
                mover.branch.push().perform(&mover.env).await?;

                let mut mine = Changes::new();
                let one = Cardinality::One;
                match edit {
                    "a note" => mine.associate("plain/note".parse()?, "id:mine".parse()?, text("mine"), one),
                    "nothing" => {}
                    _ => mine.associate(VIEW.0.parse()?, cell(1)?, entity(NAMED.0), one),
                }
                if edit != "nothing" { arrive(branch, env, mine).await?; branch.refresh(env).await?; }
                env.reset();
                let pull = async { branch.pull(Download::MinimalRanges).perform(env).await };
                let (pulled, pulls) = env.rounds(Order::LastFirstAlone, pull).await;
                pulled?;
                branch.refresh(env).await?;
                if !branch.needs_migration(env).await? { println!("W1 {rules} rules, {cells} cells, {edit}: pull {pulls:?}, nothing due"); continue }
                let waits = renames(&device, Order::LastFirstAlone).await?;
                println!("W1 {rules} rules, {cells} cells, {edit}: pull {} waits, migrate {} waits, {} blocks: {waits:?}", pulls.len(), waits.len(), waits.iter().sum::<usize>());
            }
        }
    }
    Ok(())
}
