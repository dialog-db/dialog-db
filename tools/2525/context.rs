/// ZG: a device that never synced with a remote whose head has a malformed context.
#[dialog_common::test]
async fn zz_context() -> Result<()> {
    let short = |e: String| e.chars().take(110).collect::<String>();
    for how in EVERY {
        for forged in DAMAGED {
            let world = World::new(2).await?;
            let writer = world.replica("writer", volatile().await?).await?;
            let peer = world.replica("peer", volatile().await?).await?;
            let us = world.replica("us", volatile().await?).await?;
            writer.write("gone").await?;
            let hidden = writer.head()?.version();
            writer.push(0).await?;
            peer.pull(0).await?;
            peer.write("peer").await?;
            peer.forget(hidden, forged).await?;
            peer.replant(vec![], vec![context_key(&hidden.origin)]).await?;
            peer.malform(how).await?;
            peer.push(0).await?;
            // Our own head is sound.
            us.write("ours").await?;
            let before = us.head()?;
            let first = us.push(0).await.map(|h| h.is_some()).map_err(|e| short(e.to_string()));
            let pulled = us.pull(0).await.map(|h| h.is_some()).map_err(|e| short(e.to_string()));
            let push = us.push(0).await.map(|h| h.is_some()).map_err(|e| short(e.to_string()));
            println!("ZG {how:?} {forged:?} sound own: push {first:?}\n   pull {pulled:?}\n   push {push:?}, head as before {}", us.head()? == before);
            // Ours is malformed too, and another adopter is at a remote we never saw.
            let us = world.replica("adopter", volatile().await?).await?;
            let other = world.replica("other", volatile().await?).await?;
            us.pull(0).await?;
            other.pull(0).await?;
            other.write("other").await?;
            other.push(1).await?;
            us.write("ours").await?;
            let pulled = us.pull(1).await.map(|h| h.is_some()).map_err(|e| short(e.to_string()));
            let push = us.push(1).await.map(|h| h.is_some()).map_err(|e| short(e.to_string()));
            println!("ZG {how:?} {forged:?} two adopters: pull {pulled:?}\n   push {push:?}");
            for round in 0..2 {
                let other_said = other.sync(1).await.map_err(|e| short(e.to_string()));
                other.write(&format!("again{round}")).await?;
                let other_push = other.push(1).await.map(|_| ()).map_err(|e| short(e.to_string()));
                let us_said = us.sync(1).await.map_err(|e| short(e.to_string()));
                println!("   round {round}: other {other_said:?} {other_push:?}, us {us_said:?}; other {:?}, us {:?}", other.notes().await?, us.notes().await?);
            }
        }
    }
    Ok(())
}
