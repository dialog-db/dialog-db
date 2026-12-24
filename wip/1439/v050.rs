
/// Prints whether a fact fires its rule again: written again by one
/// replica, and written by two that merge.
#[dialog_common::test]
async fn zz_written_twice() -> Result<()> {
    let world = world().await?;
    let two = world._repository.branch("two").open().perform(&world.operator).await?;
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "tag": { "the": "derived/tag", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
            "where": { "this": var("this"), "title": var("tag") }
        }]
    }))?;
    world.branch.transaction().assert(rule).commit().publish().perform(&world.operator).await?;
    world.branch.refresh(&world.operator).await?;
    two.set_upstream(&world.branch).perform(&world.operator).await?;
    two.pull(crate::Download::MinimalRanges).perform(&world.operator).await?;
    two.refresh(&world.operator).await?;
    let mut world = world;
    let mut other = two;
    let of = |the: &str, of: &str, is: &str| { let mut c = Changes::new(); write(&mut c, the, of, text(is)); c };
    let take = |of: &str| { let mut c = Changes::new(); c.dissociate(relation("derived/tag"), entity(of), text("d")); c };
    commit(&world, of("doc/title", "doc:2", "d")).await?;
    commit(&world, take("doc:2")).await?;
    std::mem::swap(&mut world.branch, &mut other);
    for doc in ["doc:1", "doc:2"] { commit(&world, of("doc/title", doc, "d")).await?; }
    println!("ZZ first firing: {:?} {:?}", values(&world, "derived/tag", "doc:1").await?, values(&world, "derived/tag", "doc:2").await?);
    for doc in ["doc:1", "doc:2"] { commit(&world, take(doc)).await?; }
    println!("ZZ taken: {:?} {:?}", values(&world, "derived/tag", "doc:1").await?, values(&world, "derived/tag", "doc:2").await?);
    commit(&world, of("doc/title", "doc:1", "d")).await?;
    println!("ZZ one replica, written again: {:?} {:?}", values(&world, "derived/tag", "doc:1").await?, values(&world, "derived/tag", "doc:2").await?);
    commit(&world, take("doc:1")).await?;
    world.branch.pull(crate::Download::MinimalRanges).perform(&world.operator).await?;
    world.branch.refresh(&world.operator).await?;
    println!("ZZ merged, before a commit: {:?} {:?}", values(&world, "derived/tag", "doc:1").await?, values(&world, "derived/tag", "doc:2").await?);
    commit(&world, of("doc/note", "doc:9", "n")).await?;
    println!("ZZ merged, after a commit: {:?} {:?}", values(&world, "derived/tag", "doc:1").await?, values(&world, "derived/tag", "doc:2").await?);
    Ok(())
}
