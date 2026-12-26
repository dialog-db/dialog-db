
/// The last blocks of a layer arrive inside the `at`-th node read of a poll. `first` of them were here before it, the head moves or not.
/// The poll says the layer is left out exactly when its rows lack it, and the next poll answers what a stack opened then does.
async fn mid<S: PeerSpace>((session, peer): &(Peer<S, Session>, Peer<S>), at: u64, first: usize, moves: bool) -> Result<(bool, String)> {
    let env = &Interposing::new(session.clone());
    let away = test_repo(session, peer).await;
    let donor = away.branch("donor").open().perform(env).await?;
    arrive(&donor, env, refused_of("notes")?).await?;
    donor.refresh(env).await?;
    let with = donor.revision().expect("a revision");
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(env).await?;
    let notes: Entity = "memory:notes".parse()?;
    branch.transaction().assert(LayerDeclaration::new(notes.clone(), LayerType::Branch)).commit().publish().perform(env).await?;
    for changes in [refused()?, self::at(&notes, None, &with)] { branch.refresh(env).await?; arrive(&branch, env, changes).await?; }
    branch.refresh(env).await?;
    let stack = branch.stack().perform(env).await?;
    let mut sub = stack.subscription(report_of("dialog.rule/error")?);
    sub.poll(env).await?;
    let before = rows_of(sub.results());
    let mut blocks = blocks_of(session, &away.did(), &with).await?;
    let index = ArchiveScope::new(Subject::from(repo.did())).index();
    let rest = blocks.split_off(first.min(blocks.len()));
    for bytes in blocks { index.clone().put(bytes).perform(env).await?; }
    if moves { branch.refresh(env).await?; arrive(&branch, env, refused_of("late")?).await?; branch.refresh(env).await?; }
    let into = index.clone();
    env.under(Under::NodeRead, at, move |inner| Box::pin(async move { for bytes in rest { into.clone().put(bytes).perform(inner).await.expect("put"); } }));
    let polled = sub.poll(env).await.map(|d| d.is_some()).map_err(|e| format!("{e}").chars().take(60).collect::<String>());
    let fired = env.fired(); env.disarm();
    let (rows, left) = (rows_of(sub.results()), left_out(sub.report()));
    let whole = branch.stack().perform(env).await?; let q = whole.query(); let whole = rows_of(&q.select(report_of("dialog.rule/error")?).perform(env).try_vec().await?);
    if !fired { return Ok((false, String::new())); }
    let one = format!("{polled:?} rows {} of {} left {} {}", rows.len(), whole.len(), left.len(), if left.is_empty() == (rows == whole) { "agree" } else { "DISAGREE" });
    let again = sub.poll(env).await.map(|d| d.is_some()).map_err(|e| format!("{e}").chars().take(60).collect::<String>());
    let ok = rows_of(sub.results()) == whole && left_out(sub.report()).is_empty();
    Ok((true, format!("before {} | {one} | next {again:?} {}", before.len(), if ok { "WHOLE" } else { "STALE" })))
}
#[tokio::test(flavor = "multi_thread")]
async fn zz_mid() -> Result<()> {
    for moves in [false, true] { for first in [0usize, 1, 2, 4, 100] {
        let mut tally = std::collections::BTreeMap::<String, Vec<u64>>::new(); let mut at = 1;
        loop { let (fired, said) = mid(&test_session_with_peer().await, at, first, moves).await?; if !fired { break; } tally.entry(said).or_default().push(at); at += 1; }
        for (said, ats) in tally { println!("MID head moves {moves}, {first} here first: {said}: {} reads {}..{}", ats.len(), ats[0], ats[ats.len() - 1]); }
    } }
    Ok(())
}
