/// While the layer two replicas wrote is not merged, an effect's body
/// reads the facts of both sides at every commit, and not at the first
/// after the pull alone: the head comes at the second (#1370).
async fn reads_both_sides_until_they_merge<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    use dialog_repository::Download;
    let derived = "(claim (:o/any* text) :app.o/any)\n(deduce (?t :o/any* ?v) (?t :c/done ?v))";
    for head in ["(?x :c/done ?k :in _)", "(?x :o/any* ?k :in _)"] {
        // Either replica's claim of the layer the newer.
        for (ours, theirs) in [(1, 4), (4, 1)] {
            let case = format!("{head}, {ours} commits here, {theirs} there");
            let rule = format!(
                "{derived}\n(effect {head} :name :app/copy (?x :o/v* ?v :in _)
                    (assert (?x :o/out* ?v)))"
            );
            let [main, mut two] = replicas(&operator, &repository, &rule).await?;
            for at in 0..ours {
                let note = text(Some("memory:a"), "app.c/note", "x:7", &at.to_string())?;
                stacked(&operator, &two.branch, note).await?;
            }
            for at in 1..theirs {
                let note = text(Some("memory:a"), "app.c/note", "x:6", &at.to_string())?;
                stacked(&operator, &main.branch, note).await?;
            }
            let v = text(Some("memory:a"), "app.o/v", "x:1", "theirs")?;
            stacked(&operator, &main.branch, v).await?;
            let pull = two.branch.pull(Download::MinimalRanges);
            pull.perform(&operator).await?;
            stacked(
                &operator,
                &two.branch,
                text(None, "app.c/note", "x:8", "i")?,
            )
            .await?;
            stacked(
                &operator,
                &two.branch,
                text(None, "app.c/done", "x:1", "go")?,
            )
            .await?;
            assert_eq!(
                out(&mut two).await?,
                [r#"(x:1 :o/out* "theirs")"#],
                "{case}"
            );
        }
    }
    Ok(())
}
