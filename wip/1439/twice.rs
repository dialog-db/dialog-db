
async fn zz_twice<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    use dialog_corpus::Update as _;
    use dialog_repository::Download;
    for layer in [None, Some("memory:a")] {
        let on = layer.map_or(String::new(), |layer| format!(" :in {layer}"));
        let rule = format!("(effect (?x :c/done ?k{on}) :name :app/copy (?x :o/v* ?v) (assert (?x :o/out* ?v)))");
        let [main, mut two] = replicas(&operator, &repository, &rule).await?;
        for x in ["x:1", "x:2"] {
            stacked(&operator, &two.branch, text(None, "app.o/v", x, "v")?).await?;
            stacked(&operator, &two.branch, text(layer, "app.c/done", x, "d")?).await?;
        }
        stacked(&operator, &main.branch, text(layer, "app.c/done", "x:2", "d")?).await?;
        println!("ZZ {layer:?} first firing: {:?}", out(&mut two).await?);
        for x in ["x:1", "x:2"] {
            let mut taken = dialog_corpus::Changes::new();
            taken.dissociate("app.o/out".parse()?, x.parse()?, dialog_corpus::Value::String("v".into()));
            stacked(&operator, &two.branch, taken).await?;
        }
        println!("ZZ {layer:?} taken: {:?}", out(&mut two).await?);
        stacked(&operator, &two.branch, text(layer, "app.c/done", "x:1", "d")?).await?;
        println!("ZZ {layer:?} one replica, written again: {:?}", out(&mut two).await?);
        for x in ["x:1", "x:2"] {
            let mut taken = dialog_corpus::Changes::new();
            taken.dissociate("app.o/out".parse()?, x.parse()?, dialog_corpus::Value::String("v".into()));
            stacked(&operator, &two.branch, taken).await?;
        }
        println!("ZZ {layer:?} taken again: {:?}", out(&mut two).await?);
        two.branch.pull(Download::MinimalRanges).perform(&operator).await?;
        println!("ZZ {layer:?} merged, before a commit: {:?}", out(&mut two).await?);
        stacked(&operator, &two.branch, text(None, "app.c/note", "x:9", "i")?).await?;
        println!("ZZ {layer:?} merged, after a commit: {:?}", out(&mut two).await?);
    }
    Ok(())
}
on_both_providers! { zz_twice: zz_twice_volatile, zz_twice_filesystem; }
