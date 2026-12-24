
#[tokio::test(start_paused = true)]
async fn zz_derived() -> Result<()> {
    for (at, layers) in [1usize, 3, 10].into_iter().enumerate() {
        for commit in [Commit::KindsAfterLayerPull("doc/title"), Commit::AloneAfterLayerPull("doc/title")] {
            let stored = Stored { effects: 1, trigger: "doc/label", head: None, layers, titled: DOCUMENTS, rules: 1, marked: 0 };
            println!("ZZ derived {layers} {commit:?} {:?}", cost(500 + at, stored, commit, true).await?);
        }
    }
    Ok(())
}
