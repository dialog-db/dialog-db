
/// env VS, N: for each view, what a change of one entry costs each level: whole evaluations, and the rows.
#[tokio::test(flavor = "multi_thread")]
async fn zz_ev() -> Result<()> {
    let n: usize = std::env::var("N")?.parse()?; let mut nb = Notebook::open().await?; write(&mut nb, DOC).await?; write(&mut nb, &facts(n, 40)).await?;
    for (at, line) in std::fs::read_to_string(std::env::var("VS")?)?.lines().filter(|l| !l.is_empty()).enumerate() {
        let v = format!("(view/html (?p :z/view ?view) {line})"); if !refusals_of(&v).is_empty() { println!("EV {at} refused"); continue; }
        let sub = subscription_of(&[DOC, &v], ASK)?; if std::env::var("DBG").is_ok() { println!("SHAPE {at} {:#?}", sub.shaped); }
        let mut p = Page::new(&nb, &[DOC, &v], ASK)?; p.step(&nb).await?;
        for (i, w) in [format!("(assert (page:1 :z/log {{\"z{at}\" m:n{at}}}))"), format!("(assert (m:n{at} :z/by w:1))"), format!("(assert (m:n{at} :z/tag* \"q\"))"), format!("(retract (page:1 :z/log {{\"z{at}\" m:n{at}}}))"), format!("(assert (other:{at} :z/note \"n\"))")].iter().enumerate() {
            write(&mut nb, w).await?; nb.branch.refresh(&nb.operator).await?; let a = std::time::Instant::now(); p.leveled.poll(&nb.operator).await.map(|f| p.mount.apply(f))??; println!("EV {at} write {i}: {:.1} ms, whole {:?}", a.elapsed().as_secs_f64() * 1e3, p.leveled.evaluated());
        }
    }
    Ok(())
}
