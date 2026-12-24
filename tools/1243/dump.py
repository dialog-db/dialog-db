p='/SCRATCH/gen/zz_gen.rs'
s=open(p).read()
if 'fn zz_dump' not in s:
    s+='''
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zz_dump() -> Result<()> {
    if std::env::var("ZZ_DUMP").is_err() { return Ok(()); }
    let mut analyzer = Analyzer::new()?;
    let text = std::fs::read_to_string(std::env::var("ZZ_IN")?)?;
    for block in text.split("\\n----\\n") {
        let text: String = block.lines().filter(|l| !l.starts_with(['#','?','!'])).collect::<Vec<_>>().join("\\n");
        let checked = check(&mut analyzer, &text);
        for refused in checked.refusals() { println!("REFUSED {}", refused.message); }
        for step in checked.steps() { println!("STEP {step:?}\\n"); }
    }
    Ok(())
}
'''
    open(p,'w').write(s)
