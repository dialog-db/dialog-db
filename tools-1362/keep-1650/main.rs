fn main() {
    let a: Vec<u64> = std::env::args().skip(1).map(|x| x.parse().unwrap()).collect();
    for s in a[0]..a[0] + a[1] {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
        if let Err(e) = rt.block_on(dialog_soak::zz::run(s, a[2] as usize)) {
            println!("FAILED {s} {}", format!("{e:#}").chars().take(200).collect::<String>());
        }
    }
}
