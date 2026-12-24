pub mod gate {
    use super::*;
    use std::future::Future;
    use std::pin::pin;
    use tokio::sync::oneshot;
    pub static ON: AtomicBool = AtomicBool::new(false);
    pub static BUSY: AtomicU64 = AtomicU64::new(0);
    static RUNNING: AtomicU64 = AtomicU64::new(0);
    static TOGETHER: AtomicBool = AtomicBool::new(false);
    static HELD: Mutex<Vec<(String, oneshot::Sender<()>)>> = Mutex::new(Vec::new());
    static BACK: Mutex<Vec<oneshot::Sender<()>>> = Mutex::new(Vec::new());
    static ANSWERED: Mutex<Vec<String>> = Mutex::new(Vec::new());
    pub static TRACED: Mutex<Vec<(String, String)>> = Mutex::new(Vec::new());
    pub struct Run;
    impl Run { fn new() -> Self { RUNNING.fetch_add(1, Ordering::SeqCst); BUSY.fetch_add(1, Ordering::SeqCst); Run } }
    impl Drop for Run { fn drop(&mut self) { RUNNING.fetch_sub(1, Ordering::SeqCst); BUSY.fetch_add(1, Ordering::SeqCst); } }
    pub async fn hold(digest: String) -> Run {
        if ANSWERED.lock().contains(&digest) { return Run::new(); } // joins, as single flight does
        if std::env::var_os("TRACE").is_some() { TRACED.lock().push((digest.clone(), std::backtrace::Backtrace::force_capture().to_string())); }
        let (send, wait) = oneshot::channel();
        HELD.lock().push((digest, send));
        BUSY.fetch_add(1, Ordering::SeqCst);
        let _ = wait.await;
        Run::new()
    }
    pub async fn land(run: Run) {
        drop(run);
        if TOGETHER.load(Ordering::SeqCst) {
            let (send, wait) = oneshot::channel();
            BACK.lock().push(send);
            let _ = wait.await;
        }
    }
    /// Even order: a round's answers in one tick. Odd: one at a time. Above 2: shuffled.
    pub async fn rounds<T>(order: u64, work: impl Future<Output = T>) -> (T, Vec<Vec<String>>) {
        let mut work = pin!(work);
        let mut out = None;
        let mut rounds = Vec::new();
        let mut rng = order.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let mut below = move |n: usize| { rng ^= rng << 13; rng ^= rng >> 7; rng ^= rng << 17; (rng >> 11) as usize % n };
        HELD.lock().clear(); BACK.lock().clear(); ANSWERED.lock().clear();
        RUNNING.store(0, Ordering::SeqCst);
        TOGETHER.store(order % 2 == 0, Ordering::SeqCst);
        ON.store(true, Ordering::SeqCst);
        macro_rules! settle { () => {{
            let (mut quiet, mut still, mut last) = (0, 0, 0);
            while quiet < 3 && still < 60 && out.is_none() {
                for _ in 0..200 { tokio::select! { biased;
                    made = &mut work, if out.is_none() => { out = Some(made); break }
                    _ = tokio::task::yield_now() => {} } }
                if out.is_some() { break }
                tokio::select! { biased;
                    made = &mut work => { out = Some(made); break }
                    _ = tokio::time::sleep(std::time::Duration::from_millis(2)) => {} }
                let now = BUSY.load(Ordering::SeqCst);
                if now == last { still += 1; if RUNNING.load(Ordering::SeqCst) == 0 { quiet += 1 } } else { (quiet, still) = (0, 0); }
                last = now;
            }
        }}; }
        loop {
            settle!();
            if out.is_some() { break }
            let back = std::mem::take(&mut *BACK.lock());
            if !back.is_empty() { for send in back { let _ = send.send(()); } continue; }
            let mut held = std::mem::take(&mut *HELD.lock());
            held.retain(|(_, send)| !send.is_closed());
            assert!(!held.is_empty(), "waits, and for no remote read");
            let mut asked: Vec<String> = held.iter().map(|(d, _)| d.clone()).collect();
            asked.sort(); asked.dedup();
            ANSWERED.lock().extend(asked.iter().cloned());
            rounds.push(asked);
            match order { 0 | 1 => {} 2 => held.reverse(), _ => (1..held.len()).rev().for_each(|i| held.swap(i, below(i + 1))) }
            for (_, send) in held { let _ = send.send(()); if order % 2 == 1 { settle!(); if out.is_some() { break } } }
            if order % 2 == 0 {
                settle!();
                let mut back = std::mem::take(&mut *BACK.lock());
                if order > 2 { (1..back.len()).rev().for_each(|i| back.swap(i, below(i + 1))); }
                for send in back { let _ = send.send(()); }
            }
            if out.is_some() { break }
        }
        ON.store(false, Ordering::SeqCst);
        HELD.lock().clear(); BACK.lock().clear();
        (out.expect("the work ended"), rounds)
    }
}