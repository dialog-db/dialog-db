use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Fact, Instruction, Selector, Value};
use dialog_peer::helpers::Seed;
use futures_util::TryStreamExt as _;
use crate::{Download, RepositoryExt as _};
use std::collections::BTreeSet;

fn fact(at: u64, is: &str) -> Result<Fact> { Ok(Fact { the: "x/n".parse()?, of: format!("id:{at}").parse()?, is: Value::String(is.into()) }) }
#[derive(Clone, Debug)]
enum Op { Put(usize, u64, String), Cut(usize, u64, String), Pull(usize, usize) }

async fn run(seed: u64, n: usize, held: u64, ops: &[Op], close: usize) -> Result<Vec<BTreeSet<String>>> {
    let seed = Seed::new(seed);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile.space(seed.name("programs")).create().with_credential(seed.signer("space").await?).perform(&operator).await?;
    let mut branches = Vec::new();
    for at in 0..n { branches.push(repository.branch(&format!("b{at}")).open().perform(&operator).await?); }
    if held > 0 {
        let facts = (0..held).map(|at| Ok(Instruction::Assert(fact(1000 + at, &format!("{at:0>400}"))?, Cardinality::Many))).collect::<Result<Changes>>()?;
        branches[0].transaction().integrate(facts).commit().publish().perform(&operator).await?;
        for at in 1..n { branches[at].pull(Download::MinimalRanges).from(&branches[0]).perform(&operator).await?; }
    }
    let mut all = ops.to_vec();
    for _ in 0..close { for a in 0..n { for b in 0..n { if a != b { all.push(Op::Pull(a, b)); } } } }
    for op in &all {
        match op {
            Op::Put(b, of, is) => { let c: Changes = [Instruction::Assert(fact(*of, is)?, Cardinality::Many)].into_iter().collect(); branches[*b].transaction().integrate(c).commit().publish().perform(&operator).await?; }
            Op::Cut(b, of, is) => { let c: Changes = [Instruction::Retract(fact(*of, is)?)].into_iter().collect(); branches[*b].transaction().integrate(c).commit().publish().perform(&operator).await?; }
            Op::Pull(a, b) => { if branches[*b].revision().is_none() { continue; } branches[*a].pull(Download::MinimalRanges).from(&branches[*b]).perform(&operator).await?; }
        }
    }
    let mut out = Vec::new();
    for branch in &branches {
        let rows = branch.claims().select(Selector::new().the("x/n".parse()?)).to_owned().perform(&operator).await?.try_collect::<Vec<_>>().await?;
        out.push(rows.into_iter().map(|c| format!("{}={}", c.of, match &c.is { Value::String(s) => if s.len() > 9 { "held-value".to_string() } else { s.to_string() }, v => format!("{v:?}") })).collect());
    }
    Ok(out)
}

#[dialog_common::test]
async fn zz_programs() -> Result<()> {
    let put = |b, of| Op::Put(b, of, of.to_string());
    let nine = [put(0,7), put(2,3), put(1,5), Op::Pull(1,2), put(2,3), Op::Pull(0,1), Op::Pull(1,2), Op::Pull(2,0), Op::Pull(1,2)];
    for seed in 0..10 {
        let got = run(seed, 3, 0, &nine, 0).await?;
        eprintln!("NINE seed={seed} b1={:?}", got[1]);
        eprintln!("NINE closed seed={seed} {:?}", run(seed, 3, 0, &nine, 4).await?);
    }
    let count: u64 = std::env::var("ZZN").ok().and_then(|n| n.parse().ok()).unwrap_or(150);
    for (kind, held, cuts) in [("puts", 0u64, false), ("cuts", 0, true), ("held", 300, true)] {
        for seed in 0..(if held > 0 { count / 5 } else { count }) {
            let mut state = 0x9E37_79B9_7F4A_7C15u64 ^ (seed + 1).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            let mut next = |n: u64| { state ^= state << 13; state ^= state >> 7; state ^= state << 17; state % n };
            let n = 3 + (seed % 2) as usize;
            let ops: Vec<Op> = (0..12).map(|_| {
                let b = next(n as u64) as usize;
                let of = next(6);
                match next(if cuts { 6 } else { 5 }) {
                    0..=2 => { let mut a = next(n as u64) as usize; if a == b { a = (a + 1) % n; } Op::Pull(b, a) }
                    3 | 4 => { let is = if cuts { format!("{}", next(2)) } else { of.to_string() }; Op::Put(b, of, is) }
                    _ => { let is = format!("{}", next(2)); Op::Cut(b, of, is) }
                }
            }).collect();
            let got = run(seed, n, held, &ops, 4).await?;
            let same = got.windows(2).all(|p| p[0] == p[1]);
            let wrote: BTreeSet<String> = ops.iter().filter_map(|op| match op { Op::Put(_, of, is) => Some(format!("id:{of}={is}")), _ => None }).collect();
            let lost = !cuts && got.iter().any(|g| !wrote.is_subset(g));
            let small: Vec<Vec<&String>> = got.iter().map(|g| g.iter().filter(|x| x.len() < 7).collect()).collect();
            eprintln!("PROG {kind} seed={seed} n={n} same={same} lost={lost} len={} {small:?}", got[0].len());
        }
    }
    Ok(())
}
