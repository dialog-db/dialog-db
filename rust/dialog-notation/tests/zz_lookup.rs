//! Scratch, review of #2194: random programs that look values up in what rules give.
use anyhow::Result;
use dialog_notation::live::Live;
#[path = "support/session.rs"]
mod session;
use session::Notebook;

struct Rng(u64);
impl Rng {
    fn n(&mut self, below: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as usize % below
    }
}
const KINDS: [&str; 4] = ["natural", "any", "float", "entity"];
/// Ways to give `:z/b`.
const GIVES: [&str; 9] = [
    "(rule (deduce (?e :z/b* ?v)) (?e :z/r* ?v))",
    "(rule (deduce (?e :z/b* ?v)) (?e :z/o* ?v))",
    "(rule (deduce (?e :z/b* ?v)) (?e :z/s* ?x) (?x :z/b* ?v))",
    "(rule (deduce (?e :z/b ?v)) (?e :z/s ?x) (?x :z/b ?v))",
    "(rule (deduce (?e :z/b (max ?v))) (?e :z/r* ?v))",
    "(rule (deduce (?e :z/b (min ?v))) (?e :z/s* ?x) (?x :z/o* ?v))",
    "(rule (deduce (?e :z/b ?v)) (?e :z/r ?v))",
    "(rule (deduce (?e :z/b* ?v)) (?e :z/r* ?v) (unless (?e :z/g _)))",
    "(rule (deduce (?e :z/b* ?v)) (?e :z/c* {_ ?v}))",
];
const ENTRIES: [&str; 3] = [
    r#"(rule (deduce (?e :z/c* {"k" ?v})) (?e :z/r* ?v))"#,
    r#"(rule (deduce (?e :z/c* {?t ?v})) (?e :z/o* ?v) (?e :z/t* ?t))"#,
    r#"(rule (deduce (?e :z/c* {?t ?v})) (?e :z/s* ?x) (?x :z/c* {?t ?v}))"#,
];
/// Rules whose own bodies read without naming the entity.
const BLANKS: [&str; 9] = [
    "(rule (deduce (?e :z/won* ?v)) (?e :z/a* ?v) (_ :z/b* ?v))",
    "(rule (deduce (?e :z/won* ?v)) (?e :z/a* ?v) (_ :z/b ?v))",
    "(rule (deduce (?e :z/won* ?v)) (?e :z/s* ?x) (?x :z/won* ?v) (_ :z/b* ?v))",
    "(rule (deduce (?e :z/won* ?v)) (?e :z/s* ?x) (?x :z/won* ?v))",
    "(rule (deduce (?e :z/open* ?v)) (?e :z/a* ?v) (unless (_ :z/b* ?v)))",
    "(rule (deduce (?e :z/open* ?v)) (?e :z/a* ?v) (unless (_ :z/won* ?v)))",
    "(rule (deduce (?e :z/open* ?v)) (?e :z/a* ?v) (unless (_ :z/c* {_ ?v})))",
    "(rule (deduce (?e :z/top (max ?v))) (?e :z/a* ?v) (_ :z/b* ?v))",
    "(rule (deduce (?e :z/top (min ?v))) (?e :z/a* ?v) (unless (_ :z/b ?v)))",
];
/// What is asked, each with the variables it answers.
const ASKS: [(&str, &str); 40] = [
    ("(?a :z/a* ?n) (?w :z/b* ?n)", "?a ?w ?n"),
    ("(?a :z/a* ?n) (?w :z/b ?n)", "?a ?w ?n"),
    ("(?a :z/a ?n) (?w :z/b* ?n)", "?a ?w ?n"),
    ("(?a :z/a* ?n) (unless (_ :z/b* ?n))", "?a ?n"),
    ("(?a :z/a* ?n) (unless (_ :z/b ?n))", "?a ?n"),
    ("(?a :z/a (option ?n)) (?a :z/g ?g) (?w :z/b* ?n)", "?a ?w ?n"),
    ("(?a :z/a* ?n) (?w :z/c* {?t ?n})", "?a ?w ?t ?n"),
    ("(?a :z/a* ?n) (?w :z/c {?t ?n})", "?a ?w ?t ?n"),
    (r#"(?a :z/a* ?n) (?w :z/c* {"k" ?n})"#, "?a ?w ?n"),
    ("(?a :z/a* ?n) (?a :z/t* ?t) (?w :z/c* {?t ?n})", "?a ?w ?t ?n"),
    ("(?a :z/a* ?n) (?w :z/b* ?n :in _)", "?a ?w ?n"),
    ("(?a :z/a* ?n) (?w :z/b ?n :in ?l)", "?a ?w ?n ?l"),
    ("(?a :z/a* ?n) (?w :z/b* ?n) (?u :z/b* ?n)", "?a ?w ?u ?n"),
    ("(?a :z/a* ?n) (?w :z/b* ?n) (?w :z/r* ?m) (?u :z/b ?m)", "?a ?w ?u ?m"),
    ("(?a :z/a* ?n) (_ claim-many {:the :z.d/b :of ?w :is ?n :deduced ?d})", "?a ?w ?n ?d"),
    ("(?a :z/a* ?n) (?w :z/b* (natural ?n))", "?a ?w ?n"),
    ("(?a :z/a* ?n) (?w :z/b (float ?n))", "?a ?w ?n"),
    ("(?a :z/a* (natural ?n)) (?w :z/b* ?n)", "?a ?w ?n"),
    ("(?a :z/a* ?n) (?a :z/s* ?w) (?w :z/b* ?n)", "?a ?w ?n"),
    ("(?a :z/a* ?n) (?n :z/b* ?n)", "?a ?n"),
    ("(?a :z/a* ?n) (?w :z/k* ?n)", "?a ?w ?n"),
    ("(?a :z/k* ?n) (?w :z/k ?n)", "?a ?w ?n"),
    ("(?a :z/a* ?n) (unless (_ :z/c* {_ ?n}))", ""),
    ("(?a :z/a* ?n) (unless (_ :z/c {\"k\" ?n}))", ""),
    ("(?a :z/a* ?n) (?a :z/t* ?t) (unless (_ :z/c* {?t ?n}))", ""),
    ("(?a :z/a* ?n) (unless (_ :z/b* ?n :in :session))", ""),
    ("(?a :z/a* ?n) (unless (_ :z/b ?n :in :memory:))", ""),
    ("(?a :z/a* ?n) (_ :z/b* ?n :in ?l) (_ :z/r* ?n :in ?l)", ""),
    ("(?a :z/a* ?n) (?w :z/b* ?m)", ""),
    ("(?a :z/a* ?n) (?w :z/b (max ?m))", ""),
    ("(?a :z/a* ?n) (unless (_ :z/k* _))", ""),
    ("(?a :z/a* ?n) (unless (_ :z/k ?n))", ""),
    ("(?a :z/a* ?n) (unless (_ :z/b* (natural ?n)))", ""),
    ("(?a :z/a* ?n) (_ :z/b* ?n) (unless (_ :z/o* ?n))", ""),
    ("(?a :z/a* ?n) (?w :z/s* ?w) (?w :z/b* ?n)", ""),
    ("(?a :z/won* ?n)", ""),
    ("(?a :z/won* ?n) (unless (_ :z/open* ?n))", ""),
    ("(?a :z/open* ?n)", ""),
    ("(?a :z/top ?n)", ""),
    ("(?a :z/a* ?n) (_ :z/top ?n)", ""),
];

fn env(name: &str, other: u64) -> u64 {
    std::env::var(name).ok().and_then(|s| s.parse().ok()).unwrap_or(other)
}

#[dialog_common::test]
async fn zz_lookup() -> Result<()> {
    let from = env("ZZ_FROM", 1);
    let (mut reads, mut rows, mut stale, mut failed) = (0, 0, 0, 0);
    for seed in from..from + env("ZZ_N", 100) {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        for _ in 0..5 { rng.n(2); }
        let kind = KINDS[rng.n(4)];
        let asked = if kind == "entity" { kind } else { KINDS[rng.n(3)] };
        let mut book = Notebook::open().await?;
        let mut program = vec![format!(
            "(concept :z/a :the z.d/a :as {asked}) (concept :z/b :the z.d/b :as {kind}) (concept :z/r :the z.d/r :as {kind})
             (concept :z/o :the z.d/o :as {kind}) (concept :z/s :the z.d/s :as entity) (concept :z/t :the z.d/t :as text)
             (concept :z/g :the z.d/g :as natural) (concept :z/c :the z.d.c :as {{text {kind}}}) (concept :z/k :the z.d/k :as natural)
             (concept :z/won :the z.d/won :as {asked}) (concept :z/open :the z.d/open :as {asked}) (concept :z/top :the z.d/top :as {asked})")];
        for _ in 0..1 + rng.n(3) { program.push(GIVES[rng.n(GIVES.len())].into()); }
        for _ in 0..1 + rng.n(2) { program.push(ENTRIES[rng.n(ENTRIES.len())].into()); }
        if rng.n(2) == 0 { program.push("(rule (deduce (?e :z/k (count ?v))) (?e :z/b* ?v))".into()); }
        for _ in 0..rng.n(4) { program.push(BLANKS[rng.n(BLANKS.len())].into()); }
        let mut asks = Vec::new();
        for at in 0..6 {
            let (body, says) = ASKS[rng.n(ASKS.len())];
            let _ = says;
            // A row says its first premise alone: say the lookup's in one run.
            let body = match body.split_once(") (") {
                Some((first, rest)) if env("ZZ_SWAP", 0) > 0 && !rest.starts_with("unless") => format!("({rest} {first})"),
                _ => body.to_string(),
            };
            asks.push((at, format!("(select {body})")));
        }
        for text in &program {
            if env("ZZ_SAY", 0) > 0 { println!("ZS program {text}"); }
            if let Err(error) = book.submit(text).await {
                println!("ZR {seed} refused {text}: {}", format!("{error:#}").chars().take(160).collect::<String>());
            }
        }
        let peer = book.operator.clone();
        let mut live = Vec::new();
        for (at, ask) in &asks {
            match book.select(ask) {
                Ok(select) => match Live::new(book.branch.clone()).standing(select) {
                    Ok(standing) => live.push((*at, ask.clone(), standing, Vec::<String>::new())),
                    Err(error) => println!("ZR {seed} no live {ask}: {error}"),
                },
                Err(error) => println!("ZR {seed} no ask {ask}: {}", format!("{error:#}").chars().take(160).collect::<String>()),
            }
        }
        let value = |rng: &mut Rng, kind: &str| match kind {
            "natural" => format!("{}", rng.n(4)),
            "float" => ["1.0", "0.0", "1.5", "2.0"][rng.n(4)].to_string(),
            "entity" => format!("e:{}", rng.n(5)),
            _ => ["1", "1.0", "\"1\"", "-1", "0", "2", "e:1", "true"][rng.n(8)].to_string(),
        };
        for step in 0..10 {
            for _ in 0..1 + rng.n(4) {
                let e = rng.n(5);
                let (name, says) = match rng.n(9) {
                    0 | 1 => (":z/a*", value(&mut rng, asked)),
                    2 => (":z/b*", value(&mut rng, kind)),
                    3 | 4 => (":z/r*", value(&mut rng, kind)),
                    5 => (":z/o*", value(&mut rng, kind)),
                    6 => (":z/s*", format!("e:{}", rng.n(5))),
                    7 => (":z/t*", ["\"k\"", "\"j\""][rng.n(2)].to_string()),
                    _ => (":z/g", format!("{}", rng.n(2))),
                };
                let verb = if rng.n(4) == 0 { "retract" } else { "assert" };
                let place = if rng.n(5) == 0 { " :in :session" } else { "" };
                let fact = format!("({verb} (e:{e} {name} {says}{place}))");
                if env("ZZ_SAY", 0) > 0 { println!("ZS {step} {fact}"); }
                if let Err(error) = book.submit(&fact).await {
                    println!("ZR {seed} fact {fact}: {}", format!("{error:#}").chars().take(160).collect::<String>());
                }
            }
            for (at, ask, live, current) in &mut live {
                let polled = live.poll(&peer).await;
                let anew = book.submit(ask).await;
                reads += 1;
                match (polled, anew) {
                    (Ok(polled), Ok(anew)) => {
                        if let Some(polled) = polled {
                            *current = polled.iter().map(ToString::to_string).collect();
                            current.sort();
                        }
                        let mut anew = anew.0;
                        anew.sort();
                        rows += anew.len();
                        println!("ZZ {seed} {step} {at} {anew:?}");
                        if *current != anew {
                            stale += 1;
                            println!("ZL {seed} {step} {at} {ask}\n   live {current:?}\n   anew {anew:?}");
                        }
                    }
                    (polled, anew) => {
                        failed += 1;
                        println!("ZZ {seed} {step} {at} failed {:?} {:?}", polled.err().map(|e| e.to_string()), anew.err().map(|e| e.to_string()));
                    }
                }
            }
        }
    }
    println!("ZSUM reads {reads} rows {rows} stale {stale} failed {failed}");
    Ok(())
}
