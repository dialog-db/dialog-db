//! The election and determination table of
//! `design/notation-integration.md` §3, "What a read elects", one test a
//! row. Each asserts what the read answers (after a second layer's or a
//! second replica's value where that applies) and what follows for a
//! view's row: a value the read elects one of is not part of the row's
//! identity, so a change of it is an `Edit::Set` in place, and a second
//! value written concurrently never makes a subscription fail.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result, bail};
use dialog_notation::live::Live;
use dialog_notation::view::leveled::Leveled;
use dialog_notation::view::mount::{Edit, Mount};
use dialog_notation::view::shape::{ShapeError, Subscription, ValueHost};
use dialog_notation::{Analyzer, Error, Step, check, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_query::ConceptConclusion;
use dialog_repository::{Branch, LayerDeclaration, LayerType, Stack};
use dialog_storage::provider::storage::VolatileSpace;

type Operator = Peer<VolatileSpace, Session>;

/// A replica: a branch, a stack over it with two durable layers,
/// `memory:a` and `memory:b`, and the analyzer of what was submitted.
struct Replica {
    operator: Operator,
    branch: Branch,
    stack: Stack,
    analyzer: Analyzer,
}

impl Replica {
    /// One replica, `text` installed.
    async fn open(text: &str) -> Result<Self> {
        let mut replicas = Self::open_many(&["main"], text).await?;
        replicas.pop().context("a replica")
    }

    /// A replica on each branch `names` names, of one repository, each
    /// with `text` installed.
    async fn open_many(names: &[&str], text: &str) -> Result<Vec<Self>> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let mut opened = Vec::new();
        for name in names {
            let branch = repo.branch(*name).open().perform(&operator).await?;
            branch
                .transaction()
                .assert(LayerDeclaration::new(
                    "memory:a".parse()?,
                    LayerType::Branch,
                ))
                .assert(LayerDeclaration::new(
                    "memory:b".parse()?,
                    LayerType::Branch,
                ))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            branch.refresh(&operator).await?;
            let stack = branch.stack().perform(&operator).await?;
            let mut replica = Replica {
                operator: operator.clone(),
                branch,
                stack,
                analyzer: Analyzer::new()?.with_policies(dialog_html::policies()),
            };
            replica.write(text).await?;
            opened.push(replica);
        }
        Ok(opened)
    }

    /// `text` checked and committed through the stack.
    async fn write(&mut self, text: &str) -> Result<()> {
        let checked = check(&mut self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        let (transaction, _) = stage(self.stack.transaction(), &checked, &self.operator).await?;
        transaction
            .commit()
            .publish()
            .perform(&self.operator)
            .await?;
        self.branch.refresh(&self.operator).await?;
        Ok(())
    }

    /// The rows `select` answers, sorted.
    async fn rows(&self, select: &str) -> Result<Vec<String>> {
        Ok(self.warned(select).await?.0)
    }

    /// The rows `select` answers, sorted, and what is said of what its
    /// read left out.
    async fn warned(&self, select: &str) -> Result<(Vec<String>, Vec<String>)> {
        let checked = check(&mut self.analyzer.clone(), select);
        if let Some(refused) = checked.refusals().next() {
            bail!("{select}: {}", refused.message);
        }
        let mut rows = Vec::new();
        let answers = dialog_notation::answer(&self.stack, &checked, &self.operator).await;
        for form in answers.forms {
            let answered = form.answered?;
            rows.extend(answered.iter().map(ToString::to_string));
        }
        rows.sort();
        let warned = answers.diagnostics.into_iter();
        Ok((rows, warned.map(|warning| warning.message).collect()))
    }

    /// `select`, a select of a shaped rule's value, subscribed.
    fn watch(&self, select: &str) -> Result<Watched> {
        let subscription = check(&mut self.analyzer.clone(), select)
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Subscribed(subscription) => Some((**subscription).clone()),
                _ => None,
            })
            .with_context(|| format!("{select} is subscribed"))?;
        let leveled = Live::over(self.stack.clone()).watch(&subscription)?;
        let mount = Mount::new(leveled.chains().to_vec())?;
        let host = subscription.shaped.host();
        Ok(Watched {
            subscription,
            leveled,
            mount,
            host,
        })
    }

    /// This replica pulls `from`.
    async fn pull(&mut self, from: &Replica) -> Result<()> {
        self.branch
            .set_upstream(&from.branch)
            .perform(&self.operator)
            .await?;
        self.branch
            .pull(dialog_repository::Download::MinimalRanges)
            .perform(&self.operator)
            .await?;
        self.stack = self.branch.stack().perform(&self.operator).await?;
        Ok(())
    }
}

/// A subscription and the value its edits fold to.
struct Watched {
    subscription: Subscription,
    leveled: Leveled,
    mount: Mount,
    host: ValueHost,
}

impl Watched {
    /// The edits of what changed since the last poll, folded in.
    async fn poll(&mut self, replica: &Replica) -> Result<Vec<Edit>> {
        let frame = self.leveled.poll(&replica.operator).await?;
        let edits = self.mount.apply(frame)?;
        self.host.apply(&edits)?;
        Ok(edits)
    }

    /// The value the edits fold to.
    fn value(&self) -> String {
        self.host
            .value()
            .map(|value| value.to_string())
            .unwrap_or_default()
    }

    /// The identity of the repeat's rows.
    fn identity(&self) -> Vec<String> {
        self.subscription.shaped.parts[1].identity.clone()
    }
}

/// Whether every edit of `edits` sets a hole in place, and there is one.
fn set_in_place(edits: &[Edit]) -> bool {
    !edits.is_empty() && edits.iter().all(|edit| matches!(edit, Edit::Set { .. }))
}

/// The refusal `text` meets at the check, after `claims`.
fn refusal(text: &str) -> Result<Option<Error>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    Ok(check(&mut analyzer, text)
        .refusals()
        .find_map(|diagnostic| diagnostic.refusal.clone()))
}
//[allow(dead_code)]


const HEAD: &str = "(claim (:n/w* text) :app.n/w)
(claim (:n/v* text) :app.n/v)
(claim (:n/next* entity) :app.n/next)
(claim (:h/r* text) :demo.h/r)
";
const RULES: [&str; 3] = ["(deduce (?t :h/r* ?x) (?t :n/w* ?x IN))", "(deduce (?t :h/r* ?x) (?t :n/v* ?x IN))", "(deduce (?t :h/r* ?x) (?t :n/next* ?u IN) (?u :h/r* ?x IN))"];
const SELECTS: [&str; 1] = ["(select (?t :h/r* ?x))"];

struct Rng(u64);
impl Rng { fn next(&mut self, n: u64) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; (self.0 >> 11) % n } }

#[dialog_common::test]
async fn zz_random() -> Result<()> {
    let from: u64 = std::env::var("ZZ_FROM").ok().and_then(|v| v.parse().ok()).unwrap_or(1);
    let to: u64 = std::env::var("ZZ_TO").ok().and_then(|v| v.parse().ok()).unwrap_or(2);
    let (mut asked, mut wrong, mut rows, mut order, mut copies, mut full) = (0, 0, 0, 0, 0, 0);
    for seed in from..to {
        let mut rng = Rng(seed.wrapping_mul(0x9E3779B97F4A7C15) | 1);
        let place = ["", ":in _"][rng.next(2) as usize];
        let mut writes = Vec::new();
        let mut held: Vec<String> = Vec::new();
        for _ in 0..24 {
            if !held.is_empty() && rng.next(3) == 0 {
                let at = rng.next(held.len() as u64) as usize;
                writes.push(format!("(retract ({}))", held.remove(at)));
                continue;
            }
            let layer = ["", "", " :in :session", " :in memory:b", " :in :session"][rng.next(5) as usize];
            let t = rng.next(5);
            let fact = match rng.next(3) {
                0 => format!("n:{t} :n/next* n:{}", rng.next(5)),
                1 => format!("n:{t} :n/w* \"v{}\"", rng.next(3)),
                _ => format!("n:{t} :n/v* \"v{}\"", rng.next(3)),
            };
            if held.iter().any(|h| h.starts_with(&format!("{fact} :in")) || *h == fact) { copies += 1; }
            let fact = format!("{fact}{layer}");
            if !held.contains(&fact) { held.push(fact.clone()); }
            writes.push(format!("(assert ({fact}))"));
        }
        let mut per: Vec<Vec<Vec<String>>> = Vec::new();
        for turn in 0..2usize {
            let mut rules: Vec<String> = RULES.iter().map(|r| r.replace(" IN", if place.is_empty() { "" } else { " :in _" })).collect();
            if turn == 1 && std::env::var("ZZ_SAME").is_err() { rules.reverse(); }
            let program = format!("{HEAD}{}", rules.join("\n"));
            let mut replica = Replica::open(Box::leak(program.into_boxed_str())).await?;
    let one = {
                let checked = check(&mut replica.analyzer.clone(), SELECTS[0]);
                let mut query = checked
                    .steps()
                    .iter()
                    .find_map(|step| match step {
                        Step::Query(query) => Some(query.select.clone()),
                        _ => None,
                    })
                    .context("a query")?;
                let mut shape = serde_json::to_value(&query.predicate)?;
                for field in shape["with"]
                    .as_object_mut()
                    .context("fields")?
                    .values_mut()
                {
                    field["cardinality"] = "one".into();
                }
                query.predicate = serde_json::from_value(shape)?;
                query
            };
            let said = |rows: &[ConceptConclusion]| {
                let mut said: Vec<String> = rows
                    .iter()
                    .map(|row| format!("{} {:?}", row.entity(), row.view("r")))
                    .collect();
                said.sort();
                said
            };


            let mut elected = replica.stack.subscription(one.clone());
            elected.poll(&replica.operator).await?;
            let mut seen = Vec::new();
            for (nth, write) in writes.iter().enumerate() {
                replica.write(write).await?;
                elected.poll(&replica.operator).await?;
                let mut fresh = replica.stack.subscription(one.clone());
                fresh.poll(&replica.operator).await?;
                let (kept, now) = (said(elected.results()), said(fresh.results()));
                asked += 1; rows += now.len();
                if kept != now {
                    wrong += 1;
                    if wrong <= 4 { println!("ZZ WRONG seed {seed} turn {turn} after {nth} {write}\n kept {kept:?}\n fresh {now:?}\n {:?}", &writes[..=nth]); }
                }
                seen.push(now);
            }
            full += elected.recomputes();
            per.push(seen);
        }
        if per[0] != per[1] { order += 1; let at = (0..per[0].len()).find(|at| per[0][*at] != per[1][*at]).unwrap(); println!("ZZ ORDER seed {seed} place {place:?} at {at}\n {:?}\n {:?}\n {:?}", per[0][at], per[1][at], &writes[..=at]); }
    }
    println!("ZZ asked {asked} rows {rows} wrong {wrong} order-dependent programs {order} second copies {copies} full evaluations {full}");
    Ok(())
}

#[dialog_common::test]
async fn zz_cost() -> Result<()> {
    let program: &'static str = Box::leak(format!("{HEAD}{}", RULES.join("\n").replace(" IN", "")).into_boxed_str());
    for size in [125, 250, 500, 1000] {
      for (name, beside) in [("primary", "(assert (n:0 :n/v* \"s\"))"), ("session", "(assert (n:0 :n/v* \"s\" :in :session))")] {
        let mut replica = Replica::open(program).await?;
    let one = {
            let checked = check(&mut replica.analyzer.clone(), SELECTS[0]);
            let mut query = checked
                .steps()
                .iter()
                .find_map(|step| match step {
                    Step::Query(query) => Some(query.select.clone()),
                    _ => None,
                })
                .context("a query")?;
            let mut shape = serde_json::to_value(&query.predicate)?;
            for field in shape["with"]
                .as_object_mut()
                .context("fields")?
                .values_mut()
            {
                field["cardinality"] = "one".into();
            }
            query.predicate = serde_json::from_value(shape)?;
            query
        };
        let said = |rows: &[ConceptConclusion]| {
            let mut said: Vec<String> = rows
                .iter()
                .map(|row| format!("{} {:?}", row.entity(), row.view("r")))
                .collect();
            said.sort();
            said
        };


        let _ = &said;
        let mut text = format!("(assert (n:0 :n/w* \"v\")) {beside}");
        for at in 1..size { text += &format!("(assert (n:{at} :n/next* n:{}))", at - 1); }
        replica.write(&text).await?;
        let mut elected = replica.stack.subscription(one.clone());
        elected.poll(&replica.operator).await?;
        let mut times: [Vec<f64>; 2] = [Vec::new(), Vec::new()];
        for _ in 0..15 {
            for (slot, write) in ["(assert (n:9000 :n/next* n:0))", "(retract (n:9000 :n/next* n:0))"].iter().enumerate() {
                replica.write(write).await?;
                eprintln!("ZZT == {name} {write} {size}"); let from = std::time::Instant::now();
                elected.poll(&replica.operator).await?;
                eprintln!("ZZT poll {:?}", from.elapsed()); times[slot].push(from.elapsed().as_secs_f64() * 1e3);
            }
        }
        for t in &mut times { t.sort_by(f64::total_cmp); }
        println!("COST {size} {name}: add {:.1} ms, retract {:.1} ms, rows {}", times[0][7], times[1][7], elected.results().len());
      }
    }
    Ok(())
}
