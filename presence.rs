#![allow(deprecated, dead_code)]
//! Tonk's `space/presence`, the first listed case that holds, over two
//! replicas that write apart and pull. Each answer is compared with one worked
//! out from the facts the same replica reads. `presence SEEDS STEPS`.
use anyhow::{Context, Result, bail};
use dialog_notation::compiler::check;
use dialog_notation::live::{Live, Standing};
use dialog_notation::{Analyzer, Step, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::{Branch, Download, Stack};
use dialog_storage::provider::storage::VolatileSpace;

struct Replica {
    operator: Peer<VolatileSpace, Session>,
    branch: Branch,
    /// Another line of the repository, which holds nothing until
    /// [`sibling`](Replica::sibling).
    other: Branch,
    stack: Stack,
    analyzer: Analyzer,
}

impl Replica {
    async fn open(text: &str) -> Result<Self> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let other = repo.branch("other").open().perform(&operator).await?;
        let stack = branch.stack().perform(&operator).await?;
        let mut replica = Replica {
            operator,
            branch,
            other,
            stack,
            analyzer: Analyzer::new()?,
        };
        replica.write(text).await?;
        Ok(replica)
    }

    /// The other line, which has pulled what this one holds.
    async fn sibling(&self) -> Result<Self> {
        self.other
            .pull(Download::MinimalRanges)
            .from(&self.branch)
            .perform(&self.operator)
            .await?;
        Ok(Replica {
            operator: self.operator.clone(),
            branch: self.other.clone(),
            other: self.branch.clone(),
            stack: self.other.stack().perform(&self.operator).await?,
            analyzer: self.analyzer.clone(),
        })
    }

    async fn write(&mut self, text: &str) -> Result<()> {
        let checked = check(&self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        let (transaction, _) = stage(
            self.stack.transaction(),
            &self.analyzer,
            &checked,
            &self.operator,
        )
        .await?;
        transaction
            .commit()
            .publish()
            .perform(&self.operator)
            .await?;
        self.analyzer.applied(&checked);
        self.branch.refresh(&self.operator).await?;
        Ok(())
    }

    /// Pull what `other` holds into this line.
    async fn pull(&self, other: &Replica) -> Result<()> {
        self.branch
            .pull(Download::MinimalRanges)
            .from(&other.branch)
            .perform(&self.operator)
            .await?;
        self.branch.refresh(&self.operator).await?;
        Ok(())
    }

    /// The rows `select` answers asked anew, sorted.
    async fn rows(&self, select: &str) -> Result<Vec<String>> {
        let checked = check(&self.analyzer, select);
        let mut rows = Vec::new();
        for form in dialog_notation::answer(&self.stack, &checked, &self.operator)
            .await
            .forms
        {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
        rows.sort();
        Ok(rows)
    }

    /// `select`, kept current.
    fn keep(&self, select: &str) -> Result<Standing> {
        let query = check(&self.analyzer, select)
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Query(query) => Some((**query).clone()),
                _ => None,
            })
            .with_context(|| format!("{select} is kept"))?;
        Ok(Live::over(self.stack.clone()).standing(query)?)
    }

    /// The rows `kept` holds, `held` when a poll moved nothing.
    async fn poll(&self, kept: &mut Standing, held: &mut Vec<String>) -> Result<()> {
        if let Some(rows) = kept.poll(&self.operator).await? {
            *held = rows.iter().map(ToString::to_string).collect();
            held.sort();
        }
        Ok(())
    }
}

/// A small deterministic generator (xorshift64).
struct Random(u64);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}


const LIBRARY: &str = "(concept :space/subject :the demo.space/subject :as entity)
(concept :session/profile :the demo.session/profile :as entity)
(concept :replica/subject :the demo.replica/subject :as entity)
(concept :replica/profile :the demo.replica/profile :as entity)
(concept :replica/status :the demo.replica/status :as entity)
(concept :space/replicating :the demo.space/replicating :as boolean)
(concept :space/case :the demo.space/case :as {:rank natural :state entity})
(concept :space/picked :the demo.space/picked :as {:rank natural :state entity})
(concept :space/presence :the demo.space/presence :as [:seeding :replicating :replicated :remote])";
const RULES: [&str; 6] = [
    "(rule (deduce (?s :space/case* {:rank 0 :state :seeding})) (?s :space/subject ?u) (_ :session/profile ?p :in _)
       (?r :replica/subject ?u) (?r :replica/profile ?p) (?r :replica/status :blank))",
    "(rule (deduce (?s :space/case* {:rank 1 :state :replicating})) (?s :space/subject ?u) (_ :session/profile ?p :in _)
       (?m :replica/subject ?u :in _) (?m :space/replicating true :in _))",
    "(rule (deduce (?s :space/case* {:rank 2 :state :replicated})) (?s :space/subject ?u) (_ :session/profile ?p :in _)
       (?r :replica/subject ?u) (?r :replica/profile ?p))",
    "(rule (deduce (?s :space/case* {:rank 3 :state :remote})) (?s :space/subject ?u) (_ :session/profile ?p :in _))",
    "(rule (deduce (?s :space/picked {:rank (min ?r) :state ?c})) (?s :space/case* {:rank ?r :state ?c}))",
    "(rule (deduce (?s :space/presence ?c)) (?s :space/picked {:state ([:seeding :replicating :replicated :remote] ?c)}))",
];
const READ: &str = "(select (?s :space/presence ?c))";
const CASES: [&str; 4] = ["seeding", "replicating", "replicated", "remote"];

fn pair(row: &str) -> (String, String) {
    let row = row.trim_matches(|c| c == '(' || c == ')');
    let parts: Vec<&str> = row.split(' ').collect();
    (parts[0].into(), parts[2].into())
}

async fn expected(r: &Replica) -> Result<(Vec<String>, usize)> {
    let read = async |q: &str| -> Result<Vec<(String, String)>> {
        Ok(r.rows(q).await?.iter().map(|row| pair(row)).collect())
    };
    let mine = read("(select (?s :session/profile ?p :in :session))").await?;
    let subject = read("(select (?r :replica/subject ?p :in _))").await?;
    let stored = read("(select (?r :replica/subject ?p))").await?;
    let profile = read("(select (?r :replica/profile ?p))").await?;
    let status = read("(select (?r :replica/status ?p))").await?;
    let going = read("(select (?r :space/replicating ?p :in :session))").await?;
    let mut out = Vec::new();
    let mut several = 0;
    for (space, of) in read("(select (?s :space/subject ?p))").await? {
        let held: Vec<&String> = stored
            .iter()
            .filter(|(re, su)| {
                *su == of && profile.iter().any(|(e, p)| e == re && mine.iter().any(|m| m.1 == *p))
            })
            .map(|(re, _)| re)
            .collect();
        let holds = [
            held.iter().any(|re| status.iter().any(|(e, s)| e == *re && s == ":blank")),
            subject.iter().any(|(re, su)| *su == of && going.iter().any(|(e, _)| e == re)),
            !held.is_empty(),
            !mine.is_empty(),
        ];
        several += usize::from(holds.iter().filter(|h| **h).count() > 2);
        if let Some(first) = holds.iter().position(|h| *h) {
            out.push(format!("({space} :space/presence :{})", CASES[first]));
        }
    }
    out.sort();
    Ok((out, several))
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    let args: Vec<usize> = std::env::args().skip(1).map(|a| a.parse()).collect::<Result<_, _>>()?;
    let (seeds, steps) = (args[0], args[1]);
    for same in [true, false] {
        let (mut checks, mut wrong, mut several, mut pulls, mut apart) = (0, 0, 0, 0, 0);
        let mut seen = std::collections::BTreeMap::<String, usize>::new();
        for seed in 1..=seeds {
            let mut random = Random(seed as u64 * 7919);
            let mut ours = Replica::open(LIBRARY).await?;
            let mut order: Vec<&str> = RULES.to_vec();
            for i in (1..order.len()).rev() {
                order.swap(i, random.below(i + 1));
            }
            for rule in order {
                ours.write(rule).await?;
            }
            for i in 1..=2 {
                ours.write(&format!("(assert (sp:{i} :space/subject su:{i}))")).await?;
            }
            let mut theirs = ours.sibling().await?;
            ours.write("(assert (se:s :session/profile p:1 :in :session))").await?;
            theirs
                .write(&format!("(assert (se:s :session/profile p:{} :in :session))", if same { 1 } else { 2 }))
                .await?;
            let mut lines = [ours, theirs];
            let mut kept = [lines[0].keep(READ)?, lines[1].keep(READ)?];
            let mut held = [Vec::new(), Vec::new()];
            let mut log = Vec::new();
            for _ in 0..steps {
                let me = random.below(2);
                let p = if same { 1 } else { me + 1 };
                let i = random.below(2) + 1;
                let re = format!("re:{i}-{me}");
                let write = match random.below(8) {
                    0 | 1 => {
                        let (a, b) = lines.split_at_mut(1);
                        match me {
                            0 => a[0].pull(&b[0]).await?,
                            _ => b[0].pull(&a[0]).await?,
                        }
                        pulls += 1;
                        String::new()
                    }
                    2 => format!("(assert ({re} :replica/subject su:{i})) (assert ({re} :replica/profile p:{p})) (assert ({re} :replica/status :blank))"),
                    3 => format!("(assert ({re} :replica/status :initialized))"),
                    4 => format!("(retract ({re} :replica/subject su:{i}))"),
                    5 => format!("(retract ({re} :replica/status :blank))"),
                    6 => format!("(assert (mk:{i} :replica/subject su:{i} :in :session)) (assert (mk:{i} :space/replicating true :in :session))"),
                    _ => format!("(retract (mk:{i} :space/replicating true :in :session))"),
                };
                log.push(format!("{me}: {write}"));
                if !write.is_empty() {
                    lines[me].write(&write).await?;
                }
                let mut answers = Vec::new();
                for at in 0..2 {
                    lines[at].poll(&mut kept[at], &mut held[at]).await?;
                    let anew = lines[at].rows(READ).await?;
                    let (model, many) = expected(&lines[at]).await?;
                    checks += 1;
                    several += many;
                    for row in &model {
                        *seen.entry(pair(row).1).or_default() += 1;
                    }
                    if anew != model || held[at] != model {
                        wrong += 1;
                        if wrong < 3 {
                            println!("WRONG same={same} seed {seed} replica {at}\n model {model:?}\n anew {anew:?}\n live {:?}\n {log:#?}", held[at]);
                        }
                    }
                    answers.push(anew);
                }
                apart += usize::from(answers[0] != answers[1]);
            }
        }
        println!("one profile {same}: {checks} checks, {wrong} wrong, {pulls} pulls, a space with several cases {several} times, the two apart {apart} times, {seen:?}");
    }
    Ok(())
}
