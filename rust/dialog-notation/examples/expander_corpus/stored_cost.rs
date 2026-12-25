//! What a document costs that uses rules a branch stores
//! (`syntax_rules::check_on`).
//!
//! ```sh
//! cargo build -p dialog-notation --example expander_corpus
//! # a document of 20 stored words, checked three times
//! target/debug/examples/expander_corpus stored 100 20
//! # the checks after the first alone
//! valgrind --tool=callgrind --collect-atstart=no --toggle-collect='*step_check*' \
//!   target/debug/examples/expander_corpus stored 100 20
//! ```
//!
//! The document is `none`, no stored word; a number, as many words, one form
//! each; `chain`, one form whose expansion takes five rules one after
//! another; `spare`, one form that comes to a fact, by a word another rule of
//! which writes five that the document never comes to; or `sets`, documents of 20 other words each, to tell what the
//! rules held take. `step_first` is the first check and `step_check` those
//! after it.

use std::hint::black_box;
use std::time::Instant;

use anyhow::{Result, ensure};
use dialog_notation::syntax_rules::check_on;
use dialog_notation::{Analyzer, Checked, apply};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use tokio::runtime::{Builder, Runtime};

/// How many rules the chain takes.
const CHAIN: usize = 5;

/// The most words a document of these has a claim for.
const WORDS: usize = 20;

fn claims() -> String {
    (0..WORDS)
        .map(|at| format!("(claim (:app/r{at} text) :demo.app/r{at})\n"))
        .collect()
}

fn rules(count: usize) -> String {
    let taken = |word: String, made: String| {
        format!(
            "(deduce {{:when #{{(?f :syntax/form `({word} ?who ?what))}}
                       :assert #{{(?f :syntax/expansion* `{made})}}}})\n"
        )
    };
    let words = (0..count).map(|at| {
        let made = format!("(assert (?who :app/r{} ?what))", at % WORDS);
        taken(format!("app/w{at}"), made)
    });
    let chain = (0..CHAIN).map(|at| {
        let made = match at + 1 == CHAIN {
            true => "(assert (?who :app/r0 ?what))".into(),
            false => format!("(app/chain{} ?who ?what)", at + 1),
        };
        taken(format!("app/chain{at}"), made)
    });
    // A word with a second shape, which comes to words no document here uses.
    let spare = "(deduce {:when #{(?f :syntax/form `(app/spare ?who {:a ?what}))}
           :assert #{(?f :syntax/expansion* `(app/w1 ?who (app/w2 (app/w3 (app/w4 (app/w5 ?what))))))}})\n";
    let spare = [
        taken("app/spare".into(), "(assert (?who :app/r0 ?what))".into()),
        spare.into(),
    ];
    words.chain(chain).chain(spare).collect()
}

/// One form of each word of `words`.
fn uses(words: impl Iterator<Item = usize>) -> String {
    let form = |at| format!("(app/w{at} person:{at} \"hello\")\n");
    claims() + &words.map(form).collect::<String>()
}

macro_rules! step {
    ($name:ident) => {
        #[inline(never)]
        fn $name<T>(runtime: &Runtime, asked: impl Future<Output = T>) -> T {
            runtime.block_on(asked)
        }
    };
}
step!(step_store);
step!(step_first);
step!(step_check);

/// What this process holds in memory, in MB, where the platform says.
fn resident() -> f64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let line = status.lines().find(|line| line.starts_with("VmRSS"));
    let held = line.and_then(|line| line.split_whitespace().nth(1)?.parse::<f64>().ok());
    held.unwrap_or_default() / 1024.0
}

/// `count` rules stored, and the document `kind` checked over them.
pub fn run(count: usize, kind: &str) -> Result<()> {
    let runtime = Builder::new_current_thread().enable_all().build()?;
    let (env, branch) = runtime.block_on(async {
        let (env, peer) = test_session_with_peer().await;
        let repository = test_repo(&env, &peer).await;
        let branch = repository.branch("main").open().perform(&env).await?;
        anyhow::Ok((env, branch))
    })?;
    let mut author = Analyzer::new()?;
    let text = claims() + &rules(count);
    let started = Instant::now();
    step_store(&runtime, async {
        let checked = check_on(&author, &branch, &text, &env).await?;
        ensure!(checked.refusals().next().is_none(), "the rules are refused");
        apply(&mut author, &branch, &checked, &env).await?;
        Ok(())
    })?;
    let spent = |started: Instant| started.elapsed().as_secs_f64() * 1e3;
    println!("store rules={count} ms={:.1}", spent(started));

    let documents: Vec<String> = match kind {
        "none" => vec![claims() + "(assert (person:0 :app/r0 \"hello\"))"; 3],
        "chain" => vec![claims() + "(app/chain0 person:0 \"hello\")"; 3],
        "spare" => vec![claims() + "(app/spare person:0 \"hello\")"; 3],
        "sets" => (0..count / WORDS)
            .map(|set| uses(set * WORDS..(set + 1) * WORDS))
            .collect(),
        words => vec![uses(0..words.parse()?); 3],
    };
    let analyzer = Analyzer::new()?;
    for (round, text) in documents.iter().enumerate() {
        let check = check_on(&analyzer, &branch, black_box(text), &env);
        let started = Instant::now();
        let checked: Checked = match round {
            0 => step_first(&runtime, check),
            _ => step_check(&runtime, check),
        }?;
        let spent = spent(started);
        ensure!(
            checked.diagnostics().is_empty(),
            "{:?}",
            checked.diagnostics()
        );
        drop(checked);
        println!(
            "{kind} rules={count} round={round} ms={spent:.2} resident_mb={:.1}",
            resident()
        );
    }
    Ok(())
}
