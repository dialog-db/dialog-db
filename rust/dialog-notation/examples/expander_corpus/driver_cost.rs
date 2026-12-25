//! What the driver costs on the rules and forms `measure.rs` measures the
//! old expander by.
//!
//! Like `driver.rs` this is not built where it stands. On a branch that
//! has the driver, make it an example of its own beside this directory,
//!
//! ```sh
//! cp rust/dialog-notation/examples/expander_corpus/driver_cost.rs \
//!   rust/dialog-notation/examples/
//! cargo build -p dialog-notation --features repository --example driver_cost
//! valgrind --tool=callgrind --collect-atstart=no --toggle-collect='*step_later*' \
//!   target/debug/examples/driver_cost 400 later
//! ```
//!
//! The steps are `read`, `first`, `later`, `again`, `greet` and `together`.
//! `later` asks about one form a call, as a document typed form by form
//! does, each of a word not asked about before while there are such;
//! `again` asks so of words that were asked about; and `together` asks
//! about all forms in one call.

use std::hint::black_box;
use std::time::Instant;

use anyhow::{Context, Result};
use dialog_notation::syntax_rules::Rules;
use dialog_notation::{Syntax, read};
use dialog_peer::helpers::test_session_with_peer;
use tokio::runtime::{Builder, Runtime};

/// `app/do` of the corpus, and the forms over it.
const CORE_FORM: &str = r#"
(claim (:app.do/assert* any) :app.do.form/assert)
(claim (:app.do/retract* any) :app.do.form/retract)
(claim (:app.do/writes* boolean) :app.do.form/writes)
(concept (?f :app.do/assert* ?fact)
  (?f :syntax/form `(app/do {:effect #{... ?effects} ... _}))
  (?effects collection/member ?effect)
  (?effect = `(assert ?fact)))
(concept (?f :app.do/retract* ?fact)
  (?f :syntax/form `(app/do {:effect #{... ?effects} ... _}))
  (?effects collection/member ?effect)
  (?effect = `(retract ?fact)))
(concept (?f :app.do/writes* true) (?f :app.do/assert* _))
(concept (?f :app.do/writes* true) (?f :app.do/retract* _))
(concept (?f :syntax/induction* `(induce {:when #{... ?premise} :assert ?asserts :retract ?retracts}))
  (?f :syntax/form `(app/do {:when (option #{... ?premise}) ... _}))
  (?f :app.do/writes* true)
  (?f :app.do/assert* (distinct ?asserts))
  (?f :app.do/retract* (distinct ?retracts)))
"#;

/// The rule of the `at`th word: one pattern and one template, to an
/// `app/do`.
fn rule(at: usize) -> String {
    format!(
        "(concept (?f :syntax/expansion* `(app/do {{:effect #{{(assert ?fact)}} :when #{{... ?premise}}}}))
           (?f :syntax/form `(many/w{at} ?fact ... ?premise)))\n"
    )
}

/// A use of the `at`th word, distinct by `nth`.
fn usage(at: usize, nth: usize) -> Result<Syntax> {
    let text = format!("(many/w{at} (?i :item/tag* ?n) (?i :item/name ?n) (?i :item/batch {nth}))");
    let form = read(&text)?;
    Ok(Syntax::try_from(form.first().context("a form")?)?)
}

/// The guide's `app/greet`: one step to a core form.
const GREET: &str = "(concept (?f :syntax/expansion* `(assert (?who :app/greeting ?text)))
  (?f :syntax/form `(app/greet ?who ?text)))\n";

fn greeting(nth: usize) -> Result<Syntax> {
    let form = read(&format!("(app/greet person:ada \"Hello {nth}\")"))?;
    Ok(Syntax::try_from(form.first().context("a form")?)?)
}

/// The rules read and compiled.
#[inline(never)]
fn step_read(text: &str) -> Result<Rules> {
    Ok(Rules::read(black_box(text))?)
}

macro_rules! step {
    ($name:ident) => {
        /// What `asked` does, under a name of its own for callgrind.
        #[inline(never)]
        fn $name(runtime: &Runtime, asked: impl Future<Output = ()>) {
            runtime.block_on(asked);
        }
    };
}
step!(step_first);
step!(step_later);
step!(step_again);
step!(step_together);
step!(step_greet);

/// `forms` expanded, `each` of them a call.
macro_rules! expand {
    ($rules:ident, $forms:ident, $each:expr, $env:ident) => {
        async {
            for forms in $forms.chunks($each) {
                let expanded = $rules.expand(forms, &$env).await.expect("a round");
                for form in black_box(expanded) {
                    form.expect("an expansion");
                }
            }
        }
    };
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let count: usize = args.first().context("how many rules")?.parse()?;
    let only = args.get(1).map(String::as_str);
    let later: usize = args.get(2).map_or(Ok(100), |given| given.parse())?;
    let runtime = Builder::new_current_thread().enable_all().build()?;
    let (operator, _profile) = runtime.block_on(test_session_with_peer());

    let mut text = format!("{CORE_FORM}{GREET}");
    (0..count).for_each(|at| text.push_str(&rule(at)));
    let started = Instant::now();
    let rules = step_read(&text)?;
    let told = |what: &str, units: usize, started: Instant| {
        let each = started.elapsed().as_secs_f64() * 1e6 / units as f64;
        println!("{what} rules={count} units={units} us_each={each:.1}");
    };
    told("read", count, started);

    let run = |what: &str| only.is_none_or(|only| only == what);
    let first = [usage(0, 0)?];
    let used = |from: usize| {
        (from..from + later)
            .map(|nth| usage((nth * 7 + 1) % count, nth))
            .collect::<Result<Vec<_>>>()
    };
    let greetings = (0..later).map(greeting).collect::<Result<Vec<_>>>()?;
    let started = Instant::now();
    step_first(&runtime, expand!(rules, first, 1, operator));
    told("first", 1, started);
    if run("later") {
        let forms = used(1)?;
        let started = Instant::now();
        step_later(&runtime, expand!(rules, forms, 1, operator));
        told("later", later, started);
    }
    if run("again") {
        let asked = |from: usize| {
            (from..from + later)
                .map(|nth| usage(nth % 8, nth))
                .collect::<Result<Vec<_>>>()
        };
        let before = asked(1)?;
        runtime.block_on(expand!(rules, before, 1, operator));
        let forms = asked(later + 1)?;
        let started = Instant::now();
        step_again(&runtime, expand!(rules, forms, 1, operator));
        told("again", later, started);
    }
    if run("greet") {
        let started = Instant::now();
        step_greet(&runtime, expand!(rules, greetings, 1, operator));
        told("greet", later, started);
    }
    if run("together") {
        let forms = used(later + 1)?;
        let started = Instant::now();
        step_together(&runtime, expand!(rules, forms, forms.len(), operator));
        told("together", later, started);
    }
    Ok(())
}
