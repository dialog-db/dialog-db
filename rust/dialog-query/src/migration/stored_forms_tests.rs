//! Every form of rule and effect 0.5.0 can store, as it stored it, against the
//! same rule written today (#2453). `fixtures/README.md` says how the bodies
//! were captured.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result, ensure};
use dialog_common::time::Instant;
use serde::Deserialize;
use serde_json::Value as Json;

use super::{EarlierReads, Rewritten, SizedFloat, Unmapped, concept_identity_v1_of, rewrite_body};
use crate::rule::{DeductiveRuleDescriptor, InductiveRuleDescriptor};
use crate::{DeductiveRule, InductiveRule};

#[derive(Deserialize)]
struct Stored {
    form: String,
    rule: Json,
    head: String,
    body: String,
}

/// A rule or an effect: its identity, its body, and the entity 0.5.0 gave the
/// concept it concludes.
#[derive(Debug)]
struct Rule {
    this: String,
    body: Vec<u8>,
    head: String,
}

impl Rule {
    /// The rule `body` holds, whose head read as `reads` says. One that no
    /// definition says is read as well, which an upgrade reports by its name.
    fn decode(effect: bool, body: &[u8], reads: &EarlierReads) -> Result<Rule, String> {
        let (this, body, conclusion) = if effect {
            let rule = match InductiveRule::read_unstored(body) {
                Some(rule) => rule,
                None => InductiveRule::decode(body)?,
            };
            (rule.this(), rule.encode(), rule.conclusion().clone())
        } else {
            let rule = match DeductiveRule::read_unstored(body) {
                Some(rule) => rule,
                None => DeductiveRule::decode(body)?,
            };
            (rule.this(), rule.encode(), rule.conclusion().clone())
        };
        Ok(Rule {
            this: this.to_string(),
            body,
            head: concept_identity_v1_of(&conclusion, reads).to_string(),
        })
    }
}

/// What became of a stored body.
enum Read {
    Carried(Rule),
    Unmapped(Vec<Unmapped>),
    Undecodable(String),
}

impl Stored {
    fn all() -> Result<Vec<Stored>> {
        let stored = include_str!("fixtures/v0.5.0-rule-forms.json");
        Ok(serde_json::from_str(stored)?)
    }

    fn effect(&self) -> bool {
        self.rule.get("deduce").is_none()
    }

    fn bytes(&self) -> Result<Vec<u8>> {
        (0..self.body.len())
            .step_by(2)
            .map(|at| Ok(u8::from_str_radix(&self.body[at..at + 2], 16)?))
            .collect()
    }

    fn read(&self) -> Result<Read> {
        let stored = self.bytes()?;
        let body = match rewrite_body(&stored).map_err(anyhow::Error::msg)? {
            Rewritten::Rewritten(body) => body,
            Rewritten::Unchanged => stored.clone(),
            Rewritten::Unmapped(why) => return Ok(Read::Unmapped(why)),
        };
        let reads = EarlierReads::of_head(&stored);
        Ok(match Rule::decode(self.effect(), &body, &reads) {
            Ok(rule) => Read::Carried(rule),
            Err(error) => Read::Undecodable(error),
        })
    }

    /// The rule as it is written today, read from what is stored of it.
    fn today(&self) -> Result<Rule> {
        let body = if self.effect() {
            let rule: InductiveRuleDescriptor = serde_json::from_value(self.rule.clone())?;
            rule.compile_undefined()?.encode()
        } else {
            let rule: DeductiveRuleDescriptor = serde_json::from_value(self.rule.clone())?;
            rule.compile_unstored()?.encode()
        };
        let reads = EarlierReads::of_head(&self.bytes()?);
        Rule::decode(self.effect(), &body, &reads).map_err(anyhow::Error::msg)
    }
}

/// Why a form is not carried.
#[derive(Debug, PartialEq)]
enum Left {
    /// A chain of relations, which nothing reads now.
    Chain,
    /// A premise over a keyed collection under a pick that ranks: no field
    /// picks over one. 0.5.0 took one entry of the whole collection, where
    /// its own documentation says one for each key. A head that picks is
    /// carried without the pick, since it concluded every value.
    Pick(&'static str),
    /// 0.5.0 wrote the variable a head names its layer by under a name no
    /// premise binds, and concluded without the layer.
    HeadLayer,
    /// A variable a field binds that is said to be missing at times, which a
    /// head that needs a value is refused for.
    Maybe,
    /// No definition says it, though the engine runs it: `unless` a fact in
    /// each layer with no layer bound, and a type narrower than a name of one.
    /// 0.5's notation writes neither, so only a rule made in Rust is one.
    Undefined(&'static str),
}

/// The types no definition has a word for, as the forms name them.
const NARROW: [&str; 11] = [
    "several",
    "maybe",
    "domain",
    "prefix",
    "name position",
    "name symbol",
    "view",
    "conforming",
    "at least",
    "between",
    "at most text",
];

/// Why `form` is not carried, or `None` where it is.
fn left(form: &str) -> Option<Left> {
    let named: Vec<&str> = form.split(", ").collect();
    let place = named.last().copied().unwrap_or_default();
    let head = ["concluded", "asserted", "retracted"].contains(&place);
    let ranked = matches!(named[0], "dictionary" | "sequence") && !head;
    match named.as_slice() {
        [chain, ..] if chain.starts_with("chain") => Some(Left::Chain),
        [_, "in any layer", ..] if head => Some(Left::HeadLayer),
        [_, "max" | "listed max", _] if ranked => Some(Left::Pick("max")),
        [_, "min", _] if ranked => Some(Left::Pick("min")),
        [_, "top" | "listed", _] if ranked => Some(Left::Pick("top")),
        ["variable typed maybe"] => Some(Left::Maybe),
        [_, "in any layer", .., "under unless"] => {
            Some(Left::Undefined("binds no variable to the layer"))
        }
        ["type test", narrow] if NARROW.contains(narrow) => {
            Some(Left::Undefined("there is no word for the type"))
        }
        [typed]
            if typed
                .strip_prefix("variable typed ")
                .is_some_and(|narrow| NARROW.contains(&narrow)) =>
        {
            Some(Left::Undefined("there is no word for the type"))
        }
        _ => None,
    }
}

/// Each form is the rule written today, to the byte and by its identity, and
/// the concept it concludes keeps the name 0.5.0 gave it; or it is one of the
/// few that are left, with why.
#[dialog_common::test]
fn it_reads_every_form_0_5_stores_as_the_rule_written_today() -> Result<()> {
    let forms = Stored::all()?;
    let (mut carried, mut kept) = (0, 0);
    for stored in &forms {
        let form = &stored.form;
        match (stored.read()?, left(form)) {
            (Read::Carried(rule), None) => {
                let today = stored.today().with_context(|| form.clone())?;
                let same = rule.this == today.this && rule.body == today.body;
                ensure!(same, "{form}: {rule:?}, not {today:?}");
                ensure!(rule.head == stored.head, "{form}: {}", rule.head);
                carried += 1;
            }
            (Read::Unmapped(why), Some(Left::Chain)) => {
                let chain = matches!(why.as_slice(), [Unmapped::Chain { relations }] if relations.len() == 2);
                ensure!(chain, "{form}: {why:?}");
                kept += 1;
            }
            (Read::Unmapped(why), Some(Left::Pick(expected))) => {
                let named = |the: &str| ["k.d/[symbol]", "k.d/[position]"].contains(&the);
                let picked = matches!(why.as_slice(), [Unmapped::Pick { the, pick }] if named(the) && pick == expected);
                ensure!(picked, "{form}: {why:?}");
                kept += 1;
            }
            (Read::Unmapped(why), Some(Left::HeadLayer)) => {
                let lost =
                    matches!(why.as_slice(), [Unmapped::Layer { variable }] if variable == "l");
                ensure!(lost, "{form}: {why:?}");
                kept += 1;
            }
            (Read::Undecodable(why), Some(Left::Maybe)) => {
                ensure!(why.contains("is optional"), "{form}: {why}");
                kept += 1;
            }
            (Read::Undecodable(why), Some(Left::Undefined(expected))) => {
                ensure!(why.contains(expected), "{form}: {why}");
                kept += 1;
            }
            (Read::Carried(_), Some(left)) => anyhow::bail!("{form} is carried, not {left:?}"),
            (Read::Unmapped(why), _) => anyhow::bail!("{form}: {why:?}"),
            (Read::Undecodable(why), _) => anyhow::bail!("{form}: {why}"),
        }
    }
    assert_eq!((carried, kept), (570, 112));
    Ok(())
}

/// The old name of what a rule concludes is read off its head alone: a premise
/// that read the same relation through another float does not change it.
#[dialog_common::test]
fn it_reads_the_earlier_reads_of_a_head_off_the_head() -> Result<()> {
    let float = |kind: &str| serde_json::json!({ "with": { "v": { "the": "x/v", "as": kind } } });
    let bound =
        serde_json::json!({ "this": { "?": { "name": "this" } }, "v": { "?": { "name": "v" } } });
    let rule = serde_json::json!({
        "deduce": float("float:64"),
        "when": [{ "assert": float("float:32"), "where": bound }],
    });
    let held = EarlierReads::default().with("x/v", SizedFloat::Double);
    for body in [
        rule.clone(),
        serde_json::json!({ "format": 3, "rule": rule }),
    ] {
        let body = serde_ipld_dagcbor::to_vec(&body)?;
        assert_eq!(EarlierReads::of_head(&body), held);
    }
    Ok(())
}

/// Looking for the layers a head names costs what the body is long, and not
/// the product of the layers and the variables: a peer writes the body, and it
/// is read in the commit after a pull. The same body without its layers is
/// what it is held against, and the product was over thirty times that.
#[dialog_common::test]
fn it_reads_a_body_of_many_layers_in_about_the_time_of_one_of_none() -> Result<()> {
    const FIELDS: usize = 40_000;
    let body = |layers: bool| {
        let variable = |name: String| serde_json::json!({ "?": { "name": name } });
        let mut head = serde_json::Map::new();
        let mut bound = serde_json::Map::new();
        for at in 0..FIELDS {
            let mut field = serde_json::json!({ "the": format!("x/f{at}"), "as": "text:" });
            if layers {
                field["in"] = variable(format!("l{at}"));
            }
            head.insert(format!("f{at}"), field);
            bound.insert(format!("f{at}"), variable(format!("l{at}")));
        }
        serde_ipld_dagcbor::to_vec(&serde_json::json!({ "format": 3, "rule": {
            "deduce": { "with": head },
            "when": [{ "assert": { "with": {} }, "where": bound }],
        } }))
    };
    let quickest = |body: &[u8]| -> Result<_> {
        let mut quickest = None;
        for _ in 0..3 {
            let start = Instant::now();
            let read = rewrite_body(body).map_err(anyhow::Error::msg)?;
            let took = start.elapsed();
            ensure!(
                !matches!(read, Rewritten::Unmapped(_)),
                "every layer is bound"
            );
            quickest = Some(quickest.map_or(took, |least| took.min(least)));
        }
        quickest.context("it ran")
    };
    let (none, many) = (quickest(&body(false)?)?, quickest(&body(true)?)?);
    ensure!(many < none * 15, "{many:?} with layers, {none:?} without");
    Ok(())
}
