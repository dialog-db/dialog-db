//! Every form of rule and effect 0.5.0 can store, as it stored it, against the
//! same rule written today (#2453). `fixtures/README.md` says how the bodies
//! were captured.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result, ensure};
use serde::Deserialize;
use serde_json::Value as Json;

use super::{Rewritten, SizedFloats, Unmapped, concept_identity_v1_of, rewrite_body};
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
    /// The rule `body` holds, whose head read through `floats`.
    fn decode(effect: bool, body: &[u8], floats: &SizedFloats) -> Result<Rule, String> {
        let (this, body, conclusion) = if effect {
            let rule = InductiveRule::decode(body)?;
            (rule.this(), rule.encode(), rule.conclusion().clone())
        } else {
            let rule = DeductiveRule::decode(body)?;
            (rule.this(), rule.encode(), rule.conclusion().clone())
        };
        Ok(Rule {
            this: this.to_string(),
            body,
            head: concept_identity_v1_of(&conclusion, floats).to_string(),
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
        let floats = SizedFloats::of_head(&stored);
        Ok(match Rule::decode(self.effect(), &body, &floats) {
            Ok(rule) => Read::Carried(rule),
            Err(error) => Read::Undecodable(error),
        })
    }

    /// The rule as it is written today, read from what is stored of it.
    fn today(&self) -> Result<Rule> {
        let body = if self.effect() {
            let rule: InductiveRuleDescriptor = serde_json::from_value(self.rule.clone())?;
            rule.compile()?.encode()
        } else {
            let rule: DeductiveRuleDescriptor = serde_json::from_value(self.rule.clone())?;
            rule.compile()?.encode()
        };
        let floats = SizedFloats::of_head(&self.bytes()?);
        Rule::decode(self.effect(), &body, &floats).map_err(anyhow::Error::msg)
    }
}

/// Why a form is not carried.
#[derive(Debug, PartialEq)]
enum Left {
    /// A chain of relations, which nothing reads now.
    Chain,
    /// A keyed collection under a pick that ranks what one key holds.
    Pick(&'static str),
    /// 0.5.0 wrote the variable a head names its layer by under a name the
    /// body does not bind, and concluded without the layer.
    HeadLayer,
    /// A variable a field binds that is said to be missing at times, which a
    /// head that needs a value is refused for.
    Maybe,
}

/// Why `form` is not carried, or `None` where it is.
fn left(form: &str) -> Option<Left> {
    let named: Vec<&str> = form.split(", ").collect();
    let collection = matches!(named[0], "dictionary" | "sequence");
    match named.as_slice() {
        [chain, ..] if chain.starts_with("chain") => Some(Left::Chain),
        [
            _,
            "in any layer",
            ..,
            "concluded" | "asserted" | "retracted",
        ] => Some(Left::HeadLayer),
        [_, "max" | "listed max", _] if collection => Some(Left::Pick("max")),
        [_, "min", _] if collection => Some(Left::Pick("min")),
        [_, "top" | "listed", _] if collection => Some(Left::Pick("top")),
        ["variable typed maybe"] => Some(Left::Maybe),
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
            (Read::Undecodable(why), Some(Left::HeadLayer)) => {
                ensure!(why.contains("bindings l are not bound"), "{form}: {why}");
                kept += 1;
            }
            (Read::Undecodable(why), Some(Left::Maybe)) => {
                ensure!(why.contains("is optional"), "{form}: {why}");
                kept += 1;
            }
            (Read::Carried(_), Some(left)) => anyhow::bail!("{form} is carried, not {left:?}"),
            (Read::Unmapped(why), _) => anyhow::bail!("{form}: {why:?}"),
            (Read::Undecodable(why), _) => anyhow::bail!("{form}: {why}"),
        }
    }
    assert_eq!((carried, kept), (567, 115));
    Ok(())
}
