//! The relations a text about syntax names, by the attributes its claims
//! keep them under, and the one spelling of a rule as its author wrote it.
//!
//! A relation's name is its author's to choose, and two names claimed at
//! one attribute are one relation to the engine. So wherever what a rule
//! reads is compared with what another concludes, and wherever a rule is
//! told from another, it is by attribute and not by name ([`Kept`]).

use std::collections::{BTreeMap, BTreeSet};

use dialog_query::rule::canonical::{Atom, labelling};

use dialog_corpus::tree::APPROVED_WITH;

use super::lower::{Conclusion, READ, READ_ATTRIBUTE};
use crate::phase::claim::APPROVED;
use crate::phase::{self, Claim};
use crate::primitive::{QUASIQUOTE, QUOTE};
use crate::{Error, Syntax};

/// What a relation is kept under: its attribute, and what else its claim
/// says of it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Under {
    the: String,
    /// The type of its value and how many of them a subject has.
    holds: String,
}

/// The relations the claims of a text name, each with what it is kept
/// under. A name claimed for several types is kept under several.
#[derive(Clone, Debug, Default)]
pub(super) struct Kept {
    claimed: BTreeMap<String, BTreeSet<Under>>,
}

impl Kept {
    /// The relations of the claims among `forms`. A claim that cannot be
    /// read is passed over: it is refused where it is compiled.
    pub(super) fn of<'a>(forms: impl IntoIterator<Item = &'a Syntax>) -> Kept {
        let mut claimed: BTreeMap<String, BTreeSet<Under>> = BTreeMap::new();
        for form in forms {
            if form.applies() != Some("concept") {
                continue;
            }
            // A use names it with a star or without, whichever the claim is
            // written with.
            for claim in (Claim::read(form).iter()).flat_map(Claim::names) {
                claimed.entry(claim.name).or_default().insert(Under {
                    the: claim.the,
                    holds: format!("{} {:?}", claim.value.form(), claim.cardinality),
                });
            }
        }
        Kept { claimed }
    }

    /// The attributes `relation` is kept under: the notation's own for a
    /// relation of its own a rule reads a conclusion by, those of its
    /// claims for any other, and its name for one no claim names.
    pub(super) fn attributes<'a>(&'a self, relation: &'a str) -> Vec<&'a str> {
        if relation == READ {
            return vec![READ_ATTRIBUTE];
        }
        if let Some(conclusion) = Conclusion::of(relation) {
            return vec![conclusion.attribute()];
        }
        match self.claimed.get(relation) {
            Some(under) => under.iter().map(|under| under.the.as_str()).collect(),
            None if relation == APPROVED => vec![APPROVED_WITH],
            None => vec![relation],
        }
    }

    /// The names the claims keep under the attribute `the`.
    pub(super) fn named(&self, the: &str) -> impl Iterator<Item = &str> {
        self.claimed
            .iter()
            .filter(move |(_, under)| under.iter().any(|under| under.the == the))
            .map(|(name, _)| name.as_str())
    }

    /// Whether `relation` is one a rule reads which rule concluded by.
    pub(super) fn reads_origin(&self, relation: &str) -> bool {
        self.attributes(relation).contains(&READ_ATTRIBUTE)
    }

    /// The attribute of the notation's own that `relation` is kept under,
    /// of those a rule reads what other rules concluded by: which rule
    /// concluded ([`READ`]), or what was concluded, by the relation it
    /// was concluded by. A rule that reads one is asked after the others.
    pub(super) fn reads_concluded<'a>(&'a self, relation: &'a str) -> Option<&'a str> {
        self.attributes(relation).into_iter().find(|the| {
            *the == READ_ATTRIBUTE
                || Conclusion::ALL
                    .into_iter()
                    .any(|conclusion| conclusion.attribute() == *the)
        })
    }

    /// How a spelling writes `relation`: by what it is kept under.
    fn spelled(&self, relation: &str) -> String {
        match self.claimed.get(relation) {
            Some(under) if self.reads_concluded(relation).is_none() => under
                .iter()
                .map(|under| format!("<{} {}>", under.the, under.holds))
                .collect(),
            _ => self
                .attributes(relation)
                .iter()
                .map(|the| format!("<{the}>"))
                .collect(),
        }
    }
}

/// A form of a rule as its spelling is made of it.
enum Node {
    /// What holds no variable.
    Text(String),
    Variable(String),
    /// Parts in order.
    Run(Vec<Node>),
    /// The members of a set or the entries of a map, which are in no
    /// order, under a name that ties them together.
    Bag(String, Vec<Node>),
}

/// Text no document writes, so that no part of a rule is taken for a mark
/// of the spelling.
const MARK: char = '\0';

impl Node {
    /// `form` read, a relation of a fact by what `kept` says it is kept
    /// under; `quoted` inside a backtick or a quote, where a form is data
    /// and states no fact. `bags` counts the bags met.
    fn of(form: &Syntax, kept: &Kept, quoted: bool, bags: &mut usize) -> Node {
        let text = |text: &str| Node::Text(text.to_string());
        let run = |parts: Vec<Node>| -> Node {
            match parts.iter().all(|part| matches!(part, Node::Text(_))) {
                true => Node::Text(parts.iter().map(Node::text).collect()),
                false => Node::Run(parts),
            }
        };
        match form {
            Syntax::Variable(name) => Node::Variable(name.clone()),
            Syntax::Application(operator, operand) => {
                let quoted = quoted || matches!(form.applies(), Some(QUASIQUOTE | QUOTE));
                let relation = (!quoted)
                    .then(|| phase::fact_parts(form))
                    .flatten()
                    .and_then(|(subject, relation, _)| {
                        Some((subject.is_some(), kept.spelled(relation.as_label()?)))
                    });
                let mut parts = vec![text("(")];
                parts.push(match &relation {
                    Some((false, relation)) => text(relation),
                    _ => Node::of(operator, kept, quoted, bags),
                });
                for (at, item) in operand.items.iter().enumerate() {
                    parts.push(text(" "));
                    parts.push(match &relation {
                        Some((true, relation)) if at == 0 => text(relation),
                        _ => Node::of(item, kept, quoted, bags),
                    });
                }
                for (label, term) in &operand.terms {
                    parts.push(Node::Text(format!(" {label}: ")));
                    parts.push(Node::of(term, kept, quoted, bags));
                }
                parts.push(text(")"));
                run(parts)
            }
            Syntax::Tuple(items) => {
                let mut parts = vec![text("[")];
                for item in items {
                    parts.push(Node::of(item, kept, quoted, bags));
                    parts.push(text(" "));
                }
                parts.push(text("]"));
                run(parts)
            }
            Syntax::Map(entries) if entries.is_empty() => Node::Text(form.to_string()),
            Syntax::Map(entries) => {
                let mut members: Vec<Node> = entries
                    .iter()
                    .map(|(key, value)| {
                        run(vec![
                            Node::of(key, kept, quoted, bags),
                            text(": "),
                            Node::of(value, kept, quoted, bags),
                            text(", "),
                        ])
                    })
                    .collect();
                if members.iter().all(|member| matches!(member, Node::Text(_))) {
                    members.sort_by(|one, other| one.text().cmp(other.text()));
                } else if members.len() > 1 {
                    *bags += 1;
                    return Node::Bag(format!("{MARK}{bags}"), members);
                }
                members.insert(0, text("{"));
                members.push(text("}"));
                run(members)
            }
            other => Node::Text(other.to_string()),
        }
    }

    /// The text of what holds no variable.
    fn text(&self) -> &str {
        match self {
            Node::Text(text) => text,
            _ => "",
        }
    }

    /// Say where each variable of it stands: `atom` is the one it is a
    /// part of, and each member of a bag inside it is one of its own.
    fn placed(&self, atom: &mut Atom, atoms: &mut Vec<Atom>) {
        let slot = |atom: &mut Atom, mark: &str, name: &str| {
            atom.shape.extend(format!("{MARK}{mark}").bytes());
            atom.slots
                .push((format!("{:08}", atom.slots.len()), name.to_string()));
        };
        match self {
            Node::Text(text) => atom.shape.extend(text.bytes()),
            Node::Variable(name) => slot(atom, "?", name),
            Node::Run(parts) => parts.iter().for_each(|part| part.placed(atom, atoms)),
            Node::Bag(bag, members) => {
                slot(atom, "#", bag);
                for member in members {
                    let mut own = Atom {
                        shape: Vec::new(),
                        slots: Vec::new(),
                    };
                    slot(&mut own, "in", bag);
                    member.placed(&mut own, atoms);
                    atoms.push(own);
                }
            }
        }
    }

    /// It with its variables and its bags called what `names` says, the
    /// members of each bag in the order of their text.
    fn spelled(&self, names: &BTreeMap<String, String>, into: &mut String) {
        let called = |name: &String| names.get(name).unwrap_or(name).clone();
        match self {
            Node::Text(text) => into.push_str(text),
            Node::Variable(name) => into.push_str(&format!("{MARK}?{}", called(name))),
            Node::Run(parts) => parts.iter().for_each(|part| part.spelled(names, into)),
            Node::Bag(bag, members) => {
                let mut texts: Vec<String> = members
                    .iter()
                    .map(|member| {
                        let mut text = String::new();
                        member.spelled(names, &mut text);
                        text
                    })
                    .collect();
                texts.sort();
                into.push_str(&format!("{MARK}#{}{{", called(bag)));
                texts.iter().for_each(|text| into.push_str(text));
                into.push('}');
            }
        }
    }
}

/// The spelling of a rule whose parts are `parts`, each a list of forms in
/// no order: one text for every way of writing the rule that differs by
/// what its variables are called, by what its relations are called, by the
/// order of the forms of a part or by the order of the members of a set or
/// a map in one.
///
/// The variables are named as the engine names those of a rule it stores
/// ([`labelling`]). `None` for a rule that has more ways to be spelled
/// than that search tells apart
/// ([`SEARCH_BOUND`](dialog_query::rule::canonical::SEARCH_BOUND)).
pub(super) fn spelled(parts: &[Vec<&Syntax>], kept: &Kept) -> Result<Option<String>, Error> {
    let mut bags = 0;
    let mut nodes: Vec<(usize, Node)> = Vec::new();
    for (part, forms) in parts.iter().enumerate() {
        for (at, form) in forms.iter().enumerate() {
            // A form written twice says nothing twice.
            if !forms[..at].contains(form) {
                nodes.push((part, Node::of(form, kept, false, &mut bags)));
            }
        }
    }
    let mut atoms = Vec::new();
    for (part, node) in &nodes {
        let mut atom = Atom {
            shape: format!("{part} ").into_bytes(),
            slots: Vec::new(),
        };
        node.placed(&mut atom, &mut atoms);
        atoms.push(atom);
    }
    let locals: BTreeSet<String> = atoms
        .iter()
        .flat_map(|atom| atom.slots.iter().map(|(_, name)| name.clone()))
        .collect();
    let locals: Vec<String> = locals.into_iter().collect();
    let text = |names: &BTreeMap<String, String>| -> String {
        let mut lines: Vec<String> = nodes
            .iter()
            .map(|(part, node)| {
                let mut line = format!("{part} ");
                node.spelled(names, &mut line);
                line
            })
            .collect();
        lines.sort();
        lines.join("\n")
    };
    let names = labelling(
        &locals,
        &atoms,
        |classes| {
            Ok::<_, Error>(
                classes
                    .iter()
                    .flatten()
                    .enumerate()
                    .map(|(at, local)| (local.clone(), at.to_string()))
                    .collect(),
            )
        },
        |names| Ok(text(names).into_bytes()),
    )?;
    Ok(names.map(|names| text(&names)))
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::Kept;
    use crate::syntax_rules::lower::read;
    use crate::{Error, phase};

    /// The spelling of the one rule of `text`, among its claims.
    fn spelled(text: &str) -> Result<String, Error> {
        let forms = crate::parse(text)?;
        let kept = Kept::of(&forms);
        let rule = forms
            .iter()
            .find(|form| matches!(form.bare().applies(), Some("rule" | "deduce")))
            .expect("a rule is written");
        read(rule, &phase::Words::new())?.canonical(&kept)
    }

    /// A rule is spelled one way whatever its variables are called and
    /// whatever order its premises and its conclusions are written in,
    /// members that read alike but for their variables among them, and
    /// another rule is spelled another way.
    #[dialog_common::test]
    fn a_rule_as_written_has_one_spelling() -> Result<(), Error> {
        let first = spelled(
            "(rule (deduce (?f :syntax-expansion* `(a/made ?x ?y))) @name :a/one
               (?f :syntax-form `(a/b ?x ?y))
               (?x :a/next ?z)
               (?z :a/next ?y)
               (unless (?f :syntax-form `(a/b :never :never))))",
        )?;
        for text in [
            "(rule (deduce (?g :syntax-expansion* `(a/made ?a ?b))) @name :a/two
               (unless (?g :syntax-form `(a/b :never :never)))
               (?c :a/next ?b)
               (?a :a/next ?c)
               (?g :syntax-form `(a/b ?a ?b)))",
            "(rule (deduce (?f :syntax-expansion* `(a/made ?x ?y)))
               (?z :a/next ?y)
               (?f :syntax-form `(a/b ?x ?y))
               (?x :a/next ?z)
               (unless (?f :syntax-form `(a/b :never :never))))",
        ] {
            assert_eq!(spelled(text)?, first, "{text}");
        }
        for text in [
            // The chain the other way round.
            "(rule (deduce (?f :syntax-expansion* `(a/made ?x ?y)))
               (?f :syntax-form `(a/b ?x ?y))
               (?y :a/next ?z)
               (?z :a/next ?x)
               (unless (?f :syntax-form `(a/b :never :never))))",
            // Nothing left out.
            "(rule (deduce (?f :syntax-expansion* `(a/made ?x ?y)))
               (?f :syntax-form `(a/b ?x ?y))
               (?x :a/next ?z)
               (?z :a/next ?y))",
        ] {
            assert_ne!(spelled(text)?, first, "{text}");
        }
        Ok(())
    }

    /// The members of a set and the entries of a map are in no order, one
    /// inside another too, and the parts of a list are in one.
    #[dialog_common::test]
    fn the_members_of_a_set_are_in_no_order() -> Result<(), Error> {
        let made_of = |made: &str, pattern: &str| {
            spelled(&format!(
                "(rule (deduce (?f :syntax-expansion* `(a/made {made})))
                   (?f :syntax-form `(a/b {pattern})))"
            ))
        };
        let of = |pattern: &str| made_of("#{... ?t} #{... ?x}", pattern);
        let set = of("#{:one ... (assert {:the ?t :of 1}) ... (a/c #{1 2} ?u) ... (assert ?x)}")?;
        for other in [
            "#{... (assert ?x) ... (a/c #{2 1} ?u) :one ... (assert {:of 1 :the ?t})}",
            "#{... (a/c #{1 2} ?w) ... (assert {:the ?t :of 1}) ... (assert ?x) :one}",
        ] {
            assert_eq!(of(other)?, set, "{other}");
        }
        assert_ne!(
            of("#{:one ... (assert {:the ?u :of 1}) ... (a/c #{1 2} ?t) ... (assert ?x)}")?,
            set
        );
        let of = |pattern: &str| made_of("?t [... ?x]", pattern);
        assert_ne!(of("[?t ?u ... ?x]")?, of("[?u ?t ... ?x]")?);
        Ok(())
    }

    /// Many premises that read alike have one spelling, a cycle of them,
    /// where no variable is apart from another, and pairs that swap.
    #[dialog_common::test]
    fn many_premises_alike_have_one_spelling() -> Result<(), Error> {
        let count = 12;
        let rule = |premises: Vec<String>| {
            spelled(&format!(
                "(rule (deduce (?f :syntax-warning* \"W\")) (?f :syntax-form `(a/b ?t))\n{})",
                premises.join("\n")
            ))
        };
        let cycle = |order: &[usize]| {
            rule(
                order
                    .iter()
                    .map(|at| format!("(?a{at} :a/next ?a{})", (at + 1) % count))
                    .collect(),
            )
        };
        let pairs = |order: &[usize]| {
            rule(
                order
                    .iter()
                    .map(|at| format!("(?a{at} :a/next ?b{at}) (?b{at} :a/next ?t)"))
                    .collect(),
            )
        };
        let written: Vec<usize> = (0..count).collect();
        // Seven and twelve have no factor in common.
        let other: Vec<usize> = (0..count).map(|at| at * 7 % count).collect();
        assert_eq!(cycle(&written)?, cycle(&other)?);
        assert_eq!(pairs(&written)?, pairs(&other)?);
        assert_ne!(cycle(&written)?, pairs(&written)?);
        Ok(())
    }

    /// A relation is spelled by what it is kept under: one name claimed at
    /// two attributes makes two rules, and two names claimed at one, one.
    #[dialog_common::test]
    fn a_relation_is_spelled_by_its_attribute() -> Result<(), Error> {
        let reading = |name: &str, the: &str| {
            let bare = name.trim_end_matches('*');
            spelled(&format!(
                "(concept :{bare} :the {the} :as any)
                 (rule (deduce (?f :syntax-warning* \"W\")) (?f :syntax-form `(a/b ?t)) (?t :{name} ?z))"
            ))
        };
        let one = reading("app/m*", "demo.app/one")?;
        assert_ne!(reading("app/m*", "demo.app/two")?, one);
        assert_eq!(reading("app/n*", "demo.app/one")?, one);
        // Inside a backtick a name is syntax, and stands as written.
        let made = |name: &str| {
            let bare = name.trim_end_matches('*');
            spelled(&format!(
                "(concept :{bare} :the demo.app/one :as any)
                 (rule (deduce (?f :syntax-expansion* `(?t :{name} 1))) (?f :syntax-form `(a/b ?t)))"
            ))
        };
        assert_ne!(made("app/m*")?, made("app/n*")?);
        Ok(())
    }
}
