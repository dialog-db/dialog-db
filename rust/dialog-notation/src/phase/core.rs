//! The core forms every written form expands to: the two a rule is
//! (decided, journal of 2026-12-06, "two forms, agreed"), and the two
//! that write once.
//!
//! ```clj
//! (deduce {:when #{premise… (unless premise…)…} :assert #{…}})
//! (induce {:when #{premise… (unless premise…)…} :assert #{…} :retract #{…}})
//! (assert FACT)
//! (retract FACT)
//! ```
//!
//! A rule is one or the other, never both. What must not hold is written
//! among its premises, `(unless P)`; one of several, `(unless P Q)`, says
//! that neither holds. A top-level `(assert FACT)` or `(retract FACT)`
//! writes once and has no premises, and a command on its own,
//! `(:todo/add! {:text "milk"})`, is the `assert` of it. Any other key of
//! a rule's map, and any attribute after a write's fact, is a fact about
//! the form and not part of what it is: `:name`, `:description`.
//! Expanding gives a core form in short names; resolving gives the same
//! forms with every fact primitive ([`super::primitive`]).
//!
//! A fact written with no subject, `(:todo/add! {…})`, stands in a core
//! form as it is written: resolving gives it the entity its relation and
//! value derive ([`super::subject`]).

use std::fmt;

use crate::Error;
use crate::syntax::Syntax;
use crate::written::{Path, Segment};

use super::primitive::{Elector, Fact};
use super::{Refusal, is_fact, member, members, set, subjectless};

/// Which core form: a rule that deduces, a rule that writes, or a write
/// made once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// `deduce`: concludes facts that hold while its match holds, never
    /// kept.
    Deduce,
    /// `induce`: writes when a match comes to hold.
    Induce,
    /// `assert`: asserts its fact once, where it is submitted.
    Assert,
    /// `retract`: retracts its fact once, where it is submitted.
    Retract,
}

impl Kind {
    /// The word the form is written with.
    pub fn word(self) -> &'static str {
        match self {
            Kind::Deduce => "deduce",
            Kind::Induce => "induce",
            Kind::Assert => "assert",
            Kind::Retract => "retract",
        }
    }

    /// The kind a word names.
    pub fn of(word: &str) -> Option<Kind> {
        match word {
            "deduce" => Some(Kind::Deduce),
            "induce" => Some(Kind::Induce),
            "assert" => Some(Kind::Assert),
            "retract" => Some(Kind::Retract),
            _ => None,
        }
    }

    /// Whether the form writes once and is no rule: `assert`, `retract`.
    pub fn once(self) -> bool {
        matches!(self, Kind::Assert | Kind::Retract)
    }
}

/// A member of a set of a core form, with where it was written: what a
/// refusal of it, in any later phase, is said at.
#[derive(Clone, Debug, PartialEq)]
pub struct Member {
    /// The member, a fact of one relation, a formula or a constraint.
    pub form: Syntax,
    /// The way to what it was written as, inside the written form.
    pub at: Path,
    /// Where the member is one relation of a fact written with several,
    /// `(?t :todo/title ?x :todo/status :todo)`, which pair it is: its
    /// relation is the written fact's part `2 * pair`, its value the
    /// part after.
    pub pair: Option<usize>,
    /// Whether a rule about syntax made the member, so nothing in the
    /// written form is it: [`at`](Self::at) is then the form the rule
    /// rewrote, and a way inside the member is said there.
    pub made: bool,
    /// How the relation elects, where the member is a head that says so,
    /// `{:at (max ?at)}`: [`form`](Self::form) is then the head without
    /// it, `{:at ?at}`, which every phase reads as any other.
    pub elect: Option<Elector>,
}

impl Member {
    /// A member written as it stands at `at`.
    pub fn at(form: Syntax, at: Path) -> Self {
        Member {
            form,
            at,
            pair: None,
            made: false,
            elect: None,
        }
    }

    /// This member, a head, with its elector taken out of its form.
    fn electing(self) -> Result<Self, Refusal> {
        let taken = |value: &Syntax, at: &[Segment]| {
            Elector::taken(value).map_err(|error| (self.written(at), error))
        };
        let Syntax::Application(subject, operand) = &self.form else {
            return Ok(self);
        };
        let mut operand = operand.clone();
        let elector = if let Ok(Some(fact)) = Fact::read(&self.form) {
            let Some((is, elector)) = taken(&fact.is, &[])? else {
                return Ok(self);
            };
            return Ok(Member {
                form: Fact { is, ..fact }.form(),
                elect: Some(elector),
                ..self
            });
        } else if is_fact(&self.form) && !subjectless(&self.form) {
            let Some((value, elector)) = operand
                .items
                .get(1)
                .map(|value| taken(value, &[Segment::Item(1)]))
                .transpose()?
                .flatten()
            else {
                return Ok(self);
            };
            operand.items[1] = value;
            elector
        } else {
            return Ok(self);
        };
        Ok(Member {
            form: Syntax::Application(subject.clone(), operand),
            elect: Some(elector),
            ..self
        })
    }

    /// The member as it is written, its elector in its value.
    fn spelled(&self) -> Syntax {
        let Some(elector) = &self.elect else {
            return self.form.clone();
        };
        if let Ok(Some(fact)) = Fact::read(&self.form) {
            return Fact {
                elect: Some(elector.clone()),
                ..fact
            }
            .form();
        }
        let mut form = self.form.clone();
        if let Some(value) = form
            .operand_mut()
            .and_then(|operand| operand.items.get_mut(1))
        {
            *value = elector.written(value);
        }
        form
    }

    /// The way, inside the written form, to the part of this member at
    /// `inside`, a way into [`form`](Self::form).
    pub fn written(&self, inside: &[Segment]) -> Path {
        let mut path = self.at.clone();
        if self.made {
            return path;
        }
        match (self.pair, inside.split_first()) {
            (Some(pair), Some((Segment::Item(at), rest))) => {
                path.push(Segment::Item(2 * pair + at));
                path.extend(rest.iter().cloned());
            }
            _ => path.extend(inside.iter().cloned()),
        }
        path
    }
}

/// A core form: a rule or a write made once, in short names or primitive.
#[derive(Clone, Debug, PartialEq)]
pub struct Core {
    /// Which form it is.
    pub kind: Kind,
    /// What must hold.
    pub when: Vec<Member>,
    /// What must not: each premise an `(unless …)` among the premises
    /// holds, in the order written.
    pub unless: Vec<Member>,
    /// What is concluded, or asserted.
    pub assert: Vec<Member>,
    /// What is retracted: an `induce`'s or a `retract`'s only.
    pub retract: Vec<Member>,
    /// The other keys, facts about the definition, in the order
    /// [`form`](Self::form) prints them: `:name`, then `:description`,
    /// then the rest as written.
    pub keys: Vec<(String, Syntax)>,
}

impl Core {
    /// An empty core form of `kind`.
    pub fn new(kind: Kind) -> Self {
        Core {
            kind,
            when: Vec::new(),
            unless: Vec::new(),
            assert: Vec::new(),
            retract: Vec::new(),
            keys: Vec::new(),
        }
    }

    /// The value of the key `name`.
    pub fn key(&self, name: &str) -> Option<&Syntax> {
        self.keys
            .iter()
            .find_map(|(key, value)| (key == name).then_some(value))
    }

    /// Put the keys in the order they are printed in.
    pub(crate) fn order(&mut self) {
        let rank = |key: &str| match key {
            "name" => 0,
            "description" => 1,
            _ => 2,
        };
        self.keys.sort_by_key(|(key, _)| rank(key));
    }

    /// The form, printed as the notation's data:
    /// `(induce {:when #{…} :assert #{…} :name :grocery/flip})`. A set
    /// with nothing in it is left out. What must not hold is each an
    /// `(unless premise)` of `:when`, after what must. A write made once
    /// is its fact and its attributes, `(assert (item:1 :grocery/done
    /// true) :name :grocery/flip)`; one of a fact of several relations
    /// holds the set of its facts, as the reader gives such a fact.
    pub fn form(&self) -> Syntax {
        let forms =
            |members: &[Member]| -> Vec<Syntax> { members.iter().map(Member::spelled).collect() };
        if self.kind.once() {
            let mut written = forms(&self.assert);
            written.extend(forms(&self.retract));
            let mut items = match written.len() {
                1 => written,
                _ => vec![set(written)],
            };
            for (key, value) in &self.keys {
                items.push(super::keyword(key));
                items.push(value.clone());
            }
            return super::apply(self.kind.word(), items);
        }
        let mut when = forms(&self.when);
        when.extend(
            self.unless
                .iter()
                .map(|member| super::apply(UNLESS, vec![member.form.clone()])),
        );
        let sets = [
            ("when", when),
            ("assert", forms(&self.assert)),
            ("retract", forms(&self.retract)),
        ];
        let mut entries = Vec::new();
        for (key, members) in sets {
            if members.is_empty() {
                continue;
            }
            entries.push((Syntax::Reference(key.into()), set(members)));
        }
        for (key, value) in &self.keys {
            entries.push((Syntax::Reference(key.clone()), value.clone()));
        }
        super::apply(self.kind.word(), vec![Syntax::Map(entries)])
    }

    /// The core form `tree` is, a rule, `(deduce {…})` or `(induce {…})`,
    /// or a write made once, `(assert FACT)`, `(retract FACT)` or a
    /// command on its own, each member at its way into `tree`. `None`
    /// where `tree` is no core form. A form that stands where a core form
    /// does and is not to be written there is refused ([`unwritten`]).
    pub fn read(tree: &Syntax) -> Result<Option<Core>, Refusal> {
        if let Some(error) = unwritten(tree) {
            return Err((Path::new(), error));
        }
        if is_command(tree) {
            let mut core = Core::new(Kind::Assert);
            core.assert.push(Member::at(tree.clone(), Path::new()));
            return Ok(Some(core));
        }
        match tree.applies().and_then(Kind::of) {
            Some(kind) if kind.once() => Core::write(kind, tree),
            Some(kind) => Core::rule(kind, tree),
            None => Ok(None),
        }
    }

    /// The write made once `tree`, applying the word of `kind`, is: its
    /// fact, then its attributes, each a keyword and its value. `None`
    /// where it writes no fact, as `(retract rule:…)`.
    fn write(kind: Kind, tree: &Syntax) -> Result<Option<Core>, Refusal> {
        let named = tree
            .operand()
            .and_then(|operand| operand.terms.iter().next());
        if let Some((label, item)) = named {
            return Err((
                vec![Segment::Term(label.clone())],
                crate::pattern::named_part(label, item),
            ));
        }
        let Some((fact, attributes)) = tree
            .operand()
            .and_then(|operand| operand.items.split_first())
        else {
            return Ok(None);
        };
        // A fact in short names, or primitive, as resolving prints one.
        let written = |fact: &Syntax| is_fact(fact) || matches!(Fact::read(fact), Ok(Some(_)));
        let facts = match members(fact) {
            Some(facts) if !facts.is_empty() => facts,
            Some(_) => return Ok(None),
            None => vec![fact],
        };
        if !facts.iter().all(|fact| written(fact)) {
            return Ok(None);
        }
        let several = facts.len() > 1;
        let mut core = Core::new(kind);
        for (pair, form) in facts.into_iter().enumerate() {
            let member = Member {
                form: form.clone(),
                at: vec![Segment::Item(0)],
                pair: several.then_some(pair),
                made: false,
                elect: None,
            };
            match kind {
                Kind::Retract => core.retract.push(member),
                _ => core.assert.push(member),
            }
        }
        let named = attributes
            .as_chunks::<2>()
            .0
            .iter()
            .enumerate()
            .filter_map(|(at, [key, value])| Some((key.as_label()?, value, 1 + 2 * at)))
            .map(|(name, value, at)| (name, value, vec![Segment::Item(at)]));
        let mut twice: Option<(&str, Path)> = None;
        for (name, value, at) in named {
            if matches!(name, "assert" | "retract") {
                return Err((
                    at,
                    Error::Refused(format!(
                        "{tree} gives `:{name}` a value: a top-level `{}` writes the one fact \
                         after its word, so write each fact in its own `(assert …)` or \
                         `(retract …)`",
                        kind.word()
                    )),
                ));
            }
            if core.key(name).is_some() {
                // The least by its name, so the refusal is one whatever
                // order the attributes are written in.
                if twice.as_ref().is_none_or(|(least, _)| name < *least) {
                    twice = Some((name, at));
                }
                continue;
            }
            core.keys.push((name.to_string(), value.clone()));
        }
        if let Some((name, at)) = twice {
            return Err((at, Error::Refused(format!("{tree} says `:{name}` twice"))));
        }
        core.order();
        Ok(Some(core))
    }

    /// The rule `tree`, applying the word of `kind`, is.
    fn rule(kind: Kind, tree: &Syntax) -> Result<Option<Core>, Refusal> {
        let shape = || {
            (
                Path::new(),
                Error::Refused(format!(
                    "{tree} is no core form: it is `({} {{:when #{{…}} :assert #{{…}}}})`",
                    kind.word()
                )),
            )
        };
        // `(deduce (item/fresh ?i …) …)` is no core form: a document may
        // define a word of that name by rules about syntax.
        let Some(operand) = tree.operand() else {
            return Ok(None);
        };
        // The map, `(induce {:when …})`, or, as the reader gives a call
        // written as one struct of field names, its keys as named parts,
        // `(induce when: …)`. A named part beside the map, the
        // `description:` the check puts in, is a key too.
        let mut entries: Vec<(&str, &Syntax, Path, Path)> = Vec::new();
        match operand.items.as_slice() {
            [map @ Syntax::Map(written)] => {
                if crate::select::is_set(map) {
                    return Err(shape());
                }
                for (at, (key, value)) in written.iter().enumerate() {
                    let Some(name) = member(key) else {
                        return Err((
                            vec![Segment::Item(0), Segment::Key(at)],
                            Error::Refused(format!("{tree} has the key {key}: a key is a keyword")),
                        ));
                    };
                    entries.push((
                        name,
                        value,
                        vec![Segment::Item(0), Segment::Key(at)],
                        vec![Segment::Item(0), Segment::Value(at)],
                    ));
                }
            }
            [] if !operand.terms.is_empty() => {}
            _ => return Ok(None),
        }
        for (name, value) in &operand.terms {
            entries.push((
                name,
                value,
                vec![Segment::Term(name.clone())],
                vec![Segment::Term(name.clone())],
            ));
        }
        let mut core = Core::new(kind);
        for (name, value, key, at) in entries {
            if name == UNLESS {
                return Err((
                    key,
                    Error::Retired(
                        "the key `:unless`".into(),
                        "write what must not hold as a premise of its own, `(unless (?todo \
                         :todo/done true))`, beside what must hold"
                            .into(),
                    ),
                ));
            }
            let into = match name {
                "when" => Some(&mut core.when),
                "assert" => Some(&mut core.assert),
                "retract" => Some(&mut core.retract),
                _ => None,
            };
            let Some(into) = into else {
                if !core.keys.iter().any(|(key, _)| key == name) {
                    core.keys.push((name.to_string(), value.clone()));
                }
                continue;
            };
            let Some(parts) = members(value) else {
                return Err((
                    at,
                    Error::Refused(format!(
                        "{tree} gives `:{name}` {value}: it is a set, `#{{…}}`"
                    )),
                ));
            };
            for (index, part) in parts.into_iter().enumerate() {
                let path = [at.as_slice(), &[Segment::Value(index)]].concat();
                match negated(part).filter(|_| name == "when") {
                    Some(premises) => {
                        for (index, premise) in premises.iter().enumerate() {
                            let path = [path.as_slice(), &[Segment::Item(index)]].concat();
                            placed(premise, path, &mut core.unless);
                        }
                    }
                    None => placed(part, path, into),
                }
            }
        }
        core.order();
        if kind == Kind::Deduce {
            core.assert = core
                .assert
                .into_iter()
                .map(Member::electing)
                .collect::<Result<_, _>>()?;
        }
        // A rule is one form or the other, and a deduction is never
        // retracted: it is concluded again the next time it is asked
        // for.
        if kind == Kind::Deduce && !core.retract.is_empty() {
            return Err((
                vec![Segment::Item(0)],
                Error::Refused(format!(
                    "{tree} retracts: a `deduce` concludes, and what it concludes is never \
                     kept, so there is nothing to retract; a rule that writes is an `induce`"
                )),
            ));
        }
        if kind == Kind::Deduce && core.assert.is_empty() {
            return Err((
                vec![Segment::Item(0)],
                Error::Refused(format!("{tree} concludes nothing: `:assert #{{…}}`")),
            ));
        }
        Ok(Some(core))
    }
}

/// The word of what must not hold, among the premises of a rule.
const UNLESS: &str = "unless";

/// The premises `part`, a member of a rule's `:when`, says do not hold,
/// where it is `(unless premise…)`.
fn negated(part: &Syntax) -> Option<&[Syntax]> {
    let operand = part.operand().filter(|_| part.applies() == Some(UNLESS))?;
    operand.terms.is_empty().then_some(&operand.items)
}

/// Put `part`, written at `path`, into `into`. A part that is a set is
/// the facts of one written with several relations, as the reader gives
/// it ([`super::read::facts`]): each is a member.
fn placed(part: &Syntax, path: Path, into: &mut Vec<Member>) {
    match members(part) {
        Some(facts) => into.extend(facts.into_iter().enumerate().map(|(pair, fact)| Member {
            form: fact.clone(),
            at: path.clone(),
            pair: Some(pair),
            made: false,
            elect: None,
        })),
        None => into.push(Member::at(part.clone(), path)),
    }
}

/// Whether `tree` is a command written on its own, `(:todo/add! {:text
/// "milk"})`: a relation whose name ends in `!` and its payload, with no
/// subject.
fn is_command(tree: &Syntax) -> bool {
    subjectless(tree)
        && matches!(tree, Syntax::Application(relation, _)
            if relation.as_label().is_some_and(|name| name.ends_with('!')))
}

/// The refusal of `form` where it stands as a form of its own, at the top
/// level or as what a rule about syntax gives, and is not written so:
///
/// - `(assert* […])` and `(retract* […])`, [`Error::Retired`];
/// - any of the four with premises, retired once `effect`
///   landed (R58): a top-level write writes once, and a rule that writes
///   when a fact comes to hold is an effect, [`Error::PremisedWrite`].
///   What follows the fact is its attributes, each a keyword and its
///   value, then its premises;
/// - a fact on its own that is no command, [`Error::Bare`].
///
/// Asked of a form a rule about syntax writes as much as of one written,
/// so no template brings a retired form back.
pub(crate) fn unwritten(form: &Syntax) -> Option<Error> {
    let bare = is_fact(form)
        || members(form).is_some_and(|facts| !facts.is_empty() && facts.into_iter().all(is_fact));
    if bare {
        return (!is_command(form)).then(|| Error::Bare(form.to_string()));
    }
    let word = form.applies()?;
    match word {
        "assert" | "retract" | "assert*" | "retract*" => {
            let (head, mut rest) = form.operand()?.items.split_first()?;
            while let [key, _, after @ ..] = rest
                && let Some(key) = key.as_label()
                && !matches!(key, "when" | UNLESS)
            {
                rest = after;
            }
            if !rest.is_empty() {
                return Some(Error::PremisedWrite(format!("({word} {head} …)")));
            }
            let one = word.strip_suffix('*')?;
            Some(Error::Retired(
                format!("`{word}`"),
                format!("write each fact in its own `({one} …)`"),
            ))
        }
        _ => None,
    }
}

impl fmt::Display for Core {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.form())
    }
}
