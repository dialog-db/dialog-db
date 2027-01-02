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
//! among its premises, `(unless P)`, each in its own. A top-level `(assert FACT)` or `(retract FACT)`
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

use std::borrow::Cow;
use std::fmt;

use crate::Error;
use crate::syntax::Syntax;
use crate::written::{Path, Segment};

use super::primitive::Fact;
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
}

impl Member {
    /// A member written as it stands at `at`.
    pub fn at(form: Syntax, at: Path) -> Self {
        Member {
            form,
            at,
            pair: None,
            made: false,
        }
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

    /// Whether `path` is the way to this member or to a part of it: of a
    /// fact written with several relations, the parts of its own alone.
    pub(crate) fn holds(&self, path: &[Segment]) -> bool {
        match (path.strip_prefix(self.at.as_slice()), self.pair) {
            (None, _) => false,
            (Some([Segment::Item(part), ..]), Some(pair)) => part / 2 == pair,
            (Some(_), _) => true,
        }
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
    /// holds, in the order written. A fact of several relations is one
    /// premise of several members, which do not hold together; any other
    /// is one member.
    pub unless: Vec<Vec<Member>>,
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

    /// The core with each relation it is named for: itself where it is named for
    /// one or none, and of one named for the set of what it concludes one a
    /// fact, `:name` the relation of that fact.
    pub(crate) fn each(&self) -> Vec<Cow<'_, Core>> {
        let one = !self.key("name").is_some_and(crate::select::is_set);
        if one {
            return vec![Cow::Borrowed(self)];
        }
        let each = self.assert.iter().map(|concluded| {
            let mut core = Core {
                assert: vec![concluded.clone()],
                ..self.clone()
            };
            let relation = super::fact_parts(&concluded.form).map(|(_, relation, _)| relation);
            for (key, value) in &mut core.keys {
                if let (true, Some(relation)) = (key == "name", relation) {
                    *value = relation.clone();
                }
            }
            Cow::Owned(core)
        });
        each.collect()
    }

    /// The core as it is resolved and stored: a rule of several facts has no
    /// `:name`, which is what each of them is declared by ([`Self::each`]).
    pub(crate) fn unnamed(&self) -> Core {
        let mut core = self.clone();
        (core.keys).retain(|(key, value)| key != "name" || !crate::select::is_set(value));
        core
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
    /// `(induce {:when #{…} :assert #{…} :on :grocery/toggle!})`. A set
    /// with nothing in it is left out. What must not hold is each an
    /// `(unless premise)` of `:when`, after what must. A write made once
    /// is its fact and its attributes, `(assert (item:1 :grocery/done
    /// true) :description "…")`; one of a fact of several relations
    /// holds the set of its facts, as the reader gives such a fact.
    pub fn form(&self) -> Syntax {
        let forms = |members: &[Member]| -> Vec<Syntax> {
            members.iter().map(|member| member.form.clone()).collect()
        };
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
                .map(|fact| super::apply(UNLESS, vec![together(forms(fact))])),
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
    /// where it writes no fact, as `(retract list:home)`.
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
        // `(rule (deduce (item/fresh ?i …)) …)` is no core form: a document may
        // define a word of that name by rules about syntax.
        let Some(operand) = tree.operand() else {
            return Ok(None);
        };
        // The map, `(induce {:when …})`, or, as the reader gives a call
        // written as one struct of field names, its fields by
        // name. A field held beside the map, the `:description` the check
        // puts in, is a key too.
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
                match name == "when" && negates(part) {
                    true => {
                        let premise =
                            super::negated::one(part).map_err(|error| (path.clone(), error))?;
                        let mut fact = Vec::new();
                        placed(premise, super::joined(&path, [Segment::Item(0)]), &mut fact);
                        core.unless.push(fact);
                    }
                    false => placed(part, path, into),
                }
            }
        }
        core.order();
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

/// What must not hold together as one premise of `unless`: itself where
/// it is one, else their set, as the reader gives a fact of several
/// relations.
pub(crate) fn together(mut forms: Vec<Syntax>) -> Syntax {
    match forms.len() {
        1 => forms.remove(0),
        _ => set(forms),
    }
}

/// Whether `part`, a member of a rule's `:when`, says what must not hold,
/// `(unless premise)`.
fn negates(part: &Syntax) -> bool {
    part.applies() == Some(UNLESS)
        && part
            .operand()
            .is_some_and(|operand| operand.terms.is_empty())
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

/// The refusal of `fact`, written to be stored, where it names no entity and
/// does not say where it goes, by a `!` or an `:in`.
pub(crate) fn unplaced(fact: &Syntax) -> Option<Error> {
    let Syntax::Application(relation, _) = fact else {
        return None;
    };
    let unsaid = subjectless(fact) && !is_command(fact) && super::applied_layer(fact).is_none();
    unsaid.then(|| Error::PlaceUnsaid(fact.to_string(), relation.to_string()))
}

/// Whether a variable or `_` stands anywhere in `tree`.
pub(super) fn open(tree: &Syntax) -> bool {
    match tree {
        Syntax::Variable(_) | Syntax::Blank => true,
        Syntax::Constant(_) | Syntax::Reference(_) => false,
        // What a quote holds is a value: a `?x` in it is a symbol.
        Syntax::Application(..) if tree.applies() == Some(crate::primitive::QUOTE) => false,
        Syntax::Application(operator, operand) => {
            open(operator) || operand.items.iter().chain(operand.terms.values()).any(open)
        }
        Syntax::Map(entries) => entries.iter().any(|(key, value)| open(key) || open(value)),
        Syntax::Tuple(items) => items.iter().any(open),
        Syntax::Said(form, said) => {
            open(form) || said.iter().flat_map(|said| &said.values).any(open)
        }
    }
}

/// The refusal of `form` where it stands as a form of its own, at the top
/// level or as what a rule about syntax gives, and is not written so:
///
/// - `(assert* […])` and `(retract* […])`, [`Error::Retired`];
/// - an `assert` with premises, [`Error::Retired`]: it stores its fact, and
///   what concludes one while they hold is a `(rule (deduce HEAD) premise…)`;
/// - a `retract` with premises, [`Error::PremisedWrite`]: a rule takes
///   back nothing, and what retracts when a fact comes to hold is an
///   effect;
/// - a `deduce` with its head first, and a `deduce*`, [`Error::Retired`];
/// - a fact on its own that neither asks nor is sent, and a set of facts,
///   [`Error::Bare`], or [`Error::PlaceUnsaid`] where it names no entity;
/// - a condition that is no fact, [`Error::Unshown`].
///
/// Asked of a form a rule about syntax writes as much as of one written,
/// so no template brings a retired form back.
pub(crate) fn unwritten(form: &Syntax) -> Option<Error> {
    let bare = is_fact(form)
        || members(form).is_some_and(|facts| !facts.is_empty() && facts.into_iter().all(is_fact));
    if bare {
        if let Some(error) = unplaced(form) {
            return Some(error);
        }
        return (!is_command(form)).then(|| Error::Bare(form.to_string()));
    }
    if super::ask::shows_nothing(form) {
        return Some(Error::Unshown(form.to_string()));
    }
    let word = form.applies()?;
    match word {
        "assert" | "retract" | "assert*" | "retract*" => {
            let operand = form.operand()?;
            let head = operand.items.first()?;
            let when = |item: &Syntax| matches!(item.as_label(), Some("when" | UNLESS));
            if word.starts_with("retract") && (operand.premised() || operand.items.iter().any(when))
            {
                return Some(Error::PremisedWrite(format!("({word} {head} …)")));
            }
            if word == "assert" && operand.premised() {
                return Some(crate::rule::premised(operand));
            }
            let one = word.strip_suffix('*')?;
            Some(Error::Retired(
                format!("`{word}`"),
                format!("write each fact in its own `({one} …)`"),
            ))
        }
        "deduce" | "deduce*" => super::expand::word::deduce::headed(form),
        _ => None,
    }
}

impl fmt::Display for Core {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.form())
    }
}
