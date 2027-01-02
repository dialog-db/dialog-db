//! The primitive forms: a core form with every name resolved
//! (`guide/src/definitions.md`, "The primitive forms, completely").
//!
//! ```clj
//! form     ::= rule | (assert fact) | (retract fact)
//! rule     ::= (deduce {:when set :assert set})
//!           |  (induce {:when set :assert set? :retract set?})
//! member   ::= premise | (unless premise)
//! premise  ::= fact | formula | constraint
//! fact     ::= (layer selector {:the relation :of term :is value :deduced boolean?})
//! layer    ::= entity | _ | ?name
//! selector ::= claim-one | claim-many | claim-max | claim-min
//! relation ::= keyword | {:domain keyword :name term} | ?name
//! value    ::= term | (option term) | record
//! term     ::= ?name | _ | (type ?name) | (type _) | constant
//! type     ::= word | #[keyword …] | {:name type … :name (option type) …}
//! formula  ::= (input name output)
//! constraint ::= (term name term)
//! ```
//!
//! A read's layer `_` is every layer, one value elected across them, which
//! rules stored by 0.5 and by builds before 0.6 hold. No premise an author
//! writes by a relation's name says it: one written `:in _` reads each
//! layer's value, as `?name` does where nothing else names the variable, and
//! one written with no layer reads the primary, `:memory`.
//!
//! `{:domain :app.list.item :name ?k}` is an entry of a keyed
//! collection (the first of the two spellings the chapter proposes;
//! the other, `:app.list.item/[symbol]`, the reader does not read). A
//! relation that is a variable, `:the ?name`, is one the engine cannot
//! read in a stored rule yet ([`super::compile`]).

use dialog_corpus::Value;
use dialog_query::formula::name::short;

use crate::Error;
use crate::syntax::{Parameters, Syntax};
use crate::written::Path;

use super::core::{Core, Kind, Member};
use super::{Refusal, formula_parts, member, set};

/// How a fact's claims are read or written: the relation, by reference.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Selector {
    /// `claim-one`: the newest claim of the cell; a write replaces it.
    One,
    /// `claim-many`: every claim of the cell.
    Many,
    /// `claim-max`: the greatest claim of the cell.
    Max,
    /// `claim-min`: the least.
    Min,
}

impl Selector {
    /// Its name.
    pub fn name(self) -> &'static str {
        match self {
            Selector::One => "claim-one",
            Selector::Many => "claim-many",
            Selector::Max => "claim-max",
            Selector::Min => "claim-min",
        }
    }

    /// The selector `name` names, short or in full, `dialog/claim-one`.
    pub fn of(name: &str) -> Option<Self> {
        match short(name) {
            "claim-one" => Some(Selector::One),
            "claim-many" => Some(Selector::Many),
            "claim-max" => Some(Selector::Max),
            "claim-min" => Some(Selector::Min),
            _ => None,
        }
    }
}

/// The relation a fact is of.
#[derive(Clone, Debug, PartialEq)]
pub enum The {
    /// An attribute, resolved: `demo.grocery/done`.
    Attribute(String),
    /// An entry of a keyed collection: the collection's domain, and the
    /// key, a term.
    Entry {
        /// `app.list.item`.
        domain: String,
        /// `"a"`, `:todo/create` or a variable.
        key: Syntax,
        /// Whether the key is a name, a dictionary's entry, or a
        /// position, a positional relation's member (`{position entity}`).
        by: crate::primitive::Keyed,
    },
    /// A variable: every relation of the subject.
    Variable(String),
}

impl The {
    /// The relation as written: `:demo.grocery/done`, `{:domain … :name
    /// …}`, or a variable.
    pub fn form(&self) -> Syntax {
        match self {
            The::Attribute(attribute) => super::keyword(attribute),
            The::Entry { domain, key, by } => {
                let mut entries = vec![
                    (Syntax::Reference("domain".into()), super::keyword(domain)),
                    (Syntax::Reference("name".into()), key.clone()),
                ];
                if *by == crate::primitive::Keyed::Position {
                    entries.push((Syntax::Reference("by".into()), super::keyword("position")));
                }
                Syntax::Map(entries)
            }
            The::Variable(name) => Syntax::Variable(name.clone()),
        }
    }

    fn read(written: &Syntax) -> Option<The> {
        match written {
            Syntax::Variable(name) => Some(The::Variable(name.clone())),
            Syntax::Map(entries) => {
                let get = |name: &str| {
                    entries
                        .iter()
                        .find_map(|(key, value)| (member(key) == Some(name)).then_some(value))
                };
                let by = match get("by") {
                    None => crate::primitive::Keyed::Name,
                    Some(by) => crate::primitive::Keyed::of(by.as_label()?)?,
                };
                let said = 2 + usize::from(get("by").is_some());
                match (entries.len(), get("domain"), get("name")) {
                    (count, Some(domain), Some(key)) if count == said => Some(The::Entry {
                        domain: domain.as_label()?.to_string(),
                        key: key.clone(),
                        by,
                    }),
                    _ => None,
                }
            }
            other => other
                .as_label()
                .filter(|label| label.contains('/'))
                .map(|label| The::Attribute(label.to_string())),
        }
    }
}

/// A fact pattern: `(layer selector {:the … :of … :is …})`.
#[derive(Clone, Debug, PartialEq)]
pub struct Fact {
    /// The layer: an entity (`:memory`, `:session`, `:channel`, or a
    /// name under one), `_` where the fact says none, which a read may
    /// and a write of an `induce` does not, [`every`] for a read of
    /// every layer, or a variable.
    pub layer: Syntax,
    /// How its claims are read or written.
    pub selector: Selector,
    /// The relation.
    pub the: The,
    /// The entity.
    pub of: Syntax,
    /// The value: a term, `(option term)`, or a record.
    pub is: Syntax,
    /// Whether the fact was deduced, where the author asked.
    pub deduced: Option<Syntax>,
}

impl Fact {
    /// The fact as written.
    pub fn form(&self) -> Syntax {
        let mut entries = vec![
            (Syntax::Reference("the".into()), self.the.form()),
            (Syntax::Reference("of".into()), self.of.clone()),
            (Syntax::Reference("is".into()), self.is.clone()),
        ];
        if let Some(deduced) = &self.deduced {
            entries.push((Syntax::Reference("deduced".into()), deduced.clone()));
        }
        Syntax::Application(
            Box::new(self.layer.clone()),
            Parameters {
                items: vec![
                    Syntax::Reference(self.selector.name().into()),
                    Syntax::Map(entries),
                ],
                terms: Default::default(),
            },
        )
    }

    /// The fact `written` is, or `None` where it is none.
    pub fn read(written: &Syntax) -> Result<Option<Fact>, Error> {
        let Syntax::Application(layer, operand) = written else {
            return Ok(None);
        };
        let (Some(selector), [_, Syntax::Map(entries)], true) = (
            operand.items.first().and_then(|first| match first {
                Syntax::Reference(name) => Selector::of(name),
                _ => None,
            }),
            operand.items.as_slice(),
            operand.terms.is_empty(),
        ) else {
            return Ok(None);
        };
        if !matches!(
            &**layer,
            Syntax::Constant(Value::Entity(_)) | Syntax::Blank | Syntax::Variable(_)
        ) {
            return Err(Error::Refused(format!(
                "{written} is in the layer {layer}: a layer is an entity, `:memory`, `_` for \
                 every one, or a variable"
            )));
        }
        let mut the = None;
        let mut of = None;
        let mut is = None;
        let mut deduced = None;
        for (key, value) in entries {
            match member(key) {
                Some("the") => {
                    the = Some(The::read(value).ok_or_else(|| {
                        Error::Refused(format!(
                            "{written} says `:the` {value}: it is an attribute, \
                             `:demo.grocery/done`, an entry, `{{:domain :app.list.item :name \
                             ?k}}`, or a variable"
                        ))
                    })?);
                }
                Some("of") => of = Some(value.clone()),
                Some("is") => is = Some(value.clone()),
                Some("deduced") => deduced = Some(value.clone()),
                _ => {
                    return Err(Error::Refused(format!(
                        "{written} says {key}: a fact says `:the`, `:of`, `:is` and, where it \
                         is asked, `:deduced`"
                    )));
                }
            }
        }
        match (the, of, is) {
            (Some(the), Some(of), Some(is)) => Ok(Some(Fact {
                layer: (**layer).clone(),
                selector,
                the,
                of,
                is,
                deduced,
            })),
            _ => Err(Error::Refused(format!(
                "{written} is a fact, and says `:the`, `:of` and `:is`"
            ))),
        }
    }
}

/// The names of the constraints: a check of two terms, or one bound
/// from the other.
pub const CONSTRAINTS: [&str; 8] = [
    "=",
    "<",
    "<=",
    ">",
    ">=",
    "starts-with",
    "coalesce",
    crate::compile::PARTITION,
];

/// A premise of a primitive rule.
#[derive(Clone, Debug, PartialEq)]
pub enum Premise {
    /// A fact pattern.
    Fact(Box<Fact>),
    /// A formula, `(input name output)`: computes its output from its
    /// input. One input bare, several as a record.
    Formula {
        /// Its input.
        input: Syntax,
        /// Its name, `boolean-not`.
        name: String,
        /// Its output.
        output: Syntax,
    },
    /// A constraint, `(term name term)`: `(?a = ?b)`, `(?a < 10)`.
    Constraint {
        /// The term on the left.
        left: Syntax,
        /// `=`, `<`, …
        name: String,
        /// The term on the right.
        right: Syntax,
    },
    /// A type standing alone, `(text ?x)` or `(#[:open :done] ?x)`: the value
    /// is of the type.
    Type {
        /// The type as it is written: a word, or a choice by its cases.
        kind: Syntax,
        /// The term.
        of: Syntax,
    },
    /// A resolver, a read of content-addressed storage:
    /// `(?n tree-node {:kind ?k})`.
    Resolver {
        /// Its input.
        input: Syntax,
        /// Its name, `tree-node`.
        name: String,
        /// The cells it binds.
        output: Syntax,
    },
}

/// The names of the resolvers the engine has.
pub const RESOLVERS: [&str; 5] = [
    "tree-node",
    "tree-span",
    "tree-entry",
    "tree-block",
    "tree-value",
];

impl Premise {
    /// The premise as written.
    pub fn form(&self) -> Syntax {
        let triple = |input: &Syntax, name: &str, output: &Syntax| {
            Syntax::Application(
                Box::new(input.clone()),
                Parameters {
                    items: vec![Syntax::Reference(name.to_string()), output.clone()],
                    terms: Default::default(),
                },
            )
        };
        match self {
            Premise::Fact(fact) => fact.form(),
            Premise::Formula {
                input,
                name,
                output,
            }
            | Premise::Resolver {
                input,
                name,
                output,
            } => triple(input, name, output),
            Premise::Constraint { left, name, right } => triple(left, name, right),
            Premise::Type { kind, of } => Syntax::Application(
                Box::new(kind.clone()),
                Parameters {
                    items: vec![of.clone()],
                    terms: Default::default(),
                },
            ),
        }
    }

    /// The premise `written` is.
    pub fn read(written: &Syntax) -> Result<Premise, Error> {
        if let Some(fact) = Fact::read(written)? {
            return Ok(Premise::Fact(Box::new(fact)));
        }
        if let (Some((_, of)), Syntax::Application(kind, _)) = (super::listing(written), written) {
            return Ok(Premise::Type {
                kind: (**kind).clone(),
                of: of.clone(),
            });
        }
        if let Some((kind, of)) = super::typed(written) {
            return Ok(Premise::Type {
                kind: Syntax::Reference(kind.to_string()),
                of: of.clone(),
            });
        }
        if let Some((input, name, output)) = formula_parts(written) {
            let (input, output) = (input.clone(), output.clone());
            return Ok(if CONSTRAINTS.contains(&name) {
                Premise::Constraint {
                    left: input,
                    name: name.to_string(),
                    right: output,
                }
            } else if RESOLVERS.contains(&name) {
                Premise::Resolver {
                    input,
                    name: name.to_string(),
                    output,
                }
            } else {
                Premise::Formula {
                    input,
                    name: name.to_string(),
                    output,
                }
            });
        }
        Err(Error::Refused(format!(
            "{written} is no primitive premise: a fact `(_ claim-one {{:the … :of … :is …}})`, \
             a formula `(input name output)` or a constraint `(term name term)`"
        )))
    }
}

/// A primitive core form: a rule, or a write made once, whose every
/// member is primitive.
#[derive(Clone, Debug, PartialEq)]
pub struct Definition {
    /// Which form it is.
    pub kind: Kind,
    /// What must hold.
    pub when: Vec<Premise>,
    /// What must not: each the premises that do not hold together, one,
    /// or those of a fact of several relations.
    pub unless: Vec<Vec<Premise>>,
    /// What is concluded, or asserted.
    pub assert: Vec<Fact>,
    /// What is retracted.
    pub retract: Vec<Fact>,
    /// The other keys: facts about the definition, not part of it.
    pub keys: Vec<(String, Syntax)>,
}

impl Definition {
    /// The core form this is.
    pub fn core(&self) -> Core {
        let members = |forms: Vec<Syntax>| {
            forms
                .into_iter()
                .map(|form| Member::at(form, Path::new()))
                .collect()
        };
        Core {
            kind: self.kind,
            when: members(self.when.iter().map(Premise::form).collect()),
            unless: self
                .unless
                .iter()
                .map(|fact| members(fact.iter().map(Premise::form).collect()))
                .collect(),
            assert: members(self.assert.iter().map(Fact::form).collect()),
            retract: members(self.retract.iter().map(Fact::form).collect()),
            keys: self.keys.clone(),
        }
    }

    /// The form, printed as the notation's data.
    pub fn form(&self) -> Syntax {
        self.core().form()
    }

    /// The same definition without its keys: what it is, and not what is
    /// said about it.
    pub fn bare(&self) -> Definition {
        Definition {
            keys: Vec::new(),
            ..self.clone()
        }
    }

    /// Whether this writes once, when it is applied, and leaves no rule:
    /// an `assert` or a `retract`, and an `induce` whose premises, if it has any, each work out the entity
    /// of what it writes from what is written out, as a send's do,
    /// `({:relation :app.todo/create :payload {:title "milk"}} entity-from ?invocation)`.
    pub(crate) fn writes_once(&self) -> bool {
        (self.kind.once() || self.kind == Kind::Induce)
            && self.unless.is_empty()
            && self.when.iter().all(|premise| {
                matches!(premise, Premise::Formula { name, output: Syntax::Variable(_), .. }
                    if name == "entity-from")
            })
    }

    /// The attributes this rule reads where they must hold.
    pub(crate) fn read_attributes(&self) -> impl Iterator<Item = &str> {
        self.when.iter().filter_map(|premise| match premise {
            Premise::Fact(fact) => match &fact.the {
                The::Attribute(attribute) => Some(attribute.as_str()),
                _ => None,
            },
            _ => None,
        })
    }

    /// The relation this rule asserts though it fires it, as it stands or
    /// through what `rests_on` says an attribute is concluded from: `None` where it reads a
    /// command, which is there for one round, and where it asserts nothing
    /// that fires it.
    pub(crate) fn refires(
        &self,
        rests_on: impl Fn(&str) -> std::collections::BTreeSet<String>,
    ) -> Option<&str> {
        let read = self.when.iter().filter_map(|premise| match premise {
            Premise::Fact(fact) => Some(&**fact),
            _ => None,
        });
        if read
            .clone()
            .any(|fact| super::resolve::is_channel(&fact.layer))
        {
            return None;
        }
        // A fact in one layer is no write into another.
        let apart = |one: &Syntax, other: &Syntax| {
            let named = |layer: &Syntax| matches!(layer, Syntax::Constant(_));
            named(one) && named(other) && one != other
        };
        let read: Vec<_> = read
            .filter_map(|fact| match &fact.the {
                The::Attribute(read) if self.fires_on(read) => Some((fact, rests_on(read))),
                _ => None,
            })
            .collect();
        self.assert.iter().find_map(|written| {
            let The::Attribute(the) = &written.the else {
                return None;
            };
            read.iter()
                .any(|(fact, rests)| {
                    rests.contains(the)
                        && !(fact.the == written.the && apart(&fact.layer, &written.layer))
                })
                .then_some(the.as_str())
        })
    }

    /// The relations it fires on, `:on`: one, or the members of a set.
    pub(crate) fn triggers(&self) -> impl Iterator<Item = &str> {
        let on = self.key("on").into_iter();
        on.flat_map(|on| super::members(on).unwrap_or_else(|| vec![on]))
            .filter_map(Syntax::as_label)
    }

    /// Whether a fact of the relation `attribute` fires it: one of its
    /// triggers where it is written with any, `:on`, and any relation its
    /// premises read where it is not.
    fn fires_on(&self, attribute: &str) -> bool {
        match self.key("on") {
            Some(_) => self.triggers().any(|on| on == attribute),
            None => self.read_attributes().any(|read| read == attribute),
        }
    }

    /// The value of the key `name`.
    pub fn key(&self, name: &str) -> Option<&Syntax> {
        self.keys
            .iter()
            .find_map(|(key, value)| (key == name).then_some(value))
    }

    /// The primitive form `written` is, every member primitive.
    pub fn read(written: &Syntax) -> Result<Definition, Refusal> {
        let core = Core::read(written)?.ok_or_else(|| {
            (
                Path::new(),
                Error::Refused(format!(
                    "{written} is no core form, `deduce`, `induce`, `assert` or `retract`"
                )),
            )
        })?;
        Definition::of(&core)
    }

    /// The primitive form `core` is, where every member is primitive.
    pub fn of(core: &Core) -> Result<Definition, Refusal> {
        let premise = |member: &Member| {
            Premise::read(&member.form).map_err(|error| (member.written(&[]), error))
        };
        let fact = |member: &Member| match Fact::read(&member.form) {
            Ok(Some(fact)) => Ok(fact),
            Ok(None) => Err((
                member.written(&[]),
                Error::Refused(format!(
                    "{} is no primitive fact: `(:memory claim-one {{:the … :of … :is …}})`",
                    member.form
                )),
            )),
            Err(error) => Err((member.written(&[]), error)),
        };
        Ok(Definition {
            kind: core.kind,
            when: core.when.iter().map(premise).collect::<Result<_, _>>()?,
            unless: core
                .unless
                .iter()
                .map(|fact| fact.iter().map(premise).collect::<Result<_, _>>())
                .collect::<Result<_, _>>()?,
            assert: core.assert.iter().map(fact).collect::<Result<_, _>>()?,
            retract: core.retract.iter().map(fact).collect::<Result<_, _>>()?,
            keys: core.keys.clone(),
        })
    }
}

/// Whether `written` is primitive: a fact, a formula or a constraint as
/// [`Premise::read`] reads one.
pub fn is_primitive(written: &Syntax) -> bool {
    matches!(Fact::read(written), Ok(Some(_)))
}

/// Sets of `forms`, for a test or a message.
pub fn printed(forms: &[Syntax]) -> String {
    set(forms.to_vec()).to_string()
}
