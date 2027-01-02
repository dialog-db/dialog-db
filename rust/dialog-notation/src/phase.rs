//! The way down: what a definition written in the agreed spelling goes
//! through on its way to the rules Dialog-DB runs, one phase at a time,
//! each phase giving a form that prints and reads back
//! (`guide/src/definitions.md`, "The way down").
//!
//! | phase | function | takes | gives |
//! |---|---|---|---|
//! | read | [`read`] | text | forms, the comment above each as its `:description`; a fact of several relations one fact a relation ([`read::facts`]) |
//! | expand | [`expand`], [`expand_all`], [`expand_once`], [`steps`] | a written form | a core form, [`Core`]: `deduce` or `induce`, still in short names, by Dialog's own words ([`Words`]); a form may stand for several, a `view` whose markup repeats a part for two ([`expand_all`]) |
//! | resolve | [`resolve`] | a core form and the claims | the primitive form, [`Definition`], and the [`Use`]s |
//! | compile | [`compile`] | a primitive form | Dialog-DB's rules and facts, [`Compiled`] |
//!
//! ```clj
//! ; written
//! (rule (_ :grocery/toggle! {:item ?item})
//!   @name :grocery/flip
//!   (?item :grocery/done ?done)
//!   (?done boolean-not ?flipped)
//!   (assert (?item :grocery/done ?flipped)))
//!
//! ; expanded: a core form, short names
//! (induce {:when #{(_ :grocery/toggle! {:item ?item})
//!                  (?item :grocery/done ?done)
//!                  (?done boolean-not ?flipped)}
//!          :assert #{(?item :grocery/done ?flipped)}
//!          :on _})
//!
//! ; resolved: the primitive form
//! (induce {:when #{(:channel claim-one
//!                    {:the :demo.grocery/toggle :of _ :is {:item (entity ?item) ... _}})
//!                  (:memory claim-one {:the :demo.grocery/done :of ?item :is (boolean ?done)})
//!                  (?done boolean-not ?flipped)}
//!          :assert #{(:memory claim-one
//!                      {:the :demo.grocery/done :of ?item :is ?flipped})}
//!          :on :demo.grocery/toggle})
//! ```
//!
//! A primitive form is readable input too: a document may write
//! `(induce {…})` or `(deduce {…})` with every fact primitive, and it
//! compiles to the rules the written form it stands for compiles to.
//!
//! A `select` is no definition of the design, so it is not expanded:
//! what it reads is resolved by the resolve phase, fact by fact
//! ([`resolve::body`]), and given to the analyzer as the reads
//! Dialog-DB is asked ([`ask`]).

pub(crate) mod arguments;
pub mod claim;
pub mod compile;
pub mod core;
pub mod defined;
pub mod engine;
pub mod expand;
pub mod handler;
pub mod primitive;
pub mod read;
pub(crate) mod read_back;
pub mod resolve;

pub(crate) mod answer;
pub(crate) mod ask;
pub(crate) mod blank;
pub(crate) mod closure;
pub(crate) mod document;
pub(crate) mod fold;
pub(crate) mod marked;
pub(crate) mod members;
pub(crate) mod negated;
pub mod optional;
pub(crate) mod place;
pub(crate) mod query;
pub(crate) mod subject;
pub(crate) mod unmarked;
pub(crate) mod unranked;
pub(crate) mod view;
pub(crate) mod whole;

pub use self::claim::{Claim, Relations, Type, invocation};
pub use self::compile::{Compiled, compile};
pub use self::core::{Core, Kind, Member};
pub use self::document::declare;
pub use self::expand::{Expanded, Expansion, Macro, Words, expand, expand_all, expand_once, steps};
pub use self::primitive::{Definition, Fact, Premise, Selector, The};
pub use self::read::read;
pub use self::resolve::{Resolved, Use, resolve};

use dialog_corpus::Value;
use dialog_query::formula::name::short;

use crate::Error;
use crate::syntax::{Parameters, Syntax};
use crate::written::{Path, Segment};

/// A refusal of a phase, at the way into the form as written.
pub type Refusal = (Path, Error);

/// Why a form is refused: every problem of it that is one by itself, by
/// the place it is written at. The same ones in every order the form is
/// written in, one at least.
///
/// A problem that only follows from another is not among them: what a
/// premise that is refused would have bound is not said to be unbound.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Refusals(Box<Refusal>, Vec<Refusal>);

impl Refusals {
    /// The refusals `found`, an error where there is one.
    pub(crate) fn gathered(found: Vec<Refusal>) -> Result<(), Refusals> {
        let mut found = found.into_iter();
        match found.next() {
            Some(first) => Err(Refusals::of(first, found)),
            None => Ok(()),
        }
    }

    /// `refusal` and `others`, by the place each is written at, and each
    /// said once.
    pub(crate) fn of(refusal: Refusal, others: impl IntoIterator<Item = Refusal>) -> Refusals {
        let place = |(at, error): &Refusal| (at.clone(), error.to_string());
        let mut others: Vec<Refusal> = others.into_iter().collect();
        let mut first = refusal;
        for other in &mut others {
            if place(other) < place(&first) {
                std::mem::swap(&mut first, other);
            }
        }
        others.sort_by_cached_key(place);
        others.dedup();
        others.retain(|other| *other != first);
        Refusals(Box::new(first), others)
    }

    /// `found`, refused for each of `said` too where there are any. One of
    /// `found` at a part `said` refuses, in it or around it is left out: it
    /// may follow from that.
    pub(crate) fn beside<T>(said: Vec<Refusal>, found: Result<T, Refusals>) -> Result<T, Refusals> {
        let follows = |place: &Path| {
            said.iter()
                .any(|(at, _)| place.starts_with(at) || at.starts_with(place))
        };
        let others: Vec<Refusal> = match found {
            Ok(found) if said.is_empty() => return Ok(found),
            Ok(_) => Vec::new(),
            Err(refusals) if said.is_empty() => return Err(refusals),
            Err(refusals) => refusals
                .into_iter()
                .filter(|(place, _)| !follows(place))
                .collect(),
        };
        let mut said = said.into_iter();
        let first = said.next().expect("said is not empty here");
        Err(Refusals::of(first, said.chain(others)))
    }

    /// The refusal of the problem written first.
    pub(crate) fn first(self) -> Refusal {
        *self.0
    }

    /// These, each at the way `place` gives for its own.
    pub(crate) fn placed(self, place: &dyn Fn(Path) -> Path) -> Refusals {
        let mut placed = self.into_iter().map(|(at, error)| (place(at), error));
        let first = placed.next().expect("one refusal at least");
        Refusals::of(first, placed)
    }

    /// These, each error passed through `say`.
    pub(crate) fn said(self, say: &dyn Fn(Error) -> Error) -> Refusals {
        let said = |(at, error)| (at, say(error));
        Refusals(
            Box::new(said(*self.0)),
            self.1.into_iter().map(said).collect(),
        )
    }
}

impl From<Refusal> for Refusals {
    fn from(refusal: Refusal) -> Self {
        Refusals(Box::new(refusal), Vec::new())
    }
}

impl IntoIterator for Refusals {
    type Item = Refusal;
    type IntoIter = std::iter::Chain<std::iter::Once<Refusal>, std::vec::IntoIter<Refusal>>;

    fn into_iter(self) -> Self::IntoIter {
        std::iter::once(*self.0).chain(self.1)
    }
}

/// Whether `word` types a value or a collection's key: a type,
/// `keyword` or `any`, or `position`, the key of a positional relation,
/// `{position entity}`. Written bare as a map's key it is a key type,
/// never a member.
pub fn is_type_word(word: &str) -> bool {
    word == "keyword"
        || word == "any"
        || word == claim::POSITION
        || crate::primitive::TYPES.contains(&word)
}

/// Whether `tree` is written as a fact, `(subject :relation value …)`:
/// an application whose operator is a subject, a variable, `_` or an
/// entity, and whose first part is a relation. A variable in the first
/// part is a relation only where the subject is an entity: a pattern of
/// a rule about syntax, `(?name ?this … ?fields)`, is no fact. A send,
/// a relation and its payload written with no entity,
/// `(:todo/create {…})`, is a fact too ([`subjectless`]): where it is
/// written, resolving gives it the entity of its invocation
/// ([`subject`]).
pub(crate) fn is_fact(tree: &Syntax) -> bool {
    if subjectless(tree) {
        return true;
    }
    let Syntax::Application(subject, operand) = tree else {
        return false;
    };
    // A relation and its value at least: `(:text ?n)` is a wrapper of
    // the older spelling, no fact.
    if !operand.terms.is_empty() || operand.items.len() < 2 {
        return false;
    }
    let Some(first) = operand.items.first() else {
        return false;
    };
    match &**subject {
        Syntax::Variable(_) | Syntax::Blank => first.as_label().is_some(),
        Syntax::Constant(Value::Entity(_)) => {
            first.as_label().is_some() || matches!(first, Syntax::Variable(_))
        }
        _ => false,
    }
}

/// Whether `tree` is a fact written with no subject, `(:todo/create
/// {:title "Buy milk"})`: a relation, a keyword of a domain and a name,
/// and its value alone, or with the layer it is in, `(:todo/create {…}
/// :in channel:outbox)`: a send, whose entity, the invocation, the
/// compiler derives from the relation and the payload ([`subject`]). A
/// keyword with no `/`, `(:text ?n)`, is a wrapper of the older spelling, no relation.
///
/// The reader gives a call written as one record of field names as the
/// call of its fields (`form.rs`): `(:todo/create {:title "Buy milk"})`
/// reads as `(:todo/create {:title "Buy milk"})`, and a member `:of` beside
/// others as the call's first part. Such a call is the fact of that record
/// ([`subjectless_value`]), whatever its members are named. A call of a
/// formula of the older spelling has the same shape, `(:boolean-not ?d
/// is: ?f)`, and is told apart by its name: one of the formulas the
/// notation compiles ([`formula_name`]) is no fact.
pub(crate) fn subjectless(tree: &Syntax) -> bool {
    let Syntax::Application(relation, operand) = tree else {
        return false;
    };
    let shaped = match (operand.terms.is_empty(), operand.items.as_slice()) {
        (true, [_]) => true,
        (true, [_, key, _]) => key.as_label() == Some("in"),
        (true, _) => false,
        (false, items) => items.len() <= 1,
    };
    shaped && relation.as_label().is_some_and(relation_name)
}

/// Whether the keyword `name` is a relation's, `:todo/create`, which a fact
/// written with no subject begins with, and no formula's of the older
/// spelling ([`formula_name`]).
pub(crate) fn relation_name(name: &str) -> bool {
    name.contains('/') && !formula_name(name)
}

/// Whether `name` names a formula the notation compiles, called in the
/// older spelling as `(:boolean-not {:of ?d :is ?f})`: one of Dialog-DB's
/// ([`crate::compile::ENGINE_FORMULAS`]), a source of rows by its cells
/// ([`crate::compile::cells`]), or one whose code is the
/// notation's (`syntax-read`, `syntax-expand`, `syntax-analyze`).
pub(crate) fn formula_name(name: &str) -> bool {
    crate::compile::ENGINE_FORMULAS
        .iter()
        .any(|(known, _)| *known == name)
        || crate::compile::cells(name).is_some()
        || crate::supplied::NAMES.contains(&name)
}

/// The value of a fact written with no subject: its one part, or the
/// record its fields are, as written, `{:title "Buy milk"}`.
pub(crate) fn subjectless_value(tree: &Syntax) -> Option<Syntax> {
    if !subjectless(tree) {
        return None;
    }
    let operand = tree.operand()?;
    if operand.terms.is_empty() {
        return operand.items.first().cloned();
    }
    Some(called_record(operand))
}

/// The record a call of its fields was written as: `(:todo/create
/// {:title text})` reads as the call `(:todo/create title: text)`
/// (`form.rs`), and its parts are the record `{:title text}` again, its
/// part with no name the member `:of`, and a member named as a type word
/// the keyword it was written as.
pub(crate) fn called_record(operand: &Parameters) -> Syntax {
    let name = member_key;
    let mut entries: Vec<(Syntax, Syntax)> = operand
        .items
        .first()
        .map(|of| (name("of"), of.clone()))
        .into_iter()
        .collect();
    entries.extend(
        operand
            .terms
            .iter()
            .map(|(field, value)| (name(field), value.clone())),
    );
    Syntax::Map(entries)
}

/// The parts of a fact of one relation: its subject, `None` where it is
/// written with none, its relation and its value.
pub(crate) fn fact_parts(form: &Syntax) -> Option<(Option<&Syntax>, &Syntax, Syntax)> {
    let Syntax::Application(operator, operand) = form else {
        return None;
    };
    if let Some(value) = subjectless_value(form) {
        return Some((None, operator, value));
    }
    match operand.items.as_slice() {
        [relation, value, ..]
            if operand.terms.is_empty()
                && (operand.items.len() == 2 || applied_layer(form).is_some()) =>
        {
            Some((Some(operator), relation, value.clone()))
        }
        _ => None,
    }
}

/// The placement qualifier on a single relation application.
pub(crate) fn applied_layer(form: &Syntax) -> Option<&Syntax> {
    let operand = form.operand()?;
    match operand.items.as_slice() {
        [_, _, key, layer] if key.as_label() == Some("in") => Some(layer),
        [_, key, layer] if key.as_label() == Some("in") && subjectless(form) => Some(layer),
        _ => None,
    }
}

/// The input, the name and the output of a formula or a constraint
/// written `(input name output)`: `(?d boolean-not ?f)`, `(?a = ?b)`. A
/// list is the input of a formula that takes its two arguments in one, `([?a
/// ?b] math-sum ?c)`, and of an equality, whose sides say one thing whichever
/// is written first: `([1 2] = ?a)` is `(?a = [1 2])`. The name
/// is given short, `boolean-not`, also where it is written in full,
/// `dialog/boolean-not` ([`dialog_query::formula::name`]).
pub(crate) fn formula_parts(tree: &Syntax) -> Option<(&Syntax, &str, &Syntax)> {
    let Syntax::Application(input, operand) = tree else {
        return None;
    };
    if !operand.terms.is_empty() {
        return None;
    }
    let [Syntax::Reference(name), output] = operand.items.as_slice() else {
        return None;
    };
    let name = short(name);
    match &**input {
        Syntax::Variable(_) | Syntax::Blank | Syntax::Constant(_) | Syntax::Map(_) => {
            Some((&**input, name, output))
        }
        Syntax::Tuple(_) if name == "=" || arguments::takes_list(name) => {
            Some((&**input, name, output))
        }
        symbol if is_symbol(symbol) => Some((&**input, name, output)),
        _ => None,
    }
}

/// `head`, a fact, with the value a fold of it picks one of in place of the
/// fold, `(max {:at ?at :item ?i} :by ?at)`: what the fact holds, whichever
/// of them the fold picks.
pub(crate) fn concluded(head: &Syntax) -> Syntax {
    if let Some(of) = crate::primitive::picked(head) {
        return of.clone();
    }
    match head {
        Syntax::Application(operator, operand) if head.applies().is_none() => {
            let mut operand = operand.clone();
            operand
                .items
                .iter_mut()
                .chain(operand.terms.values_mut())
                .for_each(|part| *part = concluded(part));
            Syntax::Application(operator.clone(), operand)
        }
        _ => head.clone(),
    }
}

/// The variable a read's value elects by, `?n` of `(max ?n)` or `(min
/// ?n)`: what a read elects by, one value a subject. Any other value,
/// `(last ?n)` and an elector of anything but a variable among them,
/// elects nothing.
pub(crate) fn elected_variable(value: &Syntax) -> Option<&Syntax> {
    ["max", "min"]
        .into_iter()
        .find_map(|word| wrapped(value, word))
        .filter(|inner| matches!(inner, Syntax::Variable(_)))
}

/// What `(word x)` holds.
pub(crate) fn wrapped<'a>(written: &'a Syntax, word: &str) -> Option<&'a Syntax> {
    match written {
        Syntax::Application(operator, operand)
            if matches!(&**operator, Syntax::Reference(name) if name == word)
                && operand.terms.is_empty() =>
        {
            match operand.items.as_slice() {
                [inner] => Some(inner),
                _ => None,
            }
        }
        _ => None,
    }
}

/// Whether `tree` is a symbol as a value: a name after a quote or a backtick,
/// `'foo/bar`, or a variable or a blank after a quote, which is itself there.
pub(crate) fn is_symbol(tree: &Syntax) -> bool {
    match wrapped(tree, crate::primitive::QUOTE) {
        Some(held) => matches!(
            held,
            Syntax::Reference(_) | Syntax::Variable(_) | Syntax::Blank
        ),
        None => matches!(
            wrapped(tree, crate::primitive::QUASIQUOTE),
            Some(Syntax::Reference(_))
        ),
    }
}

/// Whether `tree` is a form as data, after a quote or a backtick: what is in
/// it is not said of anything.
pub(crate) fn is_data(tree: &Syntax) -> bool {
    matches!(
        tree.applies(),
        Some(crate::primitive::QUOTE | crate::primitive::QUASIQUOTE)
    )
}

/// Whether `tree` is a value of several parts written out: a tuple, a record,
/// or a form as data.
pub(crate) fn is_composite(tree: &Syntax) -> bool {
    matches!(tree, Syntax::Tuple(_) | Syntax::Map(_)) || is_data(tree)
}

/// What `(option x)` holds.
pub(crate) fn option(written: &Syntax) -> Option<&Syntax> {
    wrapped(written, "option")
}

/// What a pattern of a form asks of a key: whether the key may be left
/// out, `(option PATTERN)`, and the pattern of what it holds.
///
/// The mark stands for itself nowhere under a key, so a form that holds
/// the list `(option x)` there is matched by writing it quoted,
/// `'(option x)`.
pub(crate) fn under_key(written: &Syntax) -> (bool, &Syntax) {
    let (may_be_absent, held) = match option(written) {
        Some(inner) => (true, inner),
        None => (false, written),
    };
    (may_be_absent, quoted_option(held).unwrap_or(held))
}

/// The form `(option x)` that `'(option x)` says in a pattern, wherever it
/// stands there: with no quote it is the mark.
pub(crate) fn quoted_option(written: &Syntax) -> Option<&Syntax> {
    wrapped(written, "quote").filter(|quoted| option(quoted).is_some())
}

/// The type word and the term of a typed term, `(text ?x)`, as the engine
/// types it: a `keyword` is the entity it names, and `any` types nothing.
pub(crate) fn typed(written: &Syntax) -> Option<(&str, &Syntax)> {
    match written_type(written)? {
        ("keyword", inner) => Some(("entity", inner)),
        ("any", _) => None,
        typed => Some(typed),
    }
}

/// The cases and the term of a term typed by a listing, `(#[:done :todo]
/// ?x)`: a value read so is one of the cases ([`dialog_query`]'s `among`),
/// whatever the claim it is read by holds.
pub(crate) fn listing(written: &Syntax) -> Option<(Vec<&str>, &Syntax)> {
    let Syntax::Application(operator, operand) = written else {
        return None;
    };
    let (cases, [inner], true) = (
        cases(operator)?,
        operand.items.as_slice(),
        operand.terms.is_empty(),
    ) else {
        return None;
    };
    matches!(inner, Syntax::Variable(_) | Syntax::Blank).then_some((cases, inner))
}

/// The type of a value that is one of `cases`, `#[:open :done]`.
pub(crate) fn variant(cases: Vec<Syntax>) -> Syntax {
    apply(crate::primitive::VARIANT, cases)
}

/// The cases of a choice of constants, `#[:open :done]`: each a keyword, and
/// one at least.
pub(crate) fn cases(written: &Syntax) -> Option<Vec<&str>> {
    let Syntax::Application(_, operand) = written else {
        return None;
    };
    (written.applies() == Some(crate::primitive::VARIANT) && operand.terms.is_empty())
        .then(|| labels(&operand.items))
        .flatten()
}

/// The names of `items` where each is a keyword, and there is one at least.
pub(crate) fn labels(items: &[Syntax]) -> Option<Vec<&str>> {
    let labels: Vec<&str> = items.iter().map(Syntax::as_label).collect::<Option<_>>()?;
    (!labels.is_empty()).then_some(labels)
}

/// The type and the term of a term typed by a record, `({:x text} ?r)`: a
/// value read so is a record that holds a value of its type under each key,
/// whatever the claim it is read by holds.
pub(crate) fn recorded(written: &Syntax) -> Option<(&Syntax, &Syntax)> {
    let Syntax::Application(operator, operand) = written else {
        return None;
    };
    match (&**operator, operand.items.as_slice()) {
        (Syntax::Map(members), [inner @ (Syntax::Variable(_) | Syntax::Blank)])
            if !members.is_empty() && operand.terms.is_empty() =>
        {
            Some((operator, inner))
        }
        _ => None,
    }
}

/// The type and the term of a term typed by more than a word: by a listing
/// ([`listing`]) or by a record ([`recorded`]).
pub(crate) fn stating(written: &Syntax) -> Option<(claim::Type, &Syntax)> {
    if let Some((cases, inner)) = listing(written) {
        let cases = cases.into_iter().map(str::to_string).collect();
        return Some((claim::Type::Enum(cases), inner));
    }
    let (kind, inner) = recorded(written)?;
    Some((claim::Type::read(kind).ok()?, inner))
}

/// `term` typed by `kind`, as an author writes it: `(text ?x)`, `(#[:a :b]
/// ?x)` or `({:x text} ?r)`.
pub(crate) fn stated(kind: &claim::Type, term: Syntax) -> Syntax {
    Syntax::Application(
        Box::new(kind.form()),
        crate::syntax::Parameters {
            items: vec![term],
            terms: Default::default(),
        },
    )
}

/// The type word and the term of a typed term as it is written,
/// `(text ?x)`, `(keyword ?x)` or `(any ?x)`: any type a claim declares by
/// a word, which chooses the claim of that type
/// ([`claim::Relations::fitting`]). One typed by a listing is a keyword's
/// here, and one typed by a record an `any`'s; [`stating`] is what they say.
pub(crate) fn written_type(written: &Syntax) -> Option<(&str, &Syntax)> {
    if let Some((_, inner)) = listing(written) {
        return Some(("keyword", inner));
    }
    if let Some((_, inner)) = recorded(written) {
        return Some(("any", inner));
    }
    match written {
        Syntax::Application(operator, operand) if operand.terms.is_empty() => {
            match (&**operator, operand.items.as_slice()) {
                (Syntax::Reference(word), [inner])
                    if (crate::primitive::TYPES.contains(&word.as_str())
                        || matches!(word.as_str(), "keyword" | "any"))
                        && matches!(inner, Syntax::Variable(_) | Syntax::Blank) =>
                {
                    Some((word, inner))
                }
                _ => None,
            }
        }
        _ => None,
    }
}

/// `written`, a value a fact holds, with what is written `(any ?x)` bare:
/// `any` chooses a claim, and says nothing of the variable. Where a
/// `record` is read, a member that may be missing keeps its `any`: none is
/// read yet, and the refusal says it as written.
pub(crate) fn without_any(written: &Syntax, record: bool) -> Syntax {
    if recorded(written).is_some() {
        return written.clone();
    }
    if let Some(("any", inner)) = written_type(written) {
        return inner.clone();
    }
    if let Some(inner) = option(written) {
        return apply("option", vec![without_any(inner, record)]);
    }
    match written {
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| match option(value).and_then(written_type) {
                    Some(("any", _)) if record => (key.clone(), value.clone()),
                    _ => (key.clone(), without_any(value, record)),
                })
                .collect(),
        ),
        written => written.clone(),
    }
}

/// `(integer 4)`: a number read or written where a number type stands,
/// typed by it ([`resolve`](self::resolve)), as its type word and the
/// number.
pub(crate) fn typed_number(written: &Syntax) -> Option<(&str, &Syntax)> {
    match written {
        Syntax::Application(operator, operand) if operand.terms.is_empty() => {
            match (&**operator, operand.items.as_slice()) {
                (Syntax::Reference(word), [inner @ Syntax::Constant(constant)])
                    if claim::number(word) && constant.data_type().is_number() =>
                {
                    Some((word, inner))
                }
                _ => None,
            }
        }
        _ => None,
    }
}

/// The name of a member of a record a key names: `:title`, read as the
/// name `title`, or a member named as a type word, `:text`, read as the
/// keyword. A bare type word, `text`, is a dictionary's key type and no
/// member.
pub(crate) fn member(key: &Syntax) -> Option<&str> {
    match key {
        Syntax::Reference(name)
            if !name.is_empty()
                && name != crate::pattern::REST
                && !name.contains(['/', '.'])
                && !is_type_word(name) =>
        {
            Some(name)
        }
        other => other.as_label(),
    }
}

/// The key a record's member `name` is written under, [`member`]'s
/// inverse: `title` the name, as `:title` reads, and a member named as a
/// type word the keyword `:text`, since the bare word `text` is a keyed
/// collection's key type.
pub(crate) fn member_key(name: &str) -> Syntax {
    match is_type_word(name) {
        true => keyword(name),
        false => Syntax::Reference(name.to_string()),
    }
}

/// `(name items…)`.
pub(crate) fn apply(name: &str, items: Vec<Syntax>) -> Syntax {
    Syntax::Application(
        Box::new(Syntax::Reference(name.to_string())),
        Parameters {
            items,
            terms: Default::default(),
        },
    )
}

/// `(input name output)`: a formula or a constraint.
pub(crate) fn apply_parts(input: Syntax, name: &str, output: Syntax) -> Syntax {
    Syntax::Application(
        Box::new(input),
        Parameters {
            items: vec![Syntax::Reference(name.to_string()), output],
            terms: Default::default(),
        },
    )
}

/// The keyword `:name`.
pub(crate) fn keyword(name: &str) -> Syntax {
    crate::syntax::entity(&format!("{name}:"))
        .map(Syntax::Constant)
        .unwrap_or_else(|_| Syntax::Reference(name.to_string()))
}

/// A set, `#{a b}`: a map whose keys are each the empty name, the empty
/// set one of a blank member.
pub(crate) fn set(members: Vec<Syntax>) -> Syntax {
    if members.is_empty() {
        return Syntax::Map(vec![(Syntax::Reference(String::new()), Syntax::Blank)]);
    }
    Syntax::Map(
        members
            .into_iter()
            .map(|member| (Syntax::Reference(String::new()), member))
            .collect(),
    )
}

/// The members of a set, `#{a b}`; `None` for anything else.
pub(crate) fn members(tree: &Syntax) -> Option<Vec<&Syntax>> {
    if !crate::select::is_set(tree) {
        return None;
    }
    if crate::select::is_empty_set(tree) {
        return Some(Vec::new());
    }
    match tree {
        Syntax::Map(entries) => Some(entries.iter().map(|(_, member)| member).collect()),
        _ => None,
    }
}

/// `base` and then `more`.
pub(crate) fn joined(base: &Path, more: impl IntoIterator<Item = Segment>) -> Path {
    let mut path = base.clone();
    path.extend(more);
    path
}

/// The node at `path` inside `tree`.
pub(crate) fn node_at<'a>(tree: &'a Syntax, path: &[Segment]) -> Option<&'a Syntax> {
    let Some((first, rest)) = path.split_first() else {
        return Some(tree);
    };
    let next = match (tree, first) {
        (Syntax::Said(_, said), Segment::Said(at, of)) => said.get(*at)?.values.get(*of)?,
        (Syntax::Said(form, _), _) => return node_at(form, path),
        (Syntax::Application(_, operand), Segment::Item(at)) => operand.items.get(*at)?,
        (Syntax::Application(_, operand), Segment::Term(name)) => operand.terms.get(name)?,
        (Syntax::Application(operator, _), Segment::Operator) => operator,
        (Syntax::Tuple(items), Segment::Item(at)) => items.get(*at)?,
        (Syntax::Map(entries), Segment::Key(at)) => &entries.get(*at)?.0,
        (Syntax::Map(entries), Segment::Value(at)) => &entries.get(*at)?.1,
        _ => return None,
    };
    node_at(next, rest)
}
