//! What the author of a name nothing defines may have meant.
//!
//! A refusal holds the name alone, [`Error::Undeclared`] and
//! [`Error::Unknown`], and says by itself what is missing. Where the document
//! it is of is at hand, [`advise`] says more, from what the document and the
//! definitions known here already say: a name nearly spelled so, and for a
//! relation the concept to declare, with the type its use asks for. Nothing is
//! looked up for it.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Value;

use crate::phase::claim::{
    Claim, Relations, Type, attribute_shape, to_declare, to_declare_in, used_by,
};
use crate::phase::{
    Words, fact_parts, member, option, resolve, stating, typed, typed_number, wrapped,
};

use crate::primitive::QUASIQUOTE;
use crate::syntax::FORMS;
use crate::written::Segment;
use crate::{Diagnostic, Error, Syntax};

/// The concept to declare for `relation`, as a use names it: a star says how
/// many values that use means, and is no part of a concept's name. Nor is the
/// `!` a command is sent with, and what one carries is its author's to say.
pub(crate) fn declaration(relation: &str) -> String {
    let kind = match relation.ends_with('!') {
        true => "{…}",
        false => "text",
    };
    to_declare(own(relation), kind)
}

/// `name` as a concept declares it: with no colon, star or `!`.
fn own(name: &str) -> &str {
    name.trim_start_matches(':').trim_end_matches(['!', '*'])
}

/// The words a person begins a form with, or a condition.
const WORDS: [&str; 8] = [
    "assert",
    "concept",
    "deduce",
    "retract",
    "rule",
    "select",
    "uninstall",
    "unless",
];

/// The words that stand for what a condition gathers or keeps, and are no form
/// of their own.
const GATHERS: [&str; 6] = ["count", "distinct", "last", "max", "min", "option"];

/// Say of `said`, where it refuses a form for a word nothing defines, which of
/// `words` may be meant.
fn advise_word<'a>(said: &mut Diagnostic, words: impl Iterator<Item = &'a str>) {
    let Some(word) = undefined(said) else {
        return;
    };
    if let Some(near) = near(word, words) {
        said.message = format!("nothing defines `{word}`: did you mean `{near}`?");
    }
}

/// Say of `said`, where it refuses a form for its word, what the rules about
/// syntax know of it: the word one of them takes that may be meant, or, where
/// they take this one, the shape they take it in.
#[cfg(feature = "repository")]
pub(crate) fn advise_rules(said: &mut Diagnostic, rules: &crate::syntax_rules::Rules) {
    let Some(word) = undefined(said) else {
        return;
    };
    if !rules.takes(word) {
        return advise_word(said, rules.words());
    }
    // It is defined, so the form is refused, and not its word.
    if said.path.last() == Some(&Segment::Operator) {
        said.path.pop();
    }
    let shape = said.form.as_ref().and_then(|form| rules.shape(form));
    if let Some(refusal) = &said.refusal {
        said.message = match shape {
            Some(shape) => format!("{refusal}: it is written `{shape}`"),
            None => refusal.to_string(),
        };
    }
}

/// The one of `words` that `word`, which is none of them, may be a slip for.
pub(crate) fn near<'a>(word: &str, words: impl Iterator<Item = &'a str>) -> Option<&'a str> {
    nearest(words.filter_map(|other| Some((slipped(word, other)?, other))))
}

/// The type `word`, which names none, may be meant as: nearly spelled so, or
/// by the word other languages have for it.
pub(crate) fn near_type(word: &str) -> Option<&'static str> {
    match word {
        "string" | "str" | "char" => Some("text"),
        "int" | "number" | "long" => Some("integer"),
        "uint" | "nat" => Some("natural"),
        "double" | "real" | "decimal" => Some("float"),
        "bool" => Some("boolean"),
        "ref" | "id" | "uuid" => Some("entity"),
        _ => near(
            word,
            (crate::primitive::TYPES.into_iter()).chain(["any", "keyword"]),
        ),
    }
}

/// What to write in place of `form`, which begins with a word of another
/// language or of an older release.
fn instead(form: &Syntax) -> Option<String> {
    let word = form.applies()?;
    let items = form.operand().map_or(&[][..], |operand| &operand.items);
    Some(match (word, items) {
        ("claim", _) => "a relation is declared by `concept`".into(),
        ("effect", _) => "a rule that writes holds its conditions and then what it writes, \
                          `(rule (_ :todo/finish! {:todo ?t}) (assert (?t :todo/done true)))`"
            .into(),
        ("view", _) => "a view is written with `view/html`".into(),
        ("not", _) => "what must not hold stands in `unless`".into(),
        ("and", _) => "conditions stand one after another, with no word around them".into(),
        ("or", _) => "write a rule for each case, all with one conclusion, and read that".into(),
        ("<" | "<=" | ">" | ">=" | "=", [left, right]) => {
            format!("it stands between what it compares, `({left} {word} {right})`")
        }
        (word, [relation, ..])
            if !word.contains('/')
                && relation.as_label().is_some_and(|name| name.contains('/')) =>
        {
            format!("a fact begins with its entity, `person:{word}`, or with a variable, `?{word}`")
        }
        _ => return None,
    })
}

/// What in `form`, which nothing takes, is a name written without its colon
/// where a fact has its relation, or a plain word where it has its entity.
fn misnamed(form: &Syntax) -> Option<String> {
    form.operand()?.items.iter().find_map(|part| {
        let Syntax::Application(subject, operand) = part else {
            return None;
        };
        match (&**subject, operand.items.first()?) {
            (_, Syntax::Reference(name)) if name.contains('/') && operand.items.len() > 1 => Some(
                format!("`{name}` is no relation: one is written with a colon, `:{name}`"),
            ),
            (Syntax::Reference(word), relation)
                if !word.contains('/')
                    && relation.as_label().is_some_and(|name| name.contains('/')) =>
            {
                Some(format!(
                    "`{word}` is no entity: one is written `person:{word}`, or as a variable, \
                     `?{word}`"
                ))
            }
            _ => None,
        }
    })
}

/// The word `said` refuses a form for, where nothing defines it.
fn undefined(said: &Diagnostic) -> Option<&str> {
    match said.refusal {
        Some(Error::Unknown(_)) => said.form.as_ref()?.applies(),
        _ => None,
    }
}

/// How far `word` is from `other`, which it may be a slip for: the letters
/// that differ, or none where its halves are swapped, `html/view`.
fn slipped(word: &str, other: &str) -> Option<usize> {
    match (word.split_once('/'), other.split_once('/')) {
        (Some((first, last)), Some((group, own))) if (last, first) == (group, own) => Some(0),
        (Some(_), Some(_)) => apart(word, other).filter(|far| *far != ELSEWHERE),
        (None, None) => slip(word, other),
        _ => None,
    }
}

/// The one of `near` that is the least far, `None` where several are.
fn nearest<'a, F: Ord + Copy>(near: impl Iterator<Item = (F, &'a str)>) -> Option<&'a str> {
    let near: BTreeSet<(F, &str)> = near.collect();
    let mut near = near.into_iter();
    let (least, name) = near.next()?;
    let other = near.next();
    other.is_none_or(|(far, _)| far > least).then_some(name)
}

/// Say of each refusal among `said` of a name nothing defines what its author
/// may have meant, by `relations`, those of the document `trees` among them,
/// and by `words`. A refusal of a word is of the word alone, and not of all the
/// form holds.
pub(crate) fn advise(
    said: &mut [Diagnostic],
    trees: &[Syntax],
    relations: &Relations,
    words: &Words,
) {
    let mut patterns = None;
    for said in said.iter_mut() {
        if !matches!(said.refusal, Some(Error::Unknown(_))) {
            continue;
        }
        let Some(form) = &said.form else {
            continue;
        };
        match form.applies() {
            Some(word)
                if FORMS.contains(&word)
                    || (words.builtins().chain(WORDS).chain(GATHERS))
                        .any(|known| known == word)
                    || patterns
                        .get_or_insert_with(|| quoted_words(trees))
                        .contains(word) =>
            {
                if let Some(message) = misnamed(form) {
                    said.message = message;
                }
            }
            Some(word) => {
                said.message = match instead(form) {
                    Some(instead) => format!("nothing defines `{word}`: {instead}"),
                    None => format!("nothing defines `{word}`"),
                };
                advise_word(said, WORDS.into_iter().chain(words.builtins()));
                said.path.push(Segment::Operator);
            }
            None if matches!(form, Syntax::Reference(word) if word == "//") => {
                said.message = "nothing says what `//` is: a comment begins with `;`".into();
            }
            None => {}
        }
    }
    advise_names(said, trees, relations, false);
}

/// Whether `said` refuses a name as one no concept declares.
pub(crate) fn undeclared(said: &Diagnostic) -> bool {
    matches!(
        said.refusal,
        Some(Error::Undeclared(_) | Error::ClaimlessConcept(..))
    )
}

/// Whether a fact in `tree` is of the name `refusal` is of: a rule about
/// syntax may have written it, where the text does not.
fn names(tree: &Syntax, refusal: &Option<Error>) -> bool {
    let (Some(Error::Undeclared(name)) | Some(Error::ClaimlessConcept(_, name, _))) = refusal
    else {
        return false;
    };
    let mut named = false;
    each(tree, |node| {
        let of = fact_parts(node);
        let of = of.as_ref().and_then(|(_, relation, _)| relation.as_label());
        named |= of.is_some_and(|of| own(of) == own(name));
    });
    named
}

/// [`advise`] of the refusals of a relation alone. Said `again`, with more
/// `relations` than were known, it is of what the text writes itself.
pub(crate) fn advise_names(
    said: &mut [Diagnostic],
    trees: &[Syntax],
    relations: &Relations,
    again: bool,
) {
    let mut said = said.iter_mut().filter(|said| undeclared(said)).peekable();
    if said.peek().is_none() {
        return;
    }
    let declared = trees.iter().filter_map(|tree| match tree.applies() {
        Some("concept") => Some(Claim::marked(tree).ok()?.0),
        _ => None,
    });
    let known = Known {
        relations,
        here: declared.map(|claim| own(&claim.name).to_string()).collect(),
    };
    for said in said {
        let Some(Segment::Item(at)) = said.path.first() else {
            continue;
        };
        if let Some(tree) = trees.get(*at)
            && (!again || names(tree, &said.refusal))
            && let Some(message) = known.advice(&said.refusal, tree)
        {
            said.message = message;
        }
    }
}

/// The words of the forms `trees` hold behind a backtick, as a rule about
/// syntax says the forms it takes.
fn quoted_words(trees: &[Syntax]) -> BTreeSet<String> {
    let mut words = BTreeSet::new();
    for tree in trees {
        each(tree, |node| {
            if let Some(word) = wrapped(node, QUASIQUOTE).and_then(Syntax::applies) {
                words.insert(word.to_string());
            }
        });
    }
    words
}

/// Call `see` with each part of `tree`, itself among them.
fn each<'a>(tree: &'a Syntax, mut see: impl FnMut(&'a Syntax)) {
    let mut open = vec![tree];
    while let Some(node) = open.pop() {
        see(node);
        match node {
            Syntax::Application(operator, operand) => {
                open.push(operator);
                open.extend(&operand.items);
                open.extend(operand.terms.values());
            }
            Syntax::Map(entries) => {
                open.extend(entries.iter().flat_map(|(key, value)| [key, value]));
            }
            Syntax::Tuple(items) => open.extend(items),
            Syntax::Said(form, _) => open.push(form),
            _ => {}
        }
    }
}

/// The names declared where a document is read.
struct Known<'a> {
    relations: &'a Relations,
    /// Those the document itself declares.
    here: BTreeSet<String>,
}

impl Known<'_> {
    /// What to say of `refusal`, of a name used in the form `tree`, where it
    /// is more than it says itself.
    fn advice(&self, refusal: &Option<Error>, tree: &Syntax) -> Option<String> {
        let (name, lead, given) = match refusal {
            Some(Error::Undeclared(name)) => {
                let lead = format!("{name} is a relation no concept declares");
                (name.trim_start_matches(':'), lead, None)
            }
            Some(Error::ClaimlessConcept(form, name, kind)) => {
                let lead = format!("{form} concludes `:{name}`, a relation no concept declares");
                (name.as_str(), lead, Some(kind.clone()))
            }
            _ => return None,
        };
        // What the notation itself reads is none to declare.
        if !name.contains('/') {
            return None;
        }
        let uses = Uses::of(tree, self.relations);
        let values: Vec<&Syntax> = (uses.facts.iter())
            .filter(|(of, _)| own(of) == own(name))
            .map(|(_, value)| value)
            .collect();
        let kind = given
            .or_else(|| values.iter().find_map(|value| uses.kind(value)))
            .or_else(|| {
                // A value whose type isn't known is taken by `any` alone.
                let known = |value: &&&Syntax| {
                    !matches!(value, Syntax::Variable(_) | Syntax::Blank) && option(value).is_none()
                };
                values.iter().find(known).map(|_| "any".into())
            })
            .unwrap_or_else(|| match name.ends_with('!') {
                true => "{…}".into(),
                false => "text".into(),
            });
        let concept = match self.domain(own(name)) {
            Some(domain) => to_declare_in(own(name), &kind, &domain),
            None => to_declare(own(name), &kind),
        };
        let used = match refusal {
            Some(Error::ClaimlessConcept(..)) if attribute_shape(own(name)) => used_by(&concept),
            _ => "",
        };
        let declare = format!("declare it, `{concept}`{used}");
        Some(match self.meant(own(name), &values) {
            Some(near) => {
                let suffix = &name[own(name).len()..];
                format!("{lead}: did you mean `:{near}{suffix}`? If not, {declare}")
            }
            None => format!("{lead}: {declare}"),
        })
    }

    /// Each concept a person declared, by its name.
    fn concepts(&self) -> impl Iterator<Item = (&str, &Claim)> {
        let claims = self.relations.every();
        claims
            .filter(|claim| !claim.the.starts_with("dialog."))
            .map(|claim| (own(&claim.name), claim))
            .filter(|(name, _)| name.contains('/') && !attribute_shape(name))
    }

    /// The declared name that `name`, which is none, may be a slip for: the one
    /// spelled nearly as it is, or the one alike after the slash that takes
    /// `values`. One of the document's own goes before any other, and where
    /// several are as near, none is said.
    fn meant(&self, name: &str, values: &[&Syntax]) -> Option<&str> {
        nearest(self.concepts().filter_map(|(other, claim)| {
            let far = apart(name, other).filter(|_| other != name)?;
            let holds = values
                .iter()
                .all(|value| claim.value.misfit(value).is_none());
            holds.then_some(((!self.here.contains(other), far), other))
        }))
    }

    /// The domain to keep the facts of `name` in: that of the concepts with
    /// the same word before the slash, or else the only one the document's
    /// concepts have. None where there is no one such domain, or where another
    /// concept keeps its facts there by the same word.
    fn domain(&self, name: &str) -> Option<String> {
        let (group, word) = name.split_once('/')?;
        let only = |mine: &dyn Fn(&str) -> bool| {
            let of = self.concepts().filter(|(name, _)| mine(name));
            let domains: BTreeSet<&str> = of
                .filter_map(|(_, claim)| Some(claim.the.split_once('/')?.0))
                .filter(|domain| !domain.starts_with(crate::phase::claim::INFERRED))
                .collect();
            match domains.len() {
                1 => domains.first().map(|domain| domain.to_string()),
                _ => None,
            }
        };
        let alike = |other: &str| other.split_once('/').is_some_and(|(of, _)| of == group);
        let domain = only(&alike).or_else(|| only(&|name| self.here.contains(name)))?;
        let the = format!("{domain}/{word}");
        (attribute_shape(&the) && self.relations.kept_under(&the).is_empty()).then_some(domain)
    }
}

/// How far `name` is from `other`, a declared name it may be a slip for: the
/// letters that differ, or, past any slip, [`ELSEWHERE`] where only the word
/// before the slash is another.
fn apart(name: &str, other: &str) -> Option<usize> {
    let (group, word) = name.split_once('/')?;
    let (other_group, other_word) = other.split_once('/')?;
    match (slip(group, other_group), slip(word, other_word)) {
        (Some(group), Some(word)) => Some(group + word),
        (None, Some(0)) => Some(ELSEWHERE),
        _ => None,
    }
}

/// How far a name is from one alike after the slash alone.
const ELSEWHERE: usize = usize::MAX;

/// How many letters are to be put in, left out, changed or swapped with the
/// next to make `word` into `other`, where they are few enough for a slip: one
/// in a word of three, two in one of six.
fn slip(word: &str, other: &str) -> Option<usize> {
    let (word, other): (Vec<char>, Vec<char>) = (word.chars().collect(), other.chars().collect());
    let allowed = match word.len().min(other.len()) {
        0..3 => 0,
        3..6 => 1,
        _ => 2,
    };
    if word.len().abs_diff(other.len()) > allowed {
        return None;
    }
    // The rows of the distances of each start of `word` from each of `other`.
    let mut rows: Vec<Vec<usize>> = vec![(0..=other.len()).collect()];
    for (at, letter) in word.iter().enumerate() {
        let above = &rows[at];
        let mut row = vec![at + 1];
        for (to, of) in other.iter().enumerate() {
            let changed = above[to] + usize::from(letter != of);
            let mut least = changed.min(above[to + 1] + 1).min(row[to] + 1);
            if at > 0 && to > 0 && *letter == other[to - 1] && word[at - 1] == *of {
                least = least.min(rows[at - 1][to - 1] + 1);
            }
            row.push(least);
        }
        rows.push(row);
    }
    let far = rows.last()?.last().copied()?;
    (far <= allowed).then_some(far)
}

/// What a form says of the values it names.
struct Uses {
    /// Each fact in it, by its relation as written, with its value.
    facts: Vec<(String, Syntax)>,
    /// What each variable of it is read as.
    types: BTreeMap<String, Vec<Type>>,
    /// The variables that stand where an entity does.
    entities: BTreeSet<String>,
}

impl Uses {
    fn of(tree: &Syntax, relations: &Relations) -> Self {
        let mut uses = Uses {
            facts: Vec::new(),
            types: BTreeMap::new(),
            entities: BTreeSet::new(),
        };
        let mut read = Vec::new();
        each(tree, |node| {
            if let Some((subject, relation, value)) = fact_parts(node)
                && let Some(name) = relation.as_label()
            {
                if let Some(Syntax::Variable(subject)) = subject {
                    uses.entities.insert(subject.clone());
                }
                uses.facts.push((name.to_string(), value));
                read.push(node.clone());
            }
        });
        uses.types = resolve::variable_types(&read, relations, |claim| &claim.value);
        uses
    }

    /// The type of `value`, as a concept writes it, where the form says it.
    fn kind(&self, value: &Syntax) -> Option<String> {
        if let Some(inner) = option(value) {
            return self.kind(inner);
        }
        if let Some((kind, _)) = stating(value) {
            return Some(kind.form().to_string());
        }
        if let Some((word, _)) = typed_number(value) {
            return Some(word.to_string());
        }
        if let Some((word, _)) = typed(value) {
            return Some(word.to_string());
        }
        let word = match value {
            Syntax::Variable(name) => match self.types.get(name).map(Vec::as_slice) {
                Some([Type::Any]) | None if self.entities.contains(name) => "entity",
                Some([Type::Any]) | None => return None,
                Some([kind]) => return Some(kind.form().to_string()),
                Some(_) => return None,
            },
            Syntax::Map(entries) if !entries.is_empty() => {
                let members: Option<Vec<String>> = entries
                    .iter()
                    .map(|(key, value)| {
                        let kind = self.kind(value).unwrap_or_else(|| "text".into());
                        Some(format!(":{} {kind}", member(key)?))
                    })
                    .collect();
                return Some(format!("{{{}}}", members?.join(" ")));
            }
            Syntax::Constant(Value::String(_)) => "text",
            Syntax::Constant(Value::Boolean(_)) => "boolean",
            Syntax::Constant(Value::UnsignedInt(_)) => "natural",
            Syntax::Constant(Value::SignedInt(_)) => "integer",
            Syntax::Constant(Value::Float(_)) => "float",
            Syntax::Constant(Value::Entity(_)) if value.as_label().is_some() => "keyword",
            Syntax::Constant(Value::Entity(_)) => "entity",
            _ => return None,
        };
        Some(word.into())
    }
}
