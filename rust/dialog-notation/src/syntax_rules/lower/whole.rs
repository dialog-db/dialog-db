//! Lowering for the engine alone: a rule about syntax made the ordinary
//! `deduce` rules the engine evaluates whole, the pattern too.
//!
//! Where [`lower`](super) keeps of a form what the notation's matcher
//! read of it, this keeps the form as it is and leaves the reading to
//! the engine. A form is kept as facts of its entity: the word it
//! applies, under [`OPERATOR`], the value its tree is kept as
//! ([`Syntax::value`]), under [`VALUE`], and the name of each of its
//! named parts, under [`KEY`]. The pattern is written as what it says of
//! that value:
//!
//! - the word the pattern applies is a premise of its own, read by the
//!   index, so that a rule looks at the forms of its word alone;
//! - the parts of the form are a pattern over the value, a record for a
//!   node, a list for its parts in order;
//! - a member of a set, and an entry of a map, is a premise of the
//!   engine's `collection-member` over the entries the value keeps;
//! - a template is the value its form is kept as, built by the engine
//!   from what the premises bind, whatever relation concludes it; a
//!   variable only the templates name is the node of a variable that
//!   says it is the expansion's own ([`FRESH`]).
//!
//! What a rule concludes about a form by one of the notation's own
//! relations ([`Conclusion`]) is the value alone, as it is for a
//! relation of its author's own. Nothing of the rule is in it, its name
//! least of all, so the rules it is lowered to are the same rules under
//! any name, under none, and however its variables are called and its
//! premises ordered. Which rule a conclusion came through is said by
//! the copy the driver compiles in the rule's place
//! ([`origin`](super::origin)), and is no part of the rule.
//!
//! This is what a rule about syntax means: the engine's evaluation of
//! the rule its author wrote. What the engine cannot say yet is refused
//! here, naming what it is and saying that it is not yet supported on
//! the engine; each such refusal is a gap of the engine, listed in
//! `design/macros/engine-gaps.md`. Nothing is lowered to a rule that
//! means something else.

use super::*;

/// The relation the word a form applies is kept under, as text.
pub const OPERATOR: &str = "syntax-form/operator";

/// The relation the value a form's tree is kept as is kept under.
pub const VALUE: &str = "syntax-form/value";

/// The relation each name of a named part of a form is kept under, as
/// text: `(app/do {:effect … :when …})` has the keys `effect` and
/// `when`. A rule that takes a form which leaves a key out says so by
/// it, since the engine negates one premise and a pattern over the value
/// is several.
pub const KEY: &str = "syntax-form/key*";

/// The attribute the facts of [`KEY`] are kept under.
pub const KEY_ATTRIBUTE: &str = "syntax.form/key";

/// The attribute the facts of [`OPERATOR`] are kept under.
pub const OPERATOR_ATTRIBUTE: &str = "syntax.form/operator";

/// The attribute the facts of [`VALUE`] are kept under.
pub const VALUE_ATTRIBUTE: &str = "syntax.form/value";

/// The relation a form is kept under with its keyword pairs as named
/// parts: the value of the form's word applied to the parts before the
/// pairs, each pair a named part, `(app/do #{…} :name :x (p))` kept as
/// `(app/do #{…} name: :x)` is. The pairs are worked out once, where the
/// form is kept ([`keyed`]), and read by key as any record is:
/// `(?f :syntax-form/keyed {:operand {:terms {:name ?name}}})`.
pub const KEYED: &str = "syntax-form/keyed";

/// The attribute the facts of [`KEYED`] are kept under.
pub const KEYED_ATTRIBUTE: &str = "syntax.form/keyed";

/// The relation the parts of a form after its keyword pairs are kept
/// under, as the value of the list of them.
pub const AFTER: &str = "syntax-form/after-keywords";

/// The attribute the facts of [`AFTER`] are kept under.
pub const AFTER_ATTRIBUTE: &str = "syntax.form/after-keywords";

/// The relation the keyword pairs of a form are kept under in the order
/// written, as the list of a list of two for each: what a rule that writes
/// the keys or the values apart, `[... ?key]`, reads.
pub const KEYWORDS: &str = "syntax-form/keywords";

/// The attribute the facts of [`KEYWORDS`] are kept under.
pub const KEYWORDS_ATTRIBUTE: &str = "syntax.form/keywords";

/// The relation the key of each map in a form is kept under, as a list of
/// the key as the map keeps it and the key as a part of the form is, which a
/// variable for a key takes: `{:name ?n}` keeps the name, and `:name` alone
/// is a keyword.
pub const MAP_KEY: &str = "syntax-form/map-key*";

/// The attribute the facts of [`MAP_KEY`] are kept under.
pub const MAP_KEY_ATTRIBUTE: &str = "syntax.form/map-key";

/// The claims of the relations a form is kept under, beside
/// [`CLAIMS`](super::CLAIMS).
pub const FORM_CLAIMS: &str = r#"
(claim (:syntax-form/operator text) :syntax.form/operator)
(claim (:syntax-form/value any) :syntax.form/value)
(claim (:syntax-form/key* text) :syntax.form/key)
(claim (:syntax-form/keyed any) :syntax.form/keyed)
(claim (:syntax-form/after-keywords any) :syntax.form/after-keywords)
(claim (:syntax-form/keywords any) :syntax.form/keywords)
(claim (:syntax-form/map-key* any) :syntax.form/map-key)
"#;

/// A form with its keyword pairs read out of its parts: the form's word
/// applied to the parts before the pairs with each pair a named part,
/// the list of the parts after the pairs, and the list of the pairs in the
/// order written, each a list of the keyword and its value.
///
/// The pairs begin at the first part that is a keyword and go on two
/// parts at a time while the first of the two is a keyword and a part
/// follows it. A form with no keyword among its parts has no pair, every
/// part before them and none after. `None` where the form applies no
/// word, or a keyword stands twice, or names a part the form already
/// names: a record holds a key once.
pub fn keyed(form: &Syntax) -> Option<(Syntax, Syntax, Syntax)> {
    let Syntax::Application(operator, operand) = form else {
        return None;
    };
    let items = &operand.items;
    let from = items
        .iter()
        .position(|item| item.as_label().is_some())
        .unwrap_or(items.len());
    let mut terms = operand.terms.clone();
    let mut pairs = Vec::new();
    let mut at = from;
    while at + 1 < items.len() {
        let Some(label) = items[at].as_label() else {
            break;
        };
        if terms
            .insert(label.to_string(), items[at + 1].clone())
            .is_some()
        {
            return None;
        }
        pairs.push(Syntax::Tuple(items[at..at + 2].to_vec()));
        at += 2;
    }
    Some((
        Syntax::Application(
            operator.clone(),
            Parameters {
                items: items[..from].to_vec(),
                terms,
            },
        ),
        Syntax::Tuple(items[at..].to_vec()),
        Syntax::Tuple(pairs),
    ))
}

/// The key of each map in `form`, once, as [`MAP_KEY`] keeps it: the
/// members of a set have none.
pub fn map_keys(form: &Syntax) -> Vec<Syntax> {
    fn walk(node: &Syntax, out: &mut Vec<Syntax>) {
        match node {
            Syntax::Application(operator, operand) => {
                walk(operator, out);
                for part in operand.items.iter().chain(operand.terms.values()) {
                    walk(part, out);
                }
            }
            Syntax::Map(entries) => {
                for (key, value) in entries {
                    let part = match key {
                        Syntax::Reference(name) if name.is_empty() => None,
                        Syntax::Reference(name) if !phase::is_type_word(name) => {
                            Some(phase::keyword(name))
                        }
                        key => Some(key.clone()),
                    };
                    if let Some(part) = part {
                        let pair = Syntax::Tuple(vec![key.clone(), part]);
                        if !out.contains(&pair) {
                            out.push(pair);
                        }
                    }
                    walk(key, out);
                    walk(value, out);
                }
            }
            Syntax::Tuple(items) => items.iter().for_each(|item| walk(item, out)),
            Syntax::Said(form, said) => {
                walk(form, out);
                for value in said.iter().flat_map(|said| &said.values) {
                    walk(value, out);
                }
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    walk(form, &mut out);
    out
}

/// How often `node` says `... {?key ?value}` of these two names where that
/// takes, or writes, the pairs together: among the parts of a call a pattern
/// says, and in a struct of a call's named parts.
fn pairs_together(node: &Syntax, key: &str, value: &str, pattern: bool) -> usize {
    let of = |rest: &Syntax| match rest {
        Syntax::Map(entries) => matches!(entries.as_slice(),
            [(Syntax::Variable(one), Syntax::Variable(other))] if one == key && other == value),
        _ => false,
    };
    let each = |part: &Syntax| pairs_together(part, key, value, pattern);
    match node {
        Syntax::Application(operator, operand) => {
            let pattern = pattern || form_premise(node).is_some();
            let each = |part: &Syntax| pairs_together(part, key, value, pattern);
            if let Some(fields) = struct_call(operand) {
                return each(operator)
                    + fields
                        .iter()
                        .map(|(name, held)| match dots(name) && of(held) {
                            true => 1,
                            false => each(held),
                        })
                        .sum::<usize>();
            }
            each(operator)
                + operand
                    .items
                    .iter()
                    .map(|part| match pattern && rest_of(part).is_some_and(of) {
                        true => 1,
                        false => each(part),
                    })
                    .sum::<usize>()
                + operand.terms.values().map(each).sum::<usize>()
        }
        Syntax::Map(entries) => entries
            .iter()
            .map(|(key, value)| each(key) + each(value))
            .sum(),
        Syntax::Tuple(items) => items.iter().map(each).sum(),
        _ => 0,
    }
}

/// The two variables of each `... {?key ?value}` the patterns of `rule` say
/// of which something else in the rule names one.
fn written_apart(rule: &Core) -> BTreeSet<(String, String)> {
    let every = || rule.when.iter().chain(&rule.unless).chain(&rule.assert);
    let mut named = Vec::new();
    every().for_each(|member| member.form.variables(&mut named));
    rule.when
        .iter()
        .filter_map(|member| match held(form_premise(&member.form)?.1)? {
            Syntax::Application(_, operand) => pairs_at(operand),
            _ => None,
        })
        .filter(|(_, key, value)| {
            let together: usize = every()
                .map(|member| pairs_together(&member.form, key, value, false))
                .sum();
            let uses = |name: &str| named.iter().filter(|named| *named == name).count();
            uses(key) > together || uses(value) > together
        })
        .map(|(_, key, value)| (key.to_string(), value.to_string()))
        .collect()
}

/// Where among the parts of a call's pattern `... {?key ?value}`
/// stands, with the two variables: the keyword pairs of the form.
fn pairs_at(operand: &Parameters) -> Option<(usize, &str, &str)> {
    operand
        .items
        .iter()
        .enumerate()
        .find_map(|(at, item)| match rest_of(item) {
            Some(Syntax::Map(entries)) if pair(rest_of(item)?) => match entries.as_slice() {
                [(Syntax::Variable(key), Syntax::Variable(value))] => {
                    Some((at, key.as_str(), value.as_str()))
                }
                _ => None,
            },
            _ => None,
        })
}

/// How many keys of a pattern may be left out of a form, each doubling
/// the rules the pattern lowers to.
const OPTIONAL: usize = 3;

/// The engine's partition of the list `of` by the pattern `by`: the
/// members that fit it under `matched`, the others under `rest`.
fn partition(of: Syntax, by: Syntax, matched: Syntax, rest: Syntax) -> Syntax {
    phase::apply_parts(
        record(vec![("of", of), ("by", by)], None),
        crate::compile::PARTITION,
        record(vec![("match", matched), ("rest", rest)], None),
    )
}

/// The key each member of a set is kept under, the empty name, which is no
/// key of a map. A quote of nothing is it, which a document an author writes
/// is refused for (`phase::document`).
fn no_key() -> Syntax {
    phase::apply(QUOTE, Vec::new())
}

/// What the entries of any set are: a set keeps at least one, the empty set
/// one of a blank member.
fn entries_of_a_set() -> Syntax {
    list(
        vec![list(vec![no_key(), Syntax::Blank], None)],
        Some(Syntax::Blank),
    )
}

/// What each part is where `node`, in a pattern each part matches, says what
/// the parts are, however deep it is.
fn each_part(node: &Syntax) -> &Syntax {
    match node {
        Syntax::Tuple(items) => match items.as_slice() {
            [only] => rest_of(only).map_or(node, each_part),
            _ => node,
        },
        _ => node,
    }
}

/// `pattern` with what `shapes` says a variable is where one stands: the
/// empty map for the named parts of a call that has none, and the shape
/// of a set's entries for those of a set.
fn shaped(pattern: &Syntax, shapes: &BTreeMap<String, Syntax>) -> Syntax {
    match pattern {
        Syntax::Variable(name) if shapes.contains_key(name) => shapes[name].clone(),
        Syntax::Application(..) if pattern.applies() == Some(QUOTE) => pattern.clone(),
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(shaped(operator, shapes)),
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|item| shaped(item, shapes))
                    .collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(label, term)| (label.clone(), shaped(term, shapes)))
                    .collect(),
            },
        ),
        // Beside parts it names, a call that has no other says no rest.
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .filter(|(key, value)| {
                    !(dots(key)
                        && matches!(value, Syntax::Variable(name) if shapes.contains_key(name)))
                })
                .map(|(key, value)| (shaped(key, shapes), shaped(value, shapes)))
                .collect(),
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| shaped(item, shapes)).collect())
        }
        _ => pattern.clone(),
    }
}

/// `pattern` with a blank where a variable stands: what tells the
/// members of a part of a set says what fits, and binds nothing. A
/// variable written twice says two parts are alike, so it is kept, and
/// is the pattern's own there.
fn unnamed(pattern: &Syntax) -> Syntax {
    fn count(node: &Syntax, seen: &mut BTreeMap<String, usize>) {
        match node {
            Syntax::Variable(name) => *seen.entry(name.clone()).or_default() += 1,
            Syntax::Application(..) if node.applies() == Some(QUOTE) => {}
            Syntax::Application(operator, operand) => {
                count(operator, seen);
                for part in operand.items.iter().chain(operand.terms.values()) {
                    count(part, seen);
                }
            }
            Syntax::Map(entries) => {
                for (key, value) in entries {
                    count(key, seen);
                    count(value, seen);
                }
            }
            Syntax::Tuple(items) => items.iter().for_each(|item| count(item, seen)),
            _ => {}
        }
    }
    fn blanked(node: &Syntax, seen: &BTreeMap<String, usize>) -> Syntax {
        match node {
            Syntax::Variable(name) if seen.get(name).copied().unwrap_or(0) < 2 => Syntax::Blank,
            Syntax::Application(..) if node.applies() == Some(QUOTE) => node.clone(),
            Syntax::Application(operator, operand) => Syntax::Application(
                Box::new(blanked(operator, seen)),
                Parameters {
                    items: operand
                        .items
                        .iter()
                        .map(|item| blanked(item, seen))
                        .collect(),
                    terms: operand
                        .terms
                        .iter()
                        .map(|(key, term)| (key.clone(), blanked(term, seen)))
                        .collect(),
                },
            ),
            Syntax::Map(entries) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, value)| (blanked(key, seen), blanked(value, seen)))
                    .collect(),
            ),
            Syntax::Tuple(items) => {
                Syntax::Tuple(items.iter().map(|item| blanked(item, seen)).collect())
            }
            other => other.clone(),
        }
    }
    let mut seen = BTreeMap::new();
    count(pattern, &mut seen);
    blanked(pattern, &seen)
}

/// What a variable holds, by where a pattern or a premise binds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Holds {
    /// One form.
    Form,
    /// The parts of a call or of a list after the ones named: a list of
    /// forms.
    Items,
    /// The named parts of a call a struct does not name: a record of
    /// forms.
    Terms,
    /// Every entry of a set or a map, as its value keeps them.
    Entries,
    /// The set a premise gathers, `(distinct ?x)`.
    Gathered,
    /// What a premise that is no pattern binds.
    Other,
    /// A list of lists of forms, nested this deep: what a variable
    /// takes inside a pattern each part matches, itself inside one.
    Deep(usize),
    /// The list of the one form a key of a map holds, or of none where the
    /// map leaves the key out.
    Perhaps,
    /// The keys, or the values, of the keyword pairs of a form: the two
    /// variables of `... {?key ?value}`, which hold the pairs together
    /// as a record and nothing apart.
    Pair,
}

/// `rule` lowered for the engine alone, among the rules `survey` read.
pub(in crate::syntax_rules) fn lowered(rule: &Read, survey: &Survey) -> Result<Lowered, Error> {
    let mut words = Vec::new();
    let mut concludes = Vec::new();
    let mut rules = Vec::new();
    let mut needs = Vec::new();
    let (core, tests) = tested::tested(&rule.core, survey)?;
    for variant in variants(&core)? {
        let mut lowering = Lowering::of(&variant.core);
        let made = lowering.rule(&variant, survey)?;
        for word in lowering.words {
            if !words.contains(&word) {
                words.push(word);
            }
        }
        for conclusion in lowering.concludes {
            if !concludes.contains(&conclusion) {
                concludes.push(conclusion);
            }
        }
        for (made, needed) in made {
            rules.push(made);
            needs.push(needed);
        }
    }
    Ok(Lowered {
        name: rule.name.clone(),
        relations: rule.concludes.clone(),
        words,
        concludes,
        rules,
        needs,
        patterns: Vec::new(),
        heads: Vec::new(),
        tests,
        marks: rule.marks(),
    })
}

/// A rule with each key its patterns say a form may leave out either
/// named or left out.
struct Variant {
    core: Core,
    /// For each key left out, the form it is left out of and the key:
    /// the rule takes no form that has it.
    absent: Vec<(Syntax, String)>,
    /// For each pattern whose `... {?key ?value}` takes no pair,
    /// because the form has more parts before its pairs than the
    /// pattern names before them: the form, how many parts the pattern
    /// names there, and the two variables.
    unpaired: Vec<(Syntax, usize, String, String)>,
    /// The variables that alone take what a key holds that a form may
    /// leave out, `:nick (option ?nick)`, and hold nothing where it does,
    /// in one rule for both ([`Lowering::may_be_left_out`]).
    nothing: BTreeSet<String>,
    /// The two variables of each `... {?key ?value}` that something else in
    /// the rule names one of ([`written_apart`]).
    apart: BTreeSet<(String, String)>,
    /// The variables that are a word, not a relation ([`by_a_word`]).
    words: Vec<String>,
}

/// The variables `node`, a template, writes as members one at a time:
/// after `...` among the parts of a call or a list, or inside a template
/// written once for each part. One that took the members of a set has to
/// hold them as a list of forms for that, where a set spliced into a set
/// is written as the value keeps it.
fn listed(node: &Syntax, out: &mut BTreeSet<String>) {
    let mut each = |parts: &mut dyn Iterator<Item = &Syntax>, set: bool| {
        for part in parts {
            match rest_of(part) {
                Some(Syntax::Variable(name)) => {
                    if !set {
                        out.insert(name.clone());
                    }
                }
                Some(other) => {
                    let mut named = Vec::new();
                    other.variables(&mut named);
                    out.extend(named);
                }
                None => listed(part, out),
            }
        }
    };
    match node {
        Syntax::Application(operator, operand) => {
            each(&mut std::iter::once(&**operator), false);
            each(&mut operand.items.iter(), false);
            each(&mut operand.terms.values(), false);
        }
        Syntax::Map(entries) if crate::select::is_set(node) => {
            each(&mut entries.iter().map(|(_, member)| member), true);
        }
        Syntax::Map(entries) => {
            each(
                &mut entries
                    .iter()
                    .filter(|(key, _)| !dots(key))
                    .flat_map(|(key, value)| [key, value]),
                false,
            );
        }
        Syntax::Tuple(items) => each(&mut items.iter(), false),
        _ => {}
    }
}

/// The variables the templates of `rule` write as members one at a time
/// ([`listed`]), and those a premise reads the members of.
fn membered(rule: &Core) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for member in &rule.assert {
        listed(&member.form, &mut out);
    }
    // A premise that reads the members of what a variable took,
    // `(?members collection-member ?member)`, reads the forms too.
    for member in rule.when.iter().chain(&rule.unless) {
        if let Some((Syntax::Variable(name), "collection-member", _)) =
            phase::formula_parts(&member.form)
        {
            out.insert(name.clone());
        }
    }
    out
}

/// Each of `made` once for each choice, of each pattern that says
/// `... {?key ?value}` among the parts of the form a rule reads, between
/// the form's pairs standing where the pattern says them and the
/// pattern's taking none.
///
/// The notation's matcher reads the pairs from where the pattern says
/// them: a form with more parts before its first keyword fits with no
/// pair taken, those parts and the pairs after them matched by what the
/// pattern says next. A form is kept with its pairs read out once
/// ([`keyed`]), so the two are two rules.
fn paired(made: Vec<Variant>) -> Result<Vec<Variant>, Error> {
    let mut all = Vec::new();
    for variant in made {
        let mut choices = vec![variant];
        let count = choices[0].core.when.len();
        for at in 0..count {
            let read = choices[0].core.when[at].form.clone();
            let Some((subject, value)) = form_premise(&read) else {
                continue;
            };
            let Some(Syntax::Application(_, operand)) = held(value) else {
                continue;
            };
            let Some((place, key, value)) = pairs_at(operand) else {
                continue;
            };
            let (subject, key, value) = (subject.clone(), key.to_string(), value.to_string());
            let mut next = Vec::with_capacity(choices.len() * 2);
            for choice in choices {
                let mut without = Variant {
                    core: choice.core.clone(),
                    absent: choice.absent.clone(),
                    unpaired: choice.unpaired.clone(),
                    nothing: choice.nothing.clone(),
                    apart: choice.apart.clone(),
                    words: choice.words.clone(),
                };
                if let Some(Syntax::Application(_, operand)) = without.core.when[at]
                    .form
                    .operand_mut()
                    .and_then(|operand| operand.items.get_mut(1))
                    .and_then(|value| value.operand_mut())
                    .and_then(|quasi| quasi.items.first_mut())
                {
                    operand.items.remove(place);
                }
                without
                    .unpaired
                    .push((subject.clone(), place, key.clone(), value.clone()));
                next.push(choice);
                next.push(without);
            }
            choices = next;
        }
        all.extend(choices);
    }
    Ok(all)
}

/// What the variables of a pattern written `(option PATTERN)` are
/// where the key is left out: those under `...`, which took no member,
/// and the others, which are bound to nothing.
#[derive(Default)]
struct Optional {
    runs: Vec<String>,
    ones: Vec<String>,
}

impl Optional {
    fn of(pattern: &Syntax) -> Optional {
        let mut optional = Optional::default();
        optional.read(pattern);
        optional
    }

    fn read(&mut self, node: &Syntax) {
        if let Some(repeated) = rest_of(node) {
            repeated.variables(&mut self.runs);
            return;
        }
        match node {
            Syntax::Variable(name) => self.ones.push(name.clone()),
            Syntax::Tuple(items) => items.iter().for_each(|item| self.read(item)),
            Syntax::Map(entries) => entries.iter().for_each(|(key, value)| {
                self.read(key);
                self.read(value);
            }),
            Syntax::Application(operator, operand) => {
                self.read(operator);
                operand
                    .items
                    .iter()
                    .chain(operand.terms.values())
                    .for_each(|item| self.read(item));
            }
            _ => {}
        }
    }
}

/// `rule` once for each choice of the keys its patterns say a form may
/// leave out, `{:key (option PATTERN)}`: the rule is lowered once with
/// the key named, read by `PATTERN`, and once without it, taking no
/// form that has the key. Where the key is left out a variable of
/// `PATTERN` under `...` took no member, so what a template spreads of
/// it is nothing; any other variable of it is bound to nothing, so a
/// premise that names it does not hold of such a form.
///
/// Most keys need no such choice, and are read by one rule whichever way
/// the form is ([`said_whole`]).
fn variants(rule: &Core) -> Result<Vec<Variant>, Error> {
    // Those a conclusion writes by the mark `(option ?name)`: the key it
    // is written under is left out of what is said where it holds nothing.
    let mut nothing =
        crate::pattern::collected::may_be_nothing(rule.when.iter().map(|member| &member.form));
    // One a premise names has to be there, and so has its key.
    let mut rule = rule.clone();
    for member in &mut rule.when {
        if form_premise(&member.form).is_some() {
            member.form = required(&member.form, &nothing);
        }
    }
    let rule = &rule;
    let apart = written_apart(rule);
    // What a premise under `unless` names, or two such keys, is told by a
    // rule for each case. Whether anything is in what `...` took is not:
    // it is empty where the key is left out, and has no member.
    let mut shared = BTreeSet::new();
    for member in &rule.unless {
        if form_premise(&member.form).is_none() {
            let mut named = Vec::new();
            match phase::formula_parts(&member.form) {
                Some((Syntax::Variable(_), MEMBER, item)) => item.variables(&mut named),
                _ => member.form.variables(&mut named),
            }
            shared.extend(named);
        }
    }
    let mut left_out = Vec::new();
    for member in &rule.when {
        if form_premise(&member.form).is_some() {
            left_out_names(&member.form, &mut left_out);
        }
    }
    for (at, name) in left_out.iter().enumerate() {
        if left_out[..at].contains(name) {
            shared.insert(name.clone());
        }
    }
    // Each key that may be left out: the premise it is in, the key and
    // what its pattern names.
    let mut optional: Vec<(usize, String, Optional)> = Vec::new();
    for (at, member) in rule.when.iter().enumerate() {
        let Some((_, value)) = form_premise(&member.form) else {
            continue;
        };
        let Some(Syntax::Application(_, operand)) = held(value) else {
            continue;
        };
        // The keys are those of a struct that says `...`, or the named
        // parts the reader makes of one that says none.
        let fields: Vec<(&str, &Syntax)> = match struct_call(operand) {
            Some(fields) => fields
                .iter()
                .filter_map(|(key, pattern)| match key {
                    Syntax::Reference(key) => Some((key.as_str(), pattern)),
                    _ => None,
                })
                .collect(),
            None => operand
                .terms
                .iter()
                .map(|(key, pattern)| (key.as_str(), pattern))
                .collect(),
        };
        for (key, pattern) in fields {
            if let (true, inner) = phase::under_key(pattern)
                && !said_whole(inner, &nothing, &shared)
            {
                optional.push((at, key.to_string(), Optional::of(inner)));
            }
        }
    }
    if optional.len() > OPTIONAL {
        return Err(unsupported(format!(
            "a rule whose patterns say more than {OPTIONAL} keys a form may leave out ({} here)",
            optional.len()
        )));
    }
    // The pattern under `key` of the form the premise `at` reads.
    fn under(core: &mut Core, at: usize) -> Option<&mut Parameters> {
        match core.when[at]
            .form
            .operand_mut()
            .and_then(|operand| operand.items.get_mut(1))
            .and_then(|value| value.operand_mut())
            .and_then(|quasi| quasi.items.first_mut())
        {
            Some(Syntax::Application(_, operand)) => Some(operand),
            _ => None,
        }
    }
    // Those a variant says of are settled in it, and the others are for
    // the one rule to write or leave out.
    let settled: BTreeSet<String> = optional
        .iter()
        .flat_map(|(_, _, named)| named.ones.iter().cloned())
        .collect();
    nothing.retain(|name| !settled.contains(name) && !shared.contains(name));
    let mut made = Vec::new();
    'choices: for choice in 0..(1usize << optional.len()) {
        let mut core = rule.clone();
        let mut absent = Vec::new();
        let there = |name: &str| {
            let left_out = optional.iter().enumerate().any(|(bit, (_, _, named))| {
                choice & (1 << bit) != 0 && named.ones.iter().any(|one| one == name)
            });
            settled.contains(name).then_some(!left_out)
        };
        if !settled.is_empty() {
            for member in &mut core.assert {
                member.form = crate::pattern::optional::settled(&member.form, &there);
            }
        }
        for (bit, (at, key, _)) in optional.iter().enumerate() {
            if choice & (1 << bit) == 0 {
                // The key is there, and read by the pattern.
                if let Some(operand) = under(&mut core, *at) {
                    let unwrap = |pattern: &mut Syntax| {
                        // A quoted `'(option x)` stays quoted, and is
                        // read where the key is lowered.
                        if let Some(inner) = phase::option(pattern).cloned() {
                            *pattern = inner;
                        }
                    };
                    if let Some(pattern) = operand.terms.get_mut(key) {
                        unwrap(pattern);
                    }
                    if let [Syntax::Map(entries)] = operand.items.as_mut_slice() {
                        entries
                            .iter_mut()
                            .filter(
                                |(name, _)| matches!(name, Syntax::Reference(name) if name == key),
                            )
                            .for_each(|(_, pattern)| unwrap(pattern));
                    }
                }
                continue;
            }
            let (subject, _) = form_premise(&rule.when[*at].form).expect("a form premise");
            absent.push((subject.clone(), key.clone()));
            // The key is taken out of the pattern.
            if let Some(operand) = under(&mut core, *at) {
                operand.terms.remove(key);
                if let [Syntax::Map(entries)] = operand.items.as_mut_slice() {
                    entries.retain(
                        |(name, _)| !matches!(name, Syntax::Reference(name) if name == key),
                    );
                }
            }
        }
        for (bit, (at, _, named)) in optional.iter().enumerate() {
            if choice & (1 << bit) == 0 {
                continue;
            }
            // A variable bound to nothing: a premise that names it does
            // not hold of such a form, so a rule that asks for one
            // concludes nothing, and one that asks for none has it. A
            // form read under `unless` names variables of its own.
            for one in &named.ones {
                let elsewhere = core
                    .when
                    .iter()
                    .chain(&core.assert)
                    .any(|member| names(&member.form, one));
                if elsewhere {
                    continue 'choices;
                }
                core.unless.retain(|member| {
                    form_premise(&member.form).is_some() || !names(&member.form, one)
                });
            }
            // What took the members is nothing, wherever a template
            // writes it after `...`.
            for rest in &named.runs {
                // A premise that reads a member of what took them has
                // none to read where the key is left out: the rule
                // concludes nothing of such a form.
                if core.when.iter().enumerate().any(|(index, member)| {
                    index != *at
                        && matches!(
                            phase::formula_parts(&member.form),
                            Some((Syntax::Variable(name), "collection-member", _)) if name == rest
                        )
                }) {
                    continue 'choices;
                }
                for (index, member) in core.when.iter().enumerate() {
                    if index != *at && names(&member.form, rest) {
                        return Err(unsupported(format!(
                            "{}: ?{rest}, the members of a key a form may leave out, read by \
                             a premise",
                            member.form
                        )));
                    }
                }
                if let Some(member) = core.unless.iter().find(|member| names(&member.form, rest)) {
                    return Err(unsupported(format!(
                        "{}: ?{rest}, the members of a key a form may leave out, read under \
                         `unless`",
                        member.form
                    )));
                }
                // The rest of the pattern the key is taken from may name
                // it too, and it took nothing there either.
                if let Some(operand) = under(&mut core, *at) {
                    let left = Syntax::Application(Box::new(Syntax::Blank), operand.clone());
                    let left = emptied(&left, rest);
                    if names(&left, rest) {
                        return Err(unsupported(format!(
                            "{}: ?{rest}, the members of a key a form may leave out, read \
                             where it is not under `...`",
                            rule.when[*at].form
                        )));
                    }
                    if let Syntax::Application(_, emptied) = left {
                        *operand = emptied;
                    }
                }
                for member in &mut core.assert {
                    member.form = emptied(&member.form, rest);
                    if names(&member.form, rest) {
                        return Err(unsupported(format!(
                            "{}: ?{rest}, the members of a key a form may leave out, written \
                             where it is not under `...`",
                            member.form
                        )));
                    }
                }
            }
        }
        made.push(Variant {
            core,
            absent,
            unpaired: Vec::new(),
            nothing: nothing.clone(),
            apart: apart.clone(),
            words: Vec::new(),
        });
    }
    by_a_word(paired(made)?)
}

/// Each of `made` once for each choice, of each call `(?w {:of ?v})` in a
/// pattern, whose head is a variable or `_`, between a relation's record of
/// that one member and a word's one part.
///
/// The two are written alike and kept apart: `(:app/sum {:of 3})` holds its
/// part under a name and `(todo {:of 3})` is `(todo 3)` ([`Form::of`]). So
/// the pattern takes either, and never `(:app/sum 3)`, a fact of another
/// value: a head that takes a part with no name is held to be a word.
///
/// [`Form::of`]: crate::form::Form::of
fn by_a_word(made: Vec<Variant>) -> Result<Vec<Variant>, Error> {
    let mut all = Vec::new();
    for variant in made {
        let mut count = 0;
        for member in &variant.core.when {
            if let Some(pattern) = read_by(&member.form) {
                let (calls, inside) = of_calls(pattern);
                if inside {
                    return Err(unsupported(format!(
                        "{pattern}: a call of a variable or `_` with the one part `:of`, inside a \
                         set or after `...`: write `(?word ?part)` for a word's call, or name the \
                         relation,"
                    )));
                }
                count += calls;
            }
        }
        if count > OPTIONAL {
            return Err(unsupported(format!(
                "a rule whose patterns say more than {OPTIONAL} calls of a variable or `_` with the \
                 one part `:of` ({count} here)"
            )));
        }
        for choice in 0..(1usize << count) {
            let mut core = variant.core.clone();
            let mut taken = BTreeSet::new();
            for member in core.when.iter().chain(&core.unless).chain(&core.assert) {
                let mut named = Vec::new();
                member.form.variables(&mut named);
                taken.extend(named);
            }
            let mut words = Vec::new();
            let mut at = 0;
            for member in &mut core.when {
                if read_by(&member.form).is_some()
                    && let Some(pattern) = member
                        .form
                        .operand_mut()
                        .and_then(|operand| operand.items.last_mut())
                {
                    word_calls(pattern, choice, &mut at, &mut taken, &mut words);
                }
            }
            all.push(Variant {
                core,
                absent: variant.absent.clone(),
                unpaired: variant.unpaired.clone(),
                nothing: variant.nothing.clone(),
                apart: variant.apart.clone(),
                words,
            });
        }
    }
    Ok(all)
}

/// The pattern `premise` reads a form by, or takes a value apart by.
fn read_by(premise: &Syntax) -> Option<&Syntax> {
    match form_premise(premise) {
        Some((_, value)) => held(value),
        None => Some(taken_apart(premise)?.1),
    }
}

/// Whether `node` is `(?w {:of ?v})`, a call of a variable or `_` with that
/// one part.
fn of_call(node: &Syntax) -> bool {
    let Syntax::Application(operator, operand) = node else {
        return false;
    };
    matches!(**operator, Syntax::Variable(_) | Syntax::Blank)
        && operand.items.is_empty()
        && operand.terms.len() == 1
        && operand.terms.contains_key("of")
}

/// How many calls `pattern` holds that are [`of_call`], and whether one is
/// in a set or after `...`, where a member is told by one pattern.
fn of_calls(pattern: &Syntax) -> (usize, bool) {
    let mut count = usize::from(of_call(pattern));
    let mut inside = false;
    let mut each = |part: &Syntax, apart: bool| {
        let (calls, within) = of_calls(part);
        count += calls;
        inside |= within || (apart && calls > 0);
    };
    match pattern {
        Syntax::Application(..) if pattern.applies() == Some(QUOTE) => {}
        Syntax::Application(operator, operand) => {
            each(operator, false);
            let run = rest_of(pattern).is_some();
            operand
                .items
                .iter()
                .chain(operand.terms.values())
                .for_each(|part| each(part, run));
        }
        Syntax::Map(entries) => {
            let set = crate::select::is_set(pattern);
            for (key, value) in entries {
                each(key, set);
                each(value, set);
            }
        }
        Syntax::Tuple(items) => items.iter().for_each(|part| each(part, false)),
        _ => {}
    }
    (count, inside)
}

/// Makes each call of `pattern` that is [`of_call`] and whose bit of
/// `choice` is set, `at` being that of the next, the call of a word with one
/// part, `(?w ?v)`, and adds the variable of its head to `words`. A head that
/// is `_` is given one that is not `taken`.
fn word_calls(
    pattern: &mut Syntax,
    choice: usize,
    at: &mut usize,
    taken: &mut BTreeSet<String>,
    words: &mut Vec<String>,
) {
    let chosen = of_call(pattern) && {
        *at += 1;
        choice & (1 << (*at - 1)) != 0
    };
    if pattern.applies() == Some(QUOTE) {
        return;
    }
    match pattern {
        Syntax::Application(operator, operand) => {
            if chosen && let Some(of) = operand.terms.remove("of") {
                if **operator == Syntax::Blank {
                    let named = (1..).map(|at| format!("word{at}"));
                    let fresh = named.into_iter().find(|name| !taken.contains(name));
                    **operator = Syntax::Variable(fresh.unwrap_or_default());
                }
                if let Syntax::Variable(name) = &**operator {
                    taken.insert(name.clone());
                    words.push(name.clone());
                }
                operand.items.push(of);
            }
            word_calls(operator, choice, at, taken, words);
            for part in operand.items.iter_mut().chain(operand.terms.values_mut()) {
                word_calls(part, choice, at, taken, words);
            }
        }
        Syntax::Map(entries) => {
            for (key, value) in entries {
                word_calls(key, choice, at, taken, words);
                word_calls(value, choice, at, taken, words);
            }
        }
        Syntax::Tuple(items) => {
            for item in items {
                word_calls(item, choice, at, taken, words);
            }
        }
        _ => {}
    }
}

/// Whether a key a form may leave out, `(option pattern)`, is read by one
/// rule whether it is there or not: `_`, a variable of its own, which holds
/// nothing where the key is left out, or a set or a list whose every part is
/// after `...`, which is then read as the empty one. `nothing` are the
/// variables that may hold nothing, and `shared` those another part of the
/// rule asks about.
fn said_whole(pattern: &Syntax, nothing: &BTreeSet<String>, shared: &BTreeSet<String>) -> bool {
    match pattern {
        Syntax::Blank => true,
        Syntax::Variable(name) => nothing.contains(name) && !shared.contains(name),
        _ => {
            let mut named = Vec::new();
            pattern.variables(&mut named);
            empty_of(pattern).is_some() && !named.iter().any(|name| shared.contains(name))
        }
    }
}

/// The empty set, or the empty list, where `pattern` is of one and every
/// part of it is written after `...`, so that it takes the empty one.
fn empty_of(pattern: &Syntax) -> Option<Syntax> {
    match pattern {
        Syntax::Map(entries) if crate::select::is_set(pattern) => entries
            .iter()
            .all(|(_, part)| rest_of(part).is_some())
            .then(crate::select::empty_set),
        Syntax::Tuple(items) if !items.is_empty() => items
            .iter()
            .all(|part| rest_of(part).is_some())
            .then(|| Syntax::Tuple(Vec::new())),
        _ => None,
    }
}

/// The variables of each key `node` says a form may leave out, once for
/// each such key.
fn left_out_names(node: &Syntax, out: &mut Vec<String>) {
    if node.applies() == Some(QUOTE) {
        return;
    }
    if let Some(inner) = phase::option(node) {
        let mut named = Vec::new();
        inner.variables(&mut named);
        named.sort();
        named.dedup();
        out.extend(named);
        return;
    }
    match node {
        Syntax::Application(operator, operand) => {
            left_out_names(operator, out);
            for part in operand.items.iter().chain(operand.terms.values()) {
                left_out_names(part, out);
            }
        }
        Syntax::Map(entries) => {
            for (key, value) in entries {
                left_out_names(key, out);
                left_out_names(value, out);
            }
        }
        Syntax::Tuple(items) => items.iter().for_each(|item| left_out_names(item, out)),
        _ => {}
    }
}

/// `node`, a pattern, with each `(option ?name)` whose variable the rule
/// asks to hold something written `?name`: only a form that has the key
/// fits it. `nothing` are the variables that may hold nothing. After a
/// quote `(option ?name)` is that list and no mark.
fn required(node: &Syntax, nothing: &BTreeSet<String>) -> Syntax {
    if node.applies() == Some(QUOTE) {
        return node.clone();
    }
    if let Some(Syntax::Variable(name)) = phase::option(node)
        && !nothing.contains(name)
    {
        return Syntax::Variable(name.clone());
    }
    let each = |part: &Syntax| required(part, nothing);
    match node {
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(each(operator)),
            Parameters {
                items: operand.items.iter().map(each).collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(label, term)| (label.clone(), each(term)))
                    .collect(),
            },
        ),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (each(key), each(value)))
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(each).collect()),
        other => other.clone(),
    }
}

/// Whether `node` names the variable `name`.
fn names(node: &Syntax, name: &str) -> bool {
    let mut held = Vec::new();
    node.variables(&mut held);
    held.iter().any(|held| held == name)
}

/// `node` with every `... template` that names `?name` taken out of
/// the set, list or call that writes it: what a template says where
/// `name` took no member. A set left with no member is the empty set.
fn emptied(node: &Syntax, name: &str) -> Syntax {
    let taken = |parts: Vec<Syntax>| -> Vec<Syntax> {
        parts
            .into_iter()
            .filter(|part| !rest_of(part).is_some_and(|rest| names(rest, name)))
            .map(|part| emptied(&part, name))
            .collect()
    };
    match node {
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(emptied(operator, name)),
            Parameters {
                items: taken(operand.items.clone()),
                terms: operand
                    .terms
                    .iter()
                    .map(|(label, term)| (label.clone(), emptied(term, name)))
                    .collect(),
            },
        ),
        Syntax::Map(entries) if crate::select::is_set(node) => phase::set(taken(
            entries.iter().map(|(_, member)| member.clone()).collect(),
        )),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .filter(|(key, value)| !(dots(key) && names(value, name)))
                .map(|(key, value)| (emptied(key, name), emptied(value, name)))
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(taken(items.clone())),
        other => other.clone(),
    }
}

/// What takes values apart by patterns over forms for a rule the
/// engine does not read the forms of: the patterns over the values
/// forms are kept as, and the premises they add.
pub(in crate::syntax_rules) struct Apart(Lowering);

impl Apart {
    /// For the premises of `rule`.
    pub(in crate::syntax_rules) fn of(rule: &Core) -> Apart {
        Apart(Lowering::of(rule))
    }

    /// The pattern over the value of the form `pattern` says, and the
    /// premises it adds.
    pub(in crate::syntax_rules) fn by(
        &mut self,
        pattern: &Syntax,
    ) -> Result<(Syntax, Vec<Syntax>), Error> {
        let by = self.0.pattern(pattern)?;
        Ok((by, std::mem::take(&mut self.0.added)))
    }
}

/// The lowering of one rule: the names it has given, what each variable
/// holds, and the premises its patterns add.
struct Lowering {
    /// Every variable the rule names, and each one given here.
    taken: BTreeSet<String>,
    /// How often the rule names each variable.
    uses: BTreeMap<String, usize>,
    /// How often the patterns of its premises name each variable.
    patterned: BTreeMap<String, usize>,
    /// How often the templates of its conclusions name each variable.
    templated: BTreeMap<String, usize>,
    holds: BTreeMap<String, Holds>,
    /// How many patterns, or templates, written once for each part the
    /// one being lowered stands inside.
    depth: usize,
    /// The premises the patterns add beside the pattern over the value.
    added: Vec<Syntax>,
    /// For the two variables of each `... {?key ?value}` a pattern
    /// says, the variable that holds the pairs as a record.
    pairs: BTreeMap<(String, String), Syntax>,
    /// The two variables of each `... {?key ?value}` of which a template
    /// writes one apart from the other: they hold the keys, and the values,
    /// in the order written.
    apart: BTreeSet<(String, String)>,
    /// The form whose pattern is being lowered, where it is one a premise
    /// reads.
    subject: Option<Syntax>,
    /// The variables the templates write as members one at a time
    /// ([`listed`]): one that takes every member of a set holds them as
    /// a list of forms.
    membered: BTreeSet<String>,
    /// The variables that hold one form each and stand in the template
    /// written once for each part that is being lowered.
    beside: Vec<String>,
    /// The variables that hold nothing where the form leaves a key out
    /// ([`Variant::nothing`]).
    nothing: BTreeSet<String>,
    /// For each variable that alone takes the parts not named, whether
    /// it takes them of a set.
    rests: BTreeMap<String, bool>,
    words: Vec<String>,
    concludes: Vec<Conclusion>,
}

impl Lowering {
    fn of(rule: &Core) -> Lowering {
        let mut named = Vec::new();
        for member in rule.when.iter().chain(&rule.unless).chain(&rule.assert) {
            member.form.variables(&mut named);
        }
        let mut uses: BTreeMap<String, usize> = BTreeMap::new();
        for name in &named {
            *uses.entry(name.clone()).or_default() += 1;
        }
        let mut patterned: BTreeMap<String, usize> = BTreeMap::new();
        for member in &rule.when {
            let mut inside = Vec::new();
            match (form_premise(&member.form), taken_apart(&member.form)) {
                (Some((_, value)), _) => value.variables(&mut inside),
                (None, Some((_, pattern))) => pattern.variables(&mut inside),
                _ => {}
            }
            for name in inside {
                *patterned.entry(name).or_default() += 1;
            }
        }
        let mut templated: BTreeMap<String, usize> = BTreeMap::new();
        for member in &rule.assert {
            let mut inside = Vec::new();
            if let Some(template) = member
                .form
                .operand()
                .and_then(|operand| operand.items.get(1))
                .and_then(held)
            {
                template.variables(&mut inside);
            }
            for name in inside {
                *templated.entry(name).or_default() += 1;
            }
        }
        Lowering {
            taken: named.into_iter().collect(),
            uses,
            patterned,
            templated,
            holds: BTreeMap::new(),
            depth: 0,
            added: Vec::new(),
            pairs: BTreeMap::new(),
            apart: BTreeSet::new(),
            subject: None,
            membered: membered(rule),
            beside: Vec::new(),
            nothing: BTreeSet::new(),
            rests: BTreeMap::new(),
            words: Vec::new(),
            concludes: Vec::new(),
        }
    }

    /// Whether the rule's patterns name `name` more than once.
    fn shared(&self, name: &str) -> bool {
        self.patterned.get(name).copied().unwrap_or(0) > 1
    }

    /// Say that `entries` are those of a set, or of one a part inside a
    /// pattern each part matches.
    fn of_a_set(&mut self, entries: &Syntax) {
        let mut shape = entries_of_a_set();
        for _ in 0..self.depth {
            shape = list(Vec::new(), Some(shape));
        }
        self.added
            .push(phase::apply_parts(entries.clone(), "=", shape));
    }

    /// Say that `entries`, which `of` takes, are those of a map: none is
    /// kept as a member of a set is.
    fn of_a_map(&mut self, entries: &Syntax, of: &Syntax) -> Result<(), Error> {
        let by = match self.depth {
            0 => list(vec![no_key(), Syntax::Blank], None),
            1 => entries_of_a_set(),
            _ => {
                return Err(unsupported(format!(
                    "{of}: what takes the entries of a map, two patterns each part matches deep"
                )));
            }
        };
        let (members, others) = (self.fresh("members"), self.fresh("entries"));
        self.added
            .push(partition(entries.clone(), by, members.clone(), others));
        self.added
            .push(phase::apply_parts(members, "=", list(Vec::new(), None)));
        Ok(())
    }

    /// A variable the rule does not name, called after `what` it holds.
    fn fresh(&mut self, what: &str) -> Syntax {
        let mut at = 1;
        loop {
            let name = format!("{what}{at}");
            if self.taken.insert(name.clone()) {
                return Syntax::Variable(name);
            }
            at += 1;
        }
    }

    /// Note that the variable `name` holds `holds`. One a pattern binds
    /// twice holds the same both times.
    fn hold(&mut self, name: &str, holds: Holds, at: &Syntax) -> Result<(), Error> {
        // Inside a pattern each part matches a variable takes a list,
        // of what it took of each part.
        let holds = match (self.depth, holds) {
            (0, holds) => holds,
            (1, Holds::Form) => Holds::Items,
            (depth, Holds::Form) => Holds::Deep(depth),
            (depth, Holds::Items) => Holds::Deep(depth + 1),
            (_, _) => {
                return Err(unsupported(format!(
                    "{at}: ?{name} taking named parts or members inside a pattern each part matches"
                )));
            }
        };
        match self.holds.insert(name.to_string(), holds) {
            Some(before) if before != holds && before != Holds::Other => Err(unsupported(format!(
                "{at}: ?{name} taking the parts not named in two places of different kinds"
            ))),
            _ => Ok(()),
        }
    }

    /// Note that the variable `name` alone takes the parts `at` does not
    /// name, of a set or of what has an order: the two are never one
    /// thing.
    fn rest(&mut self, name: &str, of_a_set: bool, at: &Syntax) -> Result<(), Error> {
        match self.rests.insert(name.to_string(), of_a_set) {
            Some(before) if before != of_a_set => Err(Error::Refused(format!(
                "{at}: ?{name} takes the members of a set in one place of a pattern and another \
                 thing in another, and a variable is one thing wherever it stands: no form \
                 fits the pattern"
            ))),
            _ => Ok(()),
        }
    }

    /// Refuse a premise, or a value concluded, that names what took the
    /// rest of a set as one value.
    fn no_rest_of_a_set(&self, node: &Syntax) -> Result<(), Error> {
        let mut named = Vec::new();
        node.variables(&mut named);
        match named
            .iter()
            .find(|name| self.rests.get(*name) == Some(&true))
        {
            Some(name) => Err(unsupported(format!(
                "{node}: ?{name}, the rest of a set, read as one value (its members are read by \
                 `(?{name} {MEMBER} ?member)`),"
            ))),
            None => Ok(()),
        }
    }

    /// The variable that holds, as a record, the keyword pairs the two
    /// variables of `... {?key ?value}` take.
    fn pairing(&mut self, key: &str, value: &str, at: &Syntax) -> Result<Syntax, Error> {
        let apart = self.apart.contains(&(key.to_string(), value.to_string()));
        let holds = match apart {
            true => Holds::Items,
            false => Holds::Pair,
        };
        for name in [key, value] {
            if self.holds.insert(name.to_string(), holds).is_some() {
                return Err(unsupported(format!(
                    "{at}: ?{name}, which takes the keys or the values of keyword pairs, named \
                     in another place of a pattern"
                )));
            }
        }
        let pairs = self.fresh("keywords");
        self.pairs
            .insert((key.to_string(), value.to_string()), pairs.clone());
        Ok(pairs)
    }

    /// The record of keyword pairs `rest` writes, where it is the
    /// `{?key ?value}` a pattern of the rule took them by.
    fn pairs_of(&self, rest: &Syntax) -> Option<Syntax> {
        match rest {
            Syntax::Map(entries) => match entries.as_slice() {
                [(Syntax::Variable(key), Syntax::Variable(value))] => {
                    self.pairs.get(&(key.clone(), value.clone())).cloned()
                }
                _ => None,
            },
            _ => None,
        }
    }

    /// The reads of the form `subject` that the parts `operand` say
    /// with `... {?key ?value}` at `place` among them: the parts before
    /// it and the pairs, from the form kept with its pairs as named
    /// parts ([`KEYED`]), and the parts after, from what is kept of
    /// those ([`AFTER`]).
    fn paired(
        &mut self,
        subject: &Syntax,
        operand: &Parameters,
        place: usize,
        key: &str,
        value: &str,
    ) -> Result<Vec<Syntax>, Error> {
        let of = Syntax::Tuple(operand.items.clone());
        let (before, after) = (&operand.items[..place], &operand.items[place + 1..]);
        if !operand.terms.is_empty() {
            return Err(unsupported(format!(
                "{of}: named parts beside `... {{?{key} ?{value}}}` among the parts of a call"
            )));
        }
        if before.iter().any(|part| rest_of(part).is_some()) {
            return Err(unsupported(format!(
                "{of}: `...` before `... {{?{key} ?{value}}}` among the parts of a call"
            )));
        }
        if after.iter().any(|part| rest_of(part).is_some_and(pair)) {
            return Err(unsupported(format!(
                "{of}: `... {{?key ?value}}` twice among the parts of a call"
            )));
        }
        let pairs = self.pairing(key, value, &of)?;
        let items = self.parts(before.iter().collect(), &of)?;
        let last = self.parts(after.iter().collect(), &of)?;
        // The keys and the values, each a list, where a template writes them
        // apart.
        let apart = self
            .holds
            .get(key)
            .is_some_and(|holds| *holds == Holds::Items)
            .then(|| {
                let [key, value] = [key, value].map(|name| Syntax::Variable(name.to_string()));
                let pair = kept("tuple", vec![("items", list(vec![key, value], None))]);
                fact(
                    subject,
                    KEYWORDS,
                    record(vec![("items", list(Vec::new(), Some(pair)))], None),
                )
            });
        let mut reads = vec![
            fact(
                subject,
                KEYED,
                record(
                    vec![(
                        "operand",
                        kept("parameters", vec![("items", items), ("terms", pairs)]),
                    )],
                    None,
                ),
            ),
            fact(subject, AFTER, record(vec![("items", last)], None)),
        ];
        reads.extend(apart);
        Ok(reads)
    }

    /// The ordinary rules `variant` of a rule is, one a conclusion.
    fn rule(
        &mut self,
        variant: &Variant,
        survey: &Survey,
    ) -> Result<Vec<(Syntax, Vec<String>)>, Error> {
        let rule = &variant.core;
        self.nothing = variant.nothing.clone();
        self.apart = variant.apart.clone();
        let mut premises = Vec::new();
        let mut needed: Vec<String> = Vec::new();
        let folds = rule
            .when
            .iter()
            .any(|member| folded(&member.form).is_some());
        // A pattern whose `... {?key ?value}` takes no pair: the form
        // has more parts before its pairs than the pattern names there,
        // and the two variables hold no pair.
        let mut unpaired = Vec::new();
        for (subject, named, key, value) in &variant.unpaired {
            let none = self.pairing(key, value, subject)?;
            let longer = list(vec![Syntax::Blank; named + 1], Some(Syntax::Blank));
            let read = fact(
                subject,
                KEYED,
                record(
                    vec![(
                        "operand",
                        record(vec![("items", longer)], Some(Syntax::Blank)),
                    )],
                    None,
                ),
            );
            unpaired.push(given(&read));
            unpaired.push(phase::apply_parts(none, "=", Syntax::Map(Vec::new())));
            if self.holds.get(key) == Some(&Holds::Items) {
                for name in [key, value] {
                    unpaired.push(phase::apply_parts(
                        Syntax::Variable(name.clone()),
                        "=",
                        list(Vec::new(), None),
                    ));
                }
            }
        }
        // The patterns first: they say what each variable holds.
        for member in &rule.when {
            let Some((subject, value)) = form_premise(&member.form) else {
                continue;
            };
            if !matches!(subject, Syntax::Variable(_)) {
                return Err(unsupported(format!(
                    "{}: a form read that is not named by a variable",
                    member.form
                )));
            }
            let pattern = match held(value) {
                Some(pattern) => pattern,
                None => {
                    return Err(Error::Refused(format!(
                        "{} reads the form {value}, and a pattern is syntax, written after a \
                         backtick: `(?f :syntax-form `(app/greet ?who ?text))`",
                        member.form
                    )));
                }
            };
            let (Syntax::Application(_, operand), Some(word)) = (pattern, pattern.applies()) else {
                return Err(unsupported(format!(
                    "{pattern}: a pattern that does not apply a word (a rule reads the forms \
                     of its word alone)"
                )));
            };
            if !self.words.iter().any(|known| known == word) {
                self.words.push(word.to_string());
            }
            if !needed.iter().any(|known| known == word) {
                needed.push(word.to_string());
            }
            let applies = fact(
                subject,
                OPERATOR,
                Syntax::Constant(Value::String(word.to_string())),
            );
            let mut reads = vec![applies];
            self.subject = Some(subject.clone());
            match pairs_at(operand) {
                Some((place, key, value)) => {
                    reads.extend(self.paired(subject, operand, place, key, value)?);
                }
                None => {
                    let operand = self.operand(operand)?;
                    reads.push(fact(
                        subject,
                        VALUE,
                        record(vec![("operand", operand)], None),
                    ));
                }
            }
            self.subject = None;
            premises.extend(reads.iter().map(given));
            premises.append(&mut self.added);
        }
        premises.append(&mut unpaired);
        let word = || kept("reference", vec![("name", Syntax::Blank)]);
        let is_word =
            |name: &String| phase::apply_parts(Syntax::Variable(name.clone()), "=", word());
        // Then the premises that are no pattern, as written.
        for member in &rule.when {
            if form_premise(&member.form).is_some() {
                continue;
            }
            // The rest of a set is held as the list of its members, which
            // a premise that reads anything but its members would see.
            if !matches!(
                phase::formula_parts(&member.form),
                Some((Syntax::Variable(_), MEMBER, _))
            ) {
                self.no_rest_of_a_set(&member.form)?;
            }
            // A value taken apart by a pattern after a backtick, a
            // member of a set among them: the pattern over the value a
            // form is kept as.
            if let Some((name, pattern)) = taken_apart(&member.form) {
                let by = self.pattern(pattern)?;
                premises.push(phase::apply_parts(
                    Syntax::Variable(name.to_string()),
                    "=",
                    by,
                ));
                premises.append(&mut self.added);
                continue;
            }
            self.premise(&member.form)?;
            // The relation a premise reads, where it is a fact, and
            // whether a rule that gathers concludes it: such a relation
            // answers in a layer that depends on the rule.
            let read = phase::fact_parts(&member.form).and_then(|(_, relation, value)| {
                relation.as_label().map(|label| (label.to_string(), value))
            });
            let gathered = read
                .as_ref()
                .is_some_and(|(relation, _)| survey.gathers(relation));
            let unplaced = phase::applied_layer(&member.form).is_none();
            match (folded(&member.form), &read) {
                (Some((_, into)), _) => {
                    if let Some(into) = into {
                        self.hold(into, Holds::Gathered, &member.form)?;
                    }
                    if gathered {
                        return Err(unsupported(format!(
                            "{}: gathering the values of a relation that a rule which gathers \
                             concludes",
                            member.form
                        )));
                    }
                    premises.push(survey.placed(&member.form, folds));
                }
                // What a rule that gathers concludes is read in
                // whichever layer holds it, the value whole.
                (None, Some((_, value))) if gathered && unplaced => {
                    if !matches!(
                        value,
                        Syntax::Variable(_) | Syntax::Blank | Syntax::Constant(_)
                    ) {
                        return Err(unsupported(format!(
                            "{}: taking apart the value of a relation that a rule which gathers \
                             concludes",
                            member.form
                        )));
                    }
                    let layer = self.fresh("layer");
                    premises.push(placed(&member.form, layer));
                }
                _ => premises.push(survey.placed(&member.form, folds)),
            }
        }
        premises.extend(variant.words.iter().map(is_word));
        for name in rule.when.iter().flat_map(|member| {
            let mut named = Vec::new();
            if form_premise(&member.form).is_none() {
                member.form.variables(&mut named);
            }
            named
        }) {
            self.holds.entry(name).or_insert(Holds::Other);
        }
        // What must not hold. A form read under `unless` is a shape
        // the rule leaves to another: a rule of its own says which forms
        // fit the pattern, and this rule takes none of them.
        let mut fitting = Vec::new();
        for member in &rule.unless {
            let negated = match form_premise(&member.form) {
                Some((subject, value)) => {
                    let fits = self.fits(&member.form, subject, value)?;
                    let helper = Core {
                        when: vec![phase::Member::at(member.form.clone(), Vec::new())],
                        assert: vec![phase::Member::at(fits.clone(), Vec::new())],
                        ..Core::new(Kind::Deduce)
                    };
                    for variant in variants(&helper)? {
                        fitting.extend(Lowering::of(&variant.core).rule(&variant, survey)?);
                    }
                    survey.placed(&fits, folds)
                }
                None => {
                    if !matches!(
                        phase::formula_parts(&member.form),
                        Some((Syntax::Variable(_), MEMBER, _))
                    ) {
                        self.no_rest_of_a_set(&member.form)?;
                    }
                    self.negated(&member.form, survey, folds)?
                }
            };
            premises.push(phase::apply("unless", vec![negated]));
        }
        // A key left out of the form: the rule takes no form that has
        // it.
        for (subject, key) in &variant.absent {
            let has = fact(subject, KEY, Syntax::Constant(Value::String(key.clone())));
            premises.push(phase::apply("unless", vec![given(&has)]));
        }
        let mut rules = Vec::new();
        for member in &rule.assert {
            let head = self.conclusion(&member.form)?;
            let mut items = vec![head];
            items.extend(premises.iter().cloned());
            rules.push((phase::apply(Kind::Deduce.word(), items), needed.clone()));
        }
        rules.extend(fitting);
        Ok(rules)
    }

    /// The fact that the form `subject` fits the pattern `value` holds,
    /// which `premise` reads under `unless`: `(?f :syntax-rule/fits*
    /// "pattern")`. The pattern says a shape of the form alone, so a
    /// variable of it is its own: one the rule names elsewhere would
    /// join the shape to the rest of the rule, which one fact about the
    /// form does not say.
    fn fits(&self, premise: &Syntax, subject: &Syntax, value: &Syntax) -> Result<Syntax, Error> {
        if !matches!(subject, Syntax::Variable(_)) {
            return Err(unsupported(format!(
                "{premise}: a form read that is not named by a variable"
            )));
        }
        let Some(pattern) = held(value) else {
            return Err(Error::Refused(format!(
                "{premise} reads the form {value}, and a pattern is syntax, written after a \
                 backtick: `(unless (?f :syntax-form `(app/greet :world)))`"
            )));
        };
        let mut inside = Vec::new();
        pattern.variables(&mut inside);
        for name in &inside {
            let here = inside.iter().filter(|other| *other == name).count();
            if self.uses.get(name).copied().unwrap_or(0) > here {
                return Err(unsupported(format!(
                    "{premise}: ?{name}, a variable of a pattern under `unless` that the rule \
                     names elsewhere (the pattern says a shape of the form alone)"
                )));
            }
        }
        Ok(fact(
            subject,
            FITS,
            Syntax::Constant(Value::String(pattern.to_string())),
        ))
    }

    /// Check a premise that is no pattern: it holds no syntax, and reads
    /// nothing a rule about syntax concludes about a form.
    fn premise(&mut self, premise: &Syntax) -> Result<(), Error> {
        if quoted(premise) {
            return Err(unsupported(format!(
                "{premise}: a backtick in a premise that does not read a form by `:{FORM}`"
            )));
        }
        Ok(())
    }

    /// A premise that must not hold, as it is lowered.
    fn negated(&mut self, premise: &Syntax, survey: &Survey, folds: bool) -> Result<Syntax, Error> {
        self.premise(premise)?;
        let reads = phase::fact_parts(premise)
            .and_then(|(_, relation, _)| relation.as_label().map(str::to_string));
        let gathered = reads
            .as_ref()
            .is_some_and(|relation| survey.gathers(relation));
        // What a rule that gathers concludes answers in a layer that
        // depends on the rule, and a negation reads one layer.
        if gathered {
            return Err(unsupported(format!(
                "{premise}: `unless` of a relation that a rule which gathers concludes"
            )));
        }
        Ok(survey.placed(premise, folds))
    }

    /// A conclusion as it is lowered: a template is the value it builds,
    /// whatever relation concludes it.
    fn conclusion(&mut self, conclusion: &Syntax) -> Result<Syntax, Error> {
        let Some((Some(subject), relation, _)) = phase::fact_parts(conclusion) else {
            return Err(unsupported(format!(
                "{conclusion}: a conclusion that is no fact of a form"
            )));
        };
        let label = relation.as_label().unwrap_or_default();
        let written = conclusion
            .operand()
            .and_then(|operand| operand.items.get(1))
            .expect("a fact has a value");
        if phase::applied_layer(conclusion).is_some() {
            return Err(unsupported(format!(
                "{conclusion}: a conclusion that names a layer"
            )));
        }
        let value = match held(written) {
            Some(template) => self.template(template)?,
            None if quoted(written) => {
                return Err(unsupported(format!(
                    "{conclusion}: a backtick inside a value (a template is the whole value)"
                )));
            }
            None => {
                if let Some(conclusion) = Conclusion::of(label) {
                    conclusion.written_as_syntax(label, written)?;
                }
                self.no_rest_of_a_set(written)?;
                written.clone()
            }
        };
        match Conclusion::of(label) {
            Some(conclusion) => {
                if !self.concludes.contains(&conclusion) {
                    self.concludes.push(conclusion);
                }
                Ok(fact(subject, conclusion.concluded(), value))
            }
            None => Ok(fact(subject, label, value)),
        }
    }

    /// The pattern over the value of what a call is applied to.
    fn operand(&mut self, operand: &Parameters) -> Result<Syntax, Error> {
        if let Some(fields) = struct_call(operand) {
            let mut named = Vec::new();
            let mut rest = None;
            for (key, pattern) in fields {
                let Syntax::Reference(key) = key else {
                    unreachable!("a struct of field names");
                };
                if key == REST {
                    rest = Some(match pattern {
                        Syntax::Variable(name) => {
                            self.hold(name, Holds::Terms, pattern)?;
                            pattern.clone()
                        }
                        Syntax::Blank => Syntax::Blank,
                        other => {
                            return Err(unsupported(format!(
                                "`... {other}` in a struct of a pattern: a pattern each part \
                                 not named is to match"
                            )));
                        }
                    });
                    continue;
                }
                if key == "of" {
                    return Err(unsupported(
                        "`:of` in a struct of a pattern, the part of a call with no name,",
                    ));
                }
                named.push((key.as_str(), self.under(key, pattern)?));
            }
            // A struct that says no `...` is read by the reader as the
            // call's named parts, so one here says it.
            return Ok(kept(
                "parameters",
                vec![
                    ("items", list(Vec::new(), None)),
                    ("terms", record(named, Some(rest.unwrap_or(Syntax::Blank)))),
                ],
            ));
        }
        // `... {?key ?value}` among the parts takes the keyword pairs
        // written after them, which the form keeps as parts in order, a
        // keyword and then its value: nothing reads a list two items at
        // a time, while the first is a keyword, into named parts. The
        // form a rule reads is kept with its pairs read out
        // ([`Lowering::paired`]); a form inside it is not.
        if let Some(pairs) = operand
            .items
            .iter()
            .filter_map(rest_of)
            .find(|rest| pair(rest))
        {
            return Err(unsupported(format!(
                "`... {}` among the parts of a call, the keyword pairs written after them (a \
                 form keeps them as parts in order, a keyword and then its value, and no \
                 pattern reads a list two items at a time into named parts)",
                pairs
            )));
        }
        let items = self.parts(
            operand.items.iter().collect(),
            &Syntax::Tuple(operand.items.clone()),
        )?;
        // `... _` is anything else the call has, its named parts too.
        if operand
            .items
            .iter()
            .any(|part| rest_of(part) == Some(&Syntax::Blank))
        {
            let mut named = Vec::new();
            for (label, term) in &operand.terms {
                named.push((label.as_str(), self.under(label, term)?));
            }
            let terms = record(named, Some(Syntax::Blank));
            return Ok(kept("parameters", vec![("items", items), ("terms", terms)]));
        }
        // Otherwise the named parts are exactly the ones written: a record
        // read in a premise is open, so what it does not name is bound and
        // said to be nothing. `... ?rest` is the parts in order alone.
        // Inside a pattern each part matches the variable takes a list,
        // of what the named parts of each part are: each nothing.
        let others = self.fresh("terms");
        let mut nothing = Syntax::Map(Vec::new());
        for _ in 0..self.depth {
            nothing = list(Vec::new(), Some(nothing));
        }
        self.added
            .push(phase::apply_parts(others.clone(), "=", nothing));
        let mut named = Vec::new();
        for (label, term) in &operand.terms {
            named.push((label.as_str(), self.under(label, term)?));
        }
        let terms = match named.is_empty() {
            true => others,
            false => record(named, Some(others)),
        };
        Ok(kept("parameters", vec![("items", items), ("terms", terms)]))
    }

    /// The pattern over what a call holds under `key`, which `pattern` says.
    fn under(&mut self, key: &str, pattern: &Syntax) -> Result<Syntax, Error> {
        match phase::under_key(pattern) {
            (true, inner) => self.may_be_left_out(key, inner),
            (false, pattern) => self.pattern(pattern),
        }
    }

    /// The pattern over what a call holds under `key` where it may leave the
    /// key out, `(option pattern)`. A field of a record that may be absent
    /// binds nothing where it is, and the rest of the rule goes on: so a
    /// variable holds nothing, and a set or a list of parts after `...` is
    /// read of the empty one. Anything else a pattern says there is two rules,
    /// which only the form a rule reads is ([`variants`]).
    fn may_be_left_out(&mut self, key: &str, pattern: &Syntax) -> Result<Syntax, Error> {
        let marked = |held: &Syntax| phase::apply("option", vec![held.clone()]);
        match pattern {
            _ if self.depth > 0 => {}
            Syntax::Blank => return Ok(marked(&self.fresh("left"))),
            Syntax::Variable(name) if self.nothing.contains(name) => {
                self.hold(name, Holds::Form, pattern)?;
                return Ok(marked(pattern));
            }
            other => {
                if let Some(empty) = empty_of(other) {
                    let (there, none, held) =
                        (self.fresh("left"), self.fresh("none"), self.fresh("held"));
                    self.added
                        .push(phase::apply_parts(none.clone(), "=", quote(&empty)));
                    self.added.push(phase::apply_parts(
                        Syntax::Map(vec![
                            (phase::member_key("source"), there.clone()),
                            (phase::member_key("fallback"), none),
                        ]),
                        "coalesce",
                        held.clone(),
                    ));
                    let at = self.added.len();
                    let by = self.pattern(other)?;
                    self.added.insert(at, phase::apply_parts(held, "=", by));
                    return Ok(marked(&there));
                }
            }
        }
        Err(unsupported(format!(
            "(option {pattern}) under the key :{key} of a form inside the form a rule reads \
             (a key a form may leave out)"
        )))
    }

    /// The pattern over a list of nodes `parts` say, in order.
    fn parts(&mut self, parts: Vec<&Syntax>, _of: &Syntax) -> Result<Syntax, Error> {
        let Run {
            before,
            rest,
            after,
        } = run(parts);
        let rest = match rest {
            None => None,
            Some(None | Some(Syntax::Blank)) => Some(Syntax::Blank),
            Some(Some(rest @ Syntax::Variable(name))) => {
                self.hold(name, Holds::Items, rest)?;
                self.rest(name, false, rest)?;
                Some(rest.clone())
            }
            // A pattern each part not named matches: each variable
            // of it takes a list.
            Some(Some(other)) => {
                self.depth += 1;
                let each = self.pattern(other);
                self.depth -= 1;
                Some(each?)
            }
        };
        let mut items = Vec::new();
        let mut last = Vec::new();
        for part in before {
            items.push(self.pattern(part)?);
        }
        for part in after {
            last.push(self.pattern(part)?);
        }
        Ok(ended(items, rest, last))
    }

    /// The pattern over the value of the node `node` says.
    fn pattern(&mut self, node: &Syntax) -> Result<Syntax, Error> {
        if fixed(node, false) {
            return Ok(quote(node));
        }
        match node {
            // Taken off the document's forms before a rule is read.
            Syntax::Said(_, said) => Err(misplaced(said)),
            Syntax::Variable(name) => {
                self.hold(name, Holds::Form, node)?;
                Ok(node.clone())
            }
            Syntax::Blank => Ok(Syntax::Blank),
            Syntax::Application(operator, operand) => {
                if node.applies() == Some(QUASIQUOTE) {
                    return Err(Error::Refused(format!(
                        "{node}: a backtick inside a pattern, which is itself syntax after a \
                         backtick"
                    )));
                }
                let operator = self.pattern(operator)?;
                let operand = self.operand(operand)?;
                Ok(kept(
                    "application",
                    vec![("operator", operator), ("operand", operand)],
                ))
            }
            // The empty set, kept as one blank member: no other set is.
            Syntax::Map(_) if crate::select::is_empty_set(node) => Ok(kept(
                "map",
                vec![(
                    "entries",
                    list(
                        vec![list(vec![no_key(), quote(&Syntax::Blank)], None)],
                        None,
                    ),
                )],
            )),
            // A set pattern parts the members of a set: a part written
            // alone holds exactly one member, `... PATTERN` every member
            // that fits it, and a member is in one part only, the most
            // specific it fits. The parts are read in that order
            // ([`crate::pattern::parts`]), whatever order they are
            // written in.
            Syntax::Map(entries) if crate::select::is_set(node) => {
                let wanted: Vec<&Syntax> = entries.iter().map(|(_, member)| member).collect();
                for rest in wanted.iter().filter_map(|member| rest_of(member)) {
                    if let Syntax::Variable(name) = rest {
                        self.rest(name, true, node)?;
                    }
                }
                let parts = crate::pattern::parts::parts(&wanted)
                    .map_err(|error| Error::SetPattern(node.to_string(), error))?;
                let entries = match parts.as_slice() {
                    // The set of one member, which is no blank: the
                    // empty set is kept as one of a blank member.
                    [only] if !only.run => {
                        let member = self.member(only.pattern)?;
                        list(vec![list(vec![no_key(), member], None)], None)
                    }
                    // Every member, as the value keeps them. One a
                    // template writes the members of one at a time is
                    // read below, where the blank the empty set is kept
                    // with is told from a member.
                    [only]
                        if match only.pattern {
                            Syntax::Variable(name) => {
                                self.depth > 0
                                    || !(self.membered.contains(name) || self.shared(name))
                            }
                            other => matches!(other, Syntax::Blank),
                        } =>
                    {
                        let entries = match only.pattern {
                            rest @ Syntax::Variable(name) => {
                                // The empty set is kept with a blank, which
                                // is no part of what a set leaves.
                                if self.shared(name) {
                                    return Err(unsupported(format!(
                                        "{node}: ?{name}, read by another pattern too, inside a \
                                         pattern each part matches"
                                    )));
                                }
                                self.hold(name, Holds::Entries, rest)?;
                                rest.clone()
                            }
                            _ => self.fresh("members"),
                        };
                        self.of_a_set(&entries);
                        entries
                    }
                    // Several parts, or members that each fit a pattern:
                    // each part takes, of what the more specific parts
                    // left, the members that fit it, by the engine's
                    // partition.
                    parts => {
                        if self.depth > 0 {
                            return Err(unsupported(format!(
                                "{node}: the parts of a set inside a pattern each part matches"
                            )));
                        }
                        let entries = self.fresh("members");
                        let at = self.added.len();
                        let mut reads = Vec::new();
                        // What takes every member the parts before it
                        // left, as the value keeps them, is what the
                        // last of them leaves.
                        let others = parts.iter().find_map(|part| match part.pattern {
                            rest @ Syntax::Variable(name)
                                if part.run && !self.membered.contains(name) =>
                            {
                                Some((name.clone(), rest.clone()))
                            }
                            _ => None,
                        });
                        let told: Vec<_> = parts
                            .iter()
                            .filter(|part| {
                                !(part.run
                                    && matches!(part.pattern, Syntax::Variable(_) | Syntax::Blank))
                            })
                            .collect();
                        reads.push(phase::apply_parts(entries.clone(), "=", entries_of_a_set()));
                        // The empty set is kept as one blank member,
                        // which is no member of it.
                        let mut left = match (told.is_empty(), &others) {
                            (true, Some((_, others))) => others.clone(),
                            _ => self.fresh("members"),
                        };
                        reads.push(partition(
                            entries.clone(),
                            list(vec![Syntax::Blank, quote(&Syntax::Blank)], None),
                            Syntax::Blank,
                            left.clone(),
                        ));
                        for (place, part) in told.iter().enumerate() {
                            let before = self.added.len();
                            if part.run {
                                self.depth += 1;
                            }
                            let member = self.pattern(part.pattern);
                            if part.run {
                                self.depth -= 1;
                            }
                            let member = member?;
                            // What tells the members of a part is one
                            // pattern. A call in it says its named
                            // parts are none by a premise beside it,
                            // which the pattern says by an empty map, and
                            // a set that its entries are of one;
                            // a member whose pattern needs any other
                            // premise cannot be told by it.
                            let mut shapes = BTreeMap::new();
                            for premise in &self.added[before..] {
                                match phase::formula_parts(premise) {
                                    Some((Syntax::Variable(name), "=", none))
                                        if {
                                            let mut held = Vec::new();
                                            none.variables(&mut held);
                                            held.is_empty()
                                        } =>
                                    {
                                        shapes.insert(name.clone(), each_part(none).clone());
                                    }
                                    _ => {
                                        return Err(unsupported(format!(
                                            "{node}: `{}`, a part of a set told by more than \
                                             one pattern over a member (a set or a map inside \
                                             it),",
                                            part.pattern
                                        )));
                                    }
                                }
                            }
                            let by = unnamed(&shaped(&member, &shapes));
                            let taken = self.fresh("members");
                            let next = match (place + 1 == told.len(), &others) {
                                (true, Some((_, others))) => others.clone(),
                                _ => self.fresh("members"),
                            };
                            reads.push(partition(
                                left,
                                list(vec![Syntax::Blank, by], None),
                                taken.clone(),
                                next.clone(),
                            ));
                            let entry = list(vec![Syntax::Blank, member], None);
                            reads.push(phase::apply_parts(
                                taken,
                                "=",
                                match part.run {
                                    // Each variable of the pattern takes a
                                    // list, of what it took of each member.
                                    true => list(Vec::new(), Some(entry)),
                                    // Exactly one member.
                                    false => list(vec![entry], None),
                                },
                            ));
                            left = next;
                        }
                        match parts.iter().find(|part| {
                            part.run && matches!(part.pattern, Syntax::Variable(_) | Syntax::Blank)
                        }) {
                            // With no `...` the set holds no other member.
                            None => {
                                reads.push(phase::apply_parts(left, "=", list(Vec::new(), None)))
                            }
                            Some(part) => match part.pattern {
                                rest @ Syntax::Variable(name) if others.is_some() => {
                                    self.hold(name, Holds::Entries, rest)?;
                                }
                                // A template writes the members one at
                                // a time: the form each is.
                                rest @ Syntax::Variable(name) => {
                                    self.hold(name, Holds::Items, rest)?;
                                    reads.push(phase::apply_parts(
                                        left,
                                        "=",
                                        list(
                                            Vec::new(),
                                            Some(list(vec![Syntax::Blank, rest.clone()], None)),
                                        ),
                                    ));
                                }
                                _ => {}
                            },
                        }
                        // The members are read before what their
                        // patterns say of them.
                        self.added.splice(at..at, reads);
                        entries
                    }
                };
                Ok(kept("map", vec![("entries", entries)]))
            }
            Syntax::Map(entries) => {
                let rest = entries
                    .iter()
                    .find(|(key, _)| dots(key))
                    .map(|(_, rest)| rest);
                let mut keyed = Vec::new();
                // The entry whose key the pattern does not say.
                let mut any = None;
                for (key, value) in entries.iter().filter(|(key, _)| !dots(key)) {
                    if matches!(key, Syntax::Variable(_) | Syntax::Blank)
                        && any.is_none()
                        && !phase::under_key(value).0
                    {
                        any = Some((key, phase::under_key(value).1));
                        continue;
                    }
                    if !fixed(key, false) {
                        return Err(unsupported(format!(
                            "{node}: a key of a map that is a pattern, beside another or an \
                             (option …),"
                        )));
                    }
                    keyed.push((key, value));
                }
                // A key the map may leave out, and what takes the entries
                // the pattern does not name, are read by parting the
                // entries, key by key.
                let left_out = keyed.iter().any(|(_, value)| phase::under_key(value).0);
                let read = matches!(rest, Some(Syntax::Variable(name))
                    if self.uses.get(name).copied().unwrap_or(0) > 1);
                if any.is_some() || left_out || (read && !keyed.is_empty()) {
                    let entries = self.parted(keyed, any, rest, node)?;
                    return Ok(kept("map", vec![("entries", entries)]));
                }
                let keyed: Vec<_> = keyed
                    .into_iter()
                    .map(|(key, value)| (key, phase::under_key(value).1))
                    .collect();
                let entries = match rest {
                    // Exactly these entries, in the order the value
                    // keeps them: by the bytes of their keys.
                    None => {
                        let mut ordered = Vec::new();
                        for (key, value) in keyed {
                            ordered.push((key.value()?.to_bytes(), key, value));
                        }
                        ordered.sort_by(|a, b| a.0.cmp(&b.0));
                        let mut pairs = Vec::new();
                        for (_, key, value) in ordered {
                            pairs.push(list(vec![quote(key), self.pattern(value)?], None));
                        }
                        list(pairs, None)
                    }
                    Some(rest) if keyed.is_empty() => match rest {
                        Syntax::Variable(name) => {
                            self.hold(name, Holds::Entries, rest)?;
                            self.of_a_map(rest, node)?;
                            rest.clone()
                        }
                        Syntax::Blank => {
                            let entries = self.fresh("entries");
                            self.of_a_map(&entries, node)?;
                            entries
                        }
                        other => {
                            return Err(unsupported(format!(
                                "{node}: `... {other}`, a pattern each entry is to match,"
                            )));
                        }
                    },
                    // Which entry of each part has the key is no pattern
                    // over them all.
                    Some(_) if self.depth > 0 => {
                        return Err(unsupported(format!(
                            "{node}: a map with `...` beside a key, inside a pattern each part \
                             matches"
                        )));
                    }
                    Some(rest) => {
                        self.unread(rest, node)?;
                        let entries = self.fresh("entries");
                        for (key, value) in keyed {
                            let at = self.added.len();
                            let value = self.pattern(value)?;
                            self.added.insert(
                                at,
                                phase::apply_parts(
                                    entries.clone(),
                                    "collection-member",
                                    list(vec![quote(key), value], None),
                                ),
                            );
                        }
                        entries
                    }
                };
                Ok(kept("map", vec![("entries", entries)]))
            }
            Syntax::Tuple(items) => {
                let items = self.parts(items.iter().collect(), node)?;
                Ok(kept("tuple", vec![("items", items)]))
            }
            Syntax::Reference(_) | Syntax::Constant(_) => Ok(quote(node)),
        }
    }

    /// The pattern of a member of a set. A variable and a blank take any
    /// member but the blank the empty set is kept with.
    fn member(&mut self, member: &Syntax) -> Result<Syntax, Error> {
        let taken = match member {
            Syntax::Variable(name) => {
                self.hold(name, Holds::Form, member)?;
                member.clone()
            }
            Syntax::Blank => self.fresh("member"),
            other => return self.pattern(other),
        };
        self.added.push(phase::apply(
            "unless",
            vec![phase::apply_parts(
                taken.clone(),
                "=",
                quote(&Syntax::Blank),
            )],
        ));
        Ok(taken)
    }

    /// Refuse what takes the entries of a map beside the ones a pattern
    /// names where it is neither one variable nor `_`.
    fn unread(&self, rest: &Syntax, of: &Syntax) -> Result<(), Error> {
        match rest {
            Syntax::Variable(_) | Syntax::Blank => Ok(()),
            other => Err(unsupported(format!(
                "{of}: `... {other}`, a pattern each part not named is to match,"
            ))),
        }
    }

    /// What holds the entries of the map `of`, with the premises that part
    /// them: for each of `keyed` the entries under its key, which is one, or
    /// none where the pattern says `(option …)`, and then what is left, which
    /// is `rest`, or no entry where the pattern says no `...`. An entry
    /// whose key the pattern does not say, `any`, is one of what is left:
    /// the one there is, or each in turn where the pattern says `...`.
    fn parted(
        &mut self,
        keyed: Vec<(&Syntax, &Syntax)>,
        any: Option<(&Syntax, &Syntax)>,
        rest: Option<&Syntax>,
        of: &Syntax,
    ) -> Result<Syntax, Error> {
        if self.depth > 0 {
            return Err(unsupported(format!(
                "{of}: a key a form may leave out, or the entries a pattern does not name, \
                 inside a pattern each part matches"
            )));
        }
        let entries = self.fresh("entries");
        // A set has none of the keys, which fits where none has to be there.
        if any.is_none() && rest.is_some() && keyed.iter().all(|(_, held)| phase::under_key(held).0)
        {
            self.of_a_map(&entries, of)?;
        }
        let mut left = entries.clone();
        for (key, value) in keyed {
            let (taken, next) = (self.fresh("entries"), self.fresh("entries"));
            self.added.push(partition(
                left,
                list(vec![quote(key), Syntax::Blank], None),
                taken.clone(),
                next.clone(),
            ));
            left = next;
            let entry = |held: Syntax| list(vec![Syntax::Blank, held], None);
            match phase::under_key(value) {
                (false, pattern) => {
                    let by = self.pattern(pattern)?;
                    self.added
                        .push(phase::apply_parts(taken, "=", list(vec![entry(by)], None)));
                }
                // What is held under the key, as the list of it or of
                // nothing.
                (true, pattern) => {
                    let held = self.fresh("held");
                    self.added.push(phase::apply_parts(
                        taken,
                        "=",
                        list(Vec::new(), Some(entry(held.clone()))),
                    ));
                    self.one_or_none(held, key, pattern)?;
                }
            }
        }
        if let Some((key, value)) = any {
            let Some(subject) = self.subject.clone() else {
                return Err(unsupported(format!(
                    "{of}: a key of a map that is a variable, outside the pattern of a form"
                )));
            };
            let held = self.fresh("key");
            let key = match key {
                Syntax::Blank => self.fresh("key"),
                key => {
                    self.pattern(key)?;
                    key.clone()
                }
            };
            let value = self.pattern(value)?;
            let entry = list(vec![held.clone(), value], None);
            self.added.push(match rest {
                None => phase::apply_parts(left, "=", list(vec![entry], None)),
                Some(rest) => {
                    if matches!(rest, Syntax::Variable(name)
                        if self.uses.get(name).copied().unwrap_or(0) > 1)
                    {
                        return Err(unsupported(format!(
                            "{of}: `... {rest}`, read elsewhere in the rule, beside a key of a \
                             map that is a variable"
                        )));
                    }
                    self.unread(rest, of)?;
                    phase::apply_parts(left, MEMBER, entry)
                }
            });
            // The members of a set are kept as entries of an empty key,
            // which is no key of a map.
            let pair = kept("tuple", vec![("items", list(vec![held, key], None))]);
            self.added.push(given(&fact(&subject, MAP_KEY, pair)));
            return Ok(entries);
        }
        match rest {
            None => self
                .added
                .push(phase::apply_parts(left, "=", list(Vec::new(), None))),
            Some(rest) => {
                self.unread(rest, of)?;
                if let Syntax::Variable(name) = rest {
                    self.hold(name, Holds::Entries, rest)?;
                    self.added.push(phase::apply_parts(rest.clone(), "=", left));
                }
            }
        }
        Ok(entries)
    }

    /// The premises that say what `pattern`, written `(option pattern)`
    /// under `key` of a map, is of `held`, the list of what the key holds or
    /// of nothing.
    fn one_or_none(&mut self, held: Syntax, key: &Syntax, pattern: &Syntax) -> Result<(), Error> {
        match pattern {
            Syntax::Blank => return Ok(()),
            Syntax::Variable(name) if self.nothing.contains(name) => {
                self.hold(name, Holds::Perhaps, pattern)?;
                self.added
                    .push(phase::apply_parts(pattern.clone(), "=", held));
                return Ok(());
            }
            other => {
                if let Some(empty) = empty_of(other) {
                    // The first of what the key holds and then the empty
                    // one is the one the pattern reads.
                    let or_empty = self.fresh("held");
                    self.added.push(phase::apply_parts(
                        or_empty.clone(),
                        "=",
                        ended(Vec::new(), Some(held), vec![quote(&empty)]),
                    ));
                    let by = self.pattern(other)?;
                    self.added.push(phase::apply_parts(
                        or_empty,
                        "=",
                        list(vec![by], Some(Syntax::Blank)),
                    ));
                    return Ok(());
                }
            }
        }
        Err(unsupported(format!(
            "(option {pattern}) under the key {key} of a map (a key a form may leave out)"
        )))
    }

    /// The value the template `node` builds.
    fn template(&mut self, node: &Syntax) -> Result<Syntax, Error> {
        if fixed(node, true) {
            return Ok(quote(node));
        }
        match node {
            // Taken off the document's forms before a rule is read.
            Syntax::Said(_, said) => Err(misplaced(said)),
            // Inside a template written once for each part a variable
            // stands for one item of the list it holds, so it has to
            // hold one, nested as deep as the template is.
            Syntax::Variable(name) if self.depth > 0 => match self.holds.get(name) {
                Some(Holds::Items) if self.depth == 1 => Ok(node.clone()),
                Some(Holds::Deep(depth)) if *depth == self.depth => Ok(node.clone()),
                // One form stands in each of the parts the template writes,
                // and the engine repeats lists alone: it is put in where the
                // parts are read back ([`BESIDE`]).
                Some(Holds::Form | Holds::Other) => {
                    let at = match self.beside.iter().position(|known| known == name) {
                        Some(at) => at,
                        None => {
                            self.beside.push(name.clone());
                            self.beside.len() - 1
                        }
                    };
                    Ok(kept(
                        BESIDE,
                        vec![("at", Syntax::Constant(Value::String(at.to_string())))],
                    ))
                }
                Some(_) => Err(unsupported(format!(
                    "?{name}, which a pattern does not take once for each part, in a template written once for each part"
                ))),
                None => Err(unsupported(format!(
                    "?{name}, a variable only a template names, in a template written once for each part"
                ))),
            },
            Syntax::Variable(name) => match self.holds.get(name) {
                Some(Holds::Form | Holds::Gathered | Holds::Other) => Ok(node.clone()),
                // What alone took the parts not named, written as one
                // form: the set, or the list, of them.
                Some(Holds::Entries | Holds::Items) if self.rests.get(name) == Some(&true) => {
                    Ok(kept(
                        "map",
                        vec![
                            ("entries", node.clone()),
                            ("set", Syntax::Constant(Value::Boolean(true))),
                        ],
                    ))
                }
                Some(Holds::Items) if self.rests.get(name) == Some(&false) => {
                    Ok(kept("tuple", vec![("items", node.clone())]))
                }
                Some(
                    Holds::Items
                    | Holds::Terms
                    | Holds::Entries
                    | Holds::Perhaps
                    | Holds::Deep(_)
                    | Holds::Pair,
                ) => Err(unsupported(format!(
                    "?{name}, which takes the parts a pattern does not name, written where \
                     one form stands"
                ))),
                // A variable only the templates name is the expansion's
                // own, new at each use of the rule: the node says so,
                // and whoever puts the expansion in its place names it
                // apart ([`FRESH`]). One named once joins nothing.
                None if self.templated.get(name).copied().unwrap_or(0) < 2 => {
                    Err(Error::Refused(format!(
                        "the expansion of a rule about syntax names ?{name} once, and no part \
                         of its pattern is ?{name}. A variable that only the expansion names \
                         is new at each use of the rule, and one named once joins nothing: it \
                         is a variable of the pattern misspelt, or a part that `_` says"
                    )))
                }
                None => Ok(kept(
                    "variable",
                    vec![
                        ("name", Syntax::Constant(Value::String(name.clone()))),
                        (FRESH, Syntax::Constant(Value::Boolean(true))),
                    ],
                )),
            },
            // What a form may have left out: the node says so by having no
            // value, and the key it is under is left out where the value
            // the rule concluded is read back ([`LEFT_OUT`]).
            Syntax::Application(..)
                if self.depth == 0
                    && phase::option(node).is_some_and(
                        |held| matches!(held, Syntax::Variable(name) if self.nothing.contains(name)),
                    ) =>
            {
                let held = phase::option(node);
                let perhaps = matches!(held, Some(Syntax::Variable(name))
                    if self.holds.get(name) == Some(&Holds::Perhaps));
                Ok(match (perhaps, held) {
                    (true, Some(held)) => kept(LEFT_OUT, vec![("values", held.clone())]),
                    _ => kept(LEFT_OUT, vec![("value", node.clone())]),
                })
            }
            Syntax::Application(operator, operand) => {
                if node.applies() == Some(QUASIQUOTE) {
                    return Err(Error::Refused(format!(
                        "{node}: a backtick inside a template, which is itself syntax after a \
                         backtick"
                    )));
                }
                let operator = self.template(operator)?;
                let (items, terms) = match struct_call(operand) {
                    Some(fields) => {
                        let mut named = Vec::new();
                        let mut rest = None;
                        for (key, value) in fields {
                            let Syntax::Reference(key) = key else {
                                unreachable!("a struct of field names");
                            };
                            if key == REST {
                                rest = Some(match self.pairs_of(value) {
                                    Some(pairs) => pairs,
                                    None => self.spliced(value, &[Holds::Terms], node)?,
                                });
                                continue;
                            }
                            named.push((key.as_str(), self.template(value)?));
                        }
                        (list(Vec::new(), None), record(named, rest))
                    }
                    None => {
                        let items =
                            self.built(operand.items.iter().collect(), &[Holds::Items], node)?;
                        let mut named = Vec::new();
                        for (label, term) in &operand.terms {
                            named.push((label.as_str(), self.template(term)?));
                        }
                        (items, record(named, None))
                    }
                };
                Ok(kept(
                    "application",
                    vec![
                        ("operator", operator),
                        (
                            "operand",
                            kept("parameters", vec![("items", items), ("terms", terms)]),
                        ),
                    ],
                ))
            }
            // A set is kept as its entries, each a member. A member is
            // written here as the form it is, and what a premise
            // gathered stands as the members it gathered: reading the
            // value back takes either for the members of the set.
            Syntax::Map(entries) if crate::select::is_set(node) => {
                let mut parts: Vec<&Syntax> = match crate::select::is_empty_set(node) {
                    true => Vec::new(),
                    false => entries.iter().map(|(_, member)| member).collect(),
                };
                // The members of a set are in no order, so the ones
                // spread are written last.
                parts.sort_by_key(|part| rest_of(part).is_some());
                let Run { before, rest, .. } = run(parts.clone()).closed(node)?;
                let entries = match (before.is_empty(), rest) {
                    // A member written once for each of what its
                    // variables hold.
                    (_, Some(Some(each))) if !matches!(each, Syntax::Variable(_)) => {
                        self.built(parts, &[Holds::Entries, Holds::Items], node)?
                    }
                    (true, Some(Some(rest))) => self.spliced(
                        rest,
                        &[Holds::Entries, Holds::Items, Holds::Gathered, Holds::Other],
                        node,
                    )?,
                    _ => {
                        let mut members = Vec::new();
                        let rest = match rest {
                            Some(Some(rest @ Syntax::Variable(name)))
                                if self.depth == 0
                                    && self.holds.get(name) == Some(&Holds::Gathered) =>
                            {
                                members.push(kept(SPREAD, vec![("members", rest.clone())]));
                                None
                            }
                            Some(Some(rest)) => {
                                Some(self.spliced(rest, &[Holds::Entries, Holds::Items], node)?)
                            }
                            Some(None) => {
                                return Err(unsupported(format!(
                                    "{node}: `...` with nothing after it in a template"
                                )));
                            }
                            None => None,
                        };
                        for member in before {
                            members.push(self.template(member)?);
                        }
                        list(members, rest)
                    }
                };
                // The node says that it is a set, so that one built
                // with no member reads back as the empty set.
                Ok(kept(
                    "map",
                    vec![
                        ("entries", entries),
                        ("set", Syntax::Constant(Value::Boolean(true))),
                    ],
                ))
            }
            Syntax::Map(entries) => {
                let mut pairs = Vec::new();
                let mut rest = None;
                let mut terms = None;
                for (key, value) in entries {
                    if dots(key) {
                        // The named parts of a call are a record, which the
                        // engine makes no list of: the node keeps them so,
                        // and reading it back puts them among the entries.
                        if self.depth == 0
                            && matches!(value, Syntax::Variable(name)
                                if self.holds.get(name) == Some(&Holds::Terms))
                        {
                            terms = Some(value.clone());
                            continue;
                        }
                        rest = Some(self.spliced(value, &[Holds::Entries], node)?);
                        continue;
                    }
                    pairs.push(list(vec![self.template(key)?, self.template(value)?], None));
                }
                let mut said = vec![("entries", list(pairs, rest))];
                said.extend(terms.map(|terms| ("terms", terms)));
                Ok(kept("map", said))
            }
            Syntax::Tuple(items) => {
                let items = self.built(items.iter().collect(), &[Holds::Items], node)?;
                Ok(kept("tuple", vec![("items", items)]))
            }
            Syntax::Blank | Syntax::Reference(_) | Syntax::Constant(_) => Ok(quote(node)),
        }
    }

    /// The list of nodes a template's `parts` build, in order, what
    /// follows `...` after them.
    fn built(
        &mut self,
        parts: Vec<&Syntax>,
        holds: &[Holds],
        of: &Syntax,
    ) -> Result<Syntax, Error> {
        let Run {
            before,
            rest,
            after,
        } = run(parts);
        let mut items = Vec::new();
        for part in before {
            items.push(self.template(part)?);
        }
        let rest = match rest {
            // The set a premise gathered is no list, so it stands as one
            // part that says it is several ([`SPREAD`]).
            Some(Some(rest @ Syntax::Variable(name)))
                if self.depth == 0 && self.holds.get(name) == Some(&Holds::Gathered) =>
            {
                items.push(kept(SPREAD, vec![("members", rest.clone())]));
                None
            }
            Some(Some(rest @ Syntax::Variable(_))) => Some(self.spliced(rest, holds, of)?),
            // A template written once for each part: built from the
            // lists its variables hold, which it has to name one of.
            Some(Some(each)) => {
                let mut named = Vec::new();
                each.variables(&mut named);
                let repeats = |name: &String| {
                    matches!(
                        self.holds.get(name),
                        Some(Holds::Items | Holds::Deep(_)) | None
                    )
                };
                if !named.iter().any(repeats) {
                    return Err(unsupported(format!(
                        "{of}: `... {each}`, a template written once for each part that names no variable \
                         a pattern takes once for each part,"
                    )));
                }
                self.depth += 1;
                let each = self.template(each);
                self.depth -= 1;
                let each = each?;
                match self.depth == 0 && !self.beside.is_empty() {
                    true => {
                        let beside = std::mem::take(&mut self.beside);
                        items.push(kept(
                            SPREAD,
                            vec![
                                ("members", list(Vec::new(), Some(each))),
                                (
                                    BESIDE,
                                    list(beside.into_iter().map(Syntax::Variable).collect(), None),
                                ),
                            ],
                        ));
                        None
                    }
                    false => Some(each),
                }
            }
            Some(None) => {
                return Err(unsupported(format!(
                    "{of}: `...` with nothing after it in a template"
                )));
            }
            None => None,
        };
        let mut last = Vec::new();
        for part in after {
            last.push(self.template(part)?);
        }
        Ok(ended(items, rest, last))
    }

    /// The variable after `...` in a template, where what it holds can
    /// stand there: one of `holds`.
    fn spliced(&mut self, rest: &Syntax, holds: &[Holds], of: &Syntax) -> Result<Syntax, Error> {
        let Syntax::Variable(name) = rest else {
            return Err(unsupported(format!(
                "{of}: `... {rest}`, a template written once for each part,"
            )));
        };
        // Inside a template written once for each part what is spliced
        // is one item of a list of lists.
        if self.depth > 0 {
            return match self.holds.get(name) {
                Some(Holds::Deep(depth)) if *depth == self.depth + 1 => Ok(rest.clone()),
                _ => Err(unsupported(format!(
                    "{of}: `... ?{name}` in a template written once for each part, where ?{name} does not take the parts of each part,"
                ))),
            };
        }
        match self.holds.get(name) {
            Some(held) if holds.contains(held) => Ok(rest.clone()),
            Some(held) => Err(unsupported(format!(
                "{of}: `... ?{name}` where ?{name} holds {}",
                match held {
                    Holds::Form => "one form",
                    Holds::Items => "the parts of a call or a list",
                    Holds::Terms => "the named parts of a call",
                    Holds::Entries => "the entries of a set or a map",
                    Holds::Gathered => "the set a premise gathers",
                    Holds::Other => "what a premise that is no pattern binds",
                    Holds::Perhaps => "what a key of a map may leave out",
                    Holds::Deep(_) => "the parts of each of several parts",
                    Holds::Pair => "the keys or the values of the keyword pairs of a form",
                }
            ))),
            None => Err(unsupported(format!(
                "{of}: `... ?{name}` where ?{name} is a variable only a template names, which \
                 holds no parts,"
            ))),
        }
    }
}

/// The list of `items`, what takes the items after them, and the `last`
/// items, written after that.
fn ended(items: Vec<Syntax>, rest: Option<Syntax>, last: Vec<Syntax>) -> Syntax {
    match list(items, rest) {
        Syntax::Tuple(mut items) => {
            items.extend(last);
            Syntax::Tuple(items)
        }
        other => other,
    }
}

/// Whether `entry` is one entry of two variables, `{?key ?value}`: what
/// `... {?key ?value}` says of a call, its keyword pairs.
fn pair(entry: &Syntax) -> bool {
    match entry {
        Syntax::Map(entries) if !crate::select::is_set(entry) => matches!(
            entries.as_slice(),
            [(Syntax::Variable(_), Syntax::Variable(_))]
        ),
        _ => false,
    }
}
