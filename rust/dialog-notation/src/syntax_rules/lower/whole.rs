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
//!   engine's `collection/member` over the entries the value keeps;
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
//! premises ordered. Which rule a conclusion came through is the
//! engine's to say.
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

/// The claims of the relations a form is kept under, beside
/// [`CLAIMS`](super::CLAIMS).
pub const FORM_CLAIMS: &str = r#"
(claim (:syntax-form/operator text) :syntax.form/operator)
(claim (:syntax-form/value any) :syntax.form/value)
(claim (:syntax-form/key* text) :syntax.form/key)
(claim (:syntax-form/keyed any) :syntax.form/keyed)
(claim (:syntax-form/after-keywords any) :syntax.form/after-keywords)
"#;

/// A form with its keyword pairs read out of its parts: the form's word
/// applied to the parts before the pairs with each pair a named part,
/// and the list of the parts after the pairs.
///
/// The pairs begin at the first part that is a keyword and go on two
/// parts at a time while the first of the two is a keyword and a part
/// follows it. A form with no keyword among its parts has no pair, every
/// part before them and none after. `None` where the form applies no
/// word, or a keyword stands twice, or names a part the form already
/// names: a record holds a key once.
pub fn keyed(form: &Syntax) -> Option<(Syntax, Syntax)> {
    let Syntax::Application(operator, operand) = form else {
        return None;
    };
    let items = &operand.items;
    let from = items
        .iter()
        .position(|item| item.as_label().is_some())
        .unwrap_or(items.len());
    let mut terms = operand.terms.clone();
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
    ))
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

/// `pattern` with the empty map where a variable of `names` stands:
/// the named parts of a call that has none.
fn termless(pattern: &Syntax, names: &BTreeSet<String>) -> Syntax {
    match pattern {
        Syntax::Variable(name) if names.contains(name) => Syntax::Map(Vec::new()),
        Syntax::Application(..) if pattern.applies() == Some(QUOTE) => pattern.clone(),
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(termless(operator, names)),
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|item| termless(item, names))
                    .collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(label, term)| (label.clone(), termless(term, names)))
                    .collect(),
            },
        ),
        // Beside parts it names, a call that has no other says no rest.
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .filter(|(key, value)| {
                    !(dots(key) && matches!(value, Syntax::Variable(name) if names.contains(name)))
                })
                .map(|(key, value)| (termless(key, names), termless(value, names)))
                .collect(),
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| termless(item, names)).collect())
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
    for variant in variants(&rule.core)? {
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
    /// Each variable that takes the members of a set which, in this
    /// variant, is the empty set: it holds no member.
    emptied: Vec<String>,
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
    // `(?members collection/member ?member)`, reads the forms too.
    for member in rule.when.iter().chain(&rule.unless) {
        if let Some((Syntax::Variable(name), "collection/member", _)) =
            phase::formula_parts(&member.form)
        {
            out.insert(name.clone());
        }
    }
    out
}

/// The name of the variable that takes every member of the set `node`,
/// `#{... ?members}`.
fn every_member(node: &Syntax) -> Option<&str> {
    match node {
        Syntax::Map(entries) if crate::select::is_set(node) => match entries.as_slice() {
            [(_, only)] => match rest_of(only) {
                Some(Syntax::Variable(name)) => Some(name),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    }
}

/// The sets of `node`, a pattern, whose every member a variable of
/// `names` takes, outside any pattern each part matches.
fn whole_sets(node: &Syntax, names: &BTreeSet<String>, out: &mut Vec<String>) {
    if let Some(name) = every_member(node) {
        if names.contains(name) && !out.iter().any(|known| known == name) {
            out.push(name.to_string());
        }
        return;
    }
    if rest_of(node).is_some() {
        return;
    }
    match node {
        Syntax::Application(operator, operand) => {
            whole_sets(operator, names, out);
            for part in operand.items.iter().chain(operand.terms.values()) {
                whole_sets(part, names, out);
            }
        }
        Syntax::Map(entries) => {
            for (key, value) in entries {
                whole_sets(key, names, out);
                whole_sets(value, names, out);
            }
        }
        Syntax::Tuple(items) => {
            for item in items {
                whole_sets(item, names, out);
            }
        }
        _ => {}
    }
}

/// Each of `made` once for each choice, of each set of a pattern whose
/// every member a variable takes that a template writes one at a time
/// ([`listed`]), between the set's holding a member and its being the
/// empty set.
///
/// A set is kept as its members in a list and the empty set as one
/// blank member, so the members of a set are each item of that list but
/// where it is the empty set, which has none: two rules.
fn emptied_sets(made: Vec<Variant>) -> Vec<Variant> {
    let mut all = Vec::new();
    for variant in made {
        let names = membered(&variant.core);
        let mut whole = Vec::new();
        for member in &variant.core.when {
            if let Some((_, value)) = form_premise(&member.form) {
                whole_sets(value, &names, &mut whole);
            }
        }
        let mut choices = vec![variant];
        for name in whole {
            let mut next = Vec::with_capacity(choices.len() * 2);
            for choice in choices {
                let mut empty = Variant {
                    core: choice.core.clone(),
                    absent: choice.absent.clone(),
                    unpaired: choice.unpaired.clone(),
                    emptied: choice.emptied.clone(),
                };
                empty.emptied.push(name.clone());
                next.push(choice);
                next.push(empty);
            }
            choices = next;
        }
        all.extend(choices);
    }
    all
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
                    emptied: choice.emptied.clone(),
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
fn variants(rule: &Core) -> Result<Vec<Variant>, Error> {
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
            if let (true, inner) = phase::under_key(pattern) {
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
    let mut made = Vec::new();
    'choices: for choice in 0..(1usize << optional.len()) {
        let mut core = rule.clone();
        let mut absent = Vec::new();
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
                            Some((Syntax::Variable(name), "collection/member", _)) if name == rest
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
            emptied: Vec::new(),
        });
    }
    Ok(emptied_sets(paired(made)?))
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
    /// The variables the templates write as members one at a time
    /// ([`listed`]): one that takes every member of a set holds them as
    /// a list of forms.
    membered: BTreeSet<String>,
    /// The variables that take every member of a set which this
    /// variant of the rule reads as the empty set.
    empties: BTreeSet<String>,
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
            templated,
            holds: BTreeMap::new(),
            depth: 0,
            added: Vec::new(),
            pairs: BTreeMap::new(),
            membered: membered(rule),
            empties: BTreeSet::new(),
            rests: BTreeMap::new(),
            words: Vec::new(),
            concludes: Vec::new(),
        }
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
        for name in [key, value] {
            if self.holds.insert(name.to_string(), Holds::Pair).is_some() {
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
        Ok(vec![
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
        ])
    }

    /// The ordinary rules `variant` of a rule is, one a conclusion.
    fn rule(
        &mut self,
        variant: &Variant,
        survey: &Survey,
    ) -> Result<Vec<(Syntax, Vec<String>)>, Error> {
        let rule = &variant.core;
        let mut premises = Vec::new();
        let mut needed: Vec<String> = Vec::new();
        // Beside a read that names no layer, or that takes a value
        // apart and names its layer by a variable, the engine gives a
        // fold its value over nothing and says nothing of it. So every
        // read of a rule that gathers names the layer the forms are
        // held in, where everything a rule that does not gather
        // concludes about them is, and so does the fold.
        let session = phase::keyword(LAYER);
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
            unpaired.push(match folds {
                true => placed(&read, session.clone()),
                false => read,
            });
            unpaired.push(phase::apply_parts(none, "=", Syntax::Map(Vec::new())));
        }
        // A set that is the empty set in this variant: what took its
        // members holds none.
        for name in &variant.emptied {
            let holder = Syntax::Variable(name.clone());
            unpaired.push(phase::apply_parts(holder, "=", list(Vec::new(), None)));
            self.empties.insert(name.clone());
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
                         backtick: `(?f :syntax/form `(app/greet ?who ?text))`",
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
            for read in reads {
                premises.push(match folds {
                    true => placed(&read, session.clone()),
                    false => read,
                });
            }
            premises.append(&mut self.added);
        }
        premises.append(&mut unpaired);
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
                .is_some_and(|(relation, _)| survey.concluded.get(relation).is_some_and(|by| by.0));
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
                    premises.push(match unplaced {
                        true => placed(&member.form, session.clone()),
                        false => member.form.clone(),
                    });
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
                (None, Some(_)) if folds && unplaced => {
                    premises.push(placed(&member.form, session.clone()));
                }
                _ => premises.push(member.form.clone()),
            }
        }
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
                    match folds {
                        true => placed(&fits, session.clone()),
                        false => fits,
                    }
                }
                None => {
                    self.no_rest_of_a_set(&member.form)?;
                    self.negated(&member.form, survey, folds)?
                }
            };
            premises.push(phase::apply("unless", vec![negated]));
        }
        // A key left out of the form: the rule takes no form that has
        // it.
        for (subject, key) in &variant.absent {
            let has = fact(subject, KEY, Syntax::Constant(Value::String(key.clone())));
            premises.push(phase::apply(
                "unless",
                vec![match folds {
                    true => placed(&has, session.clone()),
                    false => has,
                }],
            ));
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
                 backtick: `(unless (?f :syntax/form `(app/greet :world)))`"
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
        if let Some((_, relation, _)) = phase::fact_parts(premise)
            && let Some(label) = relation.as_label()
            && (Conclusion::of(label).is_some() || label == REWRITE)
        {
            return Err(unsupported(format!(
                "{premise}: a premise that reads what the rules about syntax conclude"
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
            .is_some_and(|relation| survey.concluded.get(relation).is_some_and(|by| by.0));
        // What a rule that gathers concludes answers in a layer that
        // depends on the rule, and a negation reads one layer.
        if gathered {
            return Err(unsupported(format!(
                "{premise}: `unless` of a relation that a rule which gathers concludes"
            )));
        }
        Ok(
            match folds && reads.is_some() && phase::applied_layer(premise).is_none() {
                true => placed(premise, phase::keyword(LAYER)),
                false => premise.clone(),
            },
        )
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
                self.no_rest_of_a_set(written)?;
                written.clone()
            }
        };
        if label == REWRITE {
            return Err(rewrite(conclusion));
        }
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
                // A key the form may leave out is lowered as two rules,
                // which only the form a rule reads is ([`variants`]).
                if phase::option(pattern).is_some() {
                    return Err(unsupported(format!(
                        "{pattern} under the key :{key} of a form inside the form a rule reads \
                         (a key a form may leave out)"
                    )));
                }
                named.push((key.as_str(), self.pattern(phase::under_key(pattern).1)?));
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
        // The named parts are exactly the ones written: a record read
        // in a premise is open, so what it does not name is bound and
        // said to be nothing.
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
            if phase::option(term).is_some() {
                return Err(unsupported(format!(
                    "{term} under the key :{label} of a form inside the form a rule reads (a \
                     key a form may leave out)"
                )));
            }
            named.push((label.as_str(), self.pattern(phase::under_key(term).1)?));
        }
        let terms = match named.is_empty() {
            true => others,
            false => record(named, Some(others)),
        };
        Ok(kept("parameters", vec![("items", items), ("terms", terms)]))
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
            Syntax::Variable(name) => {
                self.hold(name, Holds::Form, node)?;
                Ok(node.clone())
            }
            Syntax::Blank => Ok(Syntax::Blank),
            Syntax::Application(operator, operand) => {
                if node.applies() == Some(QUASIQUOTE) || node.applies() == Some(QUOTE) {
                    return Err(unsupported(format!("{node}: a quote inside a pattern")));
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
                        vec![list(vec![Syntax::Blank, quote(&Syntax::Blank)], None)],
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
                        list(vec![list(vec![Syntax::Blank, member], None)], None)
                    }
                    // Every member, as the value keeps them.
                    [only] if matches!(only.pattern, Syntax::Variable(_) | Syntax::Blank) => {
                        match only.pattern {
                            // The empty set, kept as one blank member, in
                            // the variant of the rule that reads it so:
                            // what takes its members holds none.
                            rest @ Syntax::Variable(name) if self.empties.contains(name) => {
                                self.hold(name, Holds::Items, rest)?;
                                list(
                                    vec![list(vec![Syntax::Blank, quote(&Syntax::Blank)], None)],
                                    None,
                                )
                            }
                            // A template writes the members one at a
                            // time: each member, where the set is not
                            // the empty one, which is kept as one blank
                            // member and is a rule of its own
                            // ([`emptied_sets`]).
                            rest @ Syntax::Variable(name)
                                if self.depth == 0 && self.membered.contains(name) =>
                            {
                                self.hold(name, Holds::Items, rest)?;
                                self.added.push(phase::apply(
                                    "unless",
                                    vec![phase::apply_parts(
                                        rest.clone(),
                                        "=",
                                        list(vec![quote(&Syntax::Blank)], None),
                                    )],
                                ));
                                list(
                                    Vec::new(),
                                    Some(list(vec![Syntax::Blank, rest.clone()], None)),
                                )
                            }
                            rest @ Syntax::Variable(name) => {
                                self.hold(name, Holds::Entries, rest)?;
                                rest.clone()
                            }
                            _ => Syntax::Blank,
                        }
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
                            // which the pattern says by an empty map;
                            // a member whose pattern needs any other
                            // premise cannot be told by it.
                            let mut nothing = BTreeSet::new();
                            for premise in &self.added[before..] {
                                match phase::formula_parts(premise) {
                                    Some((Syntax::Variable(name), "=", none))
                                        if {
                                            let mut held = Vec::new();
                                            none.variables(&mut held);
                                            held.is_empty()
                                        } =>
                                    {
                                        nothing.insert(name.clone());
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
                            let by = unnamed(&termless(&member, &nothing));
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
                for (key, value) in entries.iter().filter(|(key, _)| !dots(key)) {
                    if !fixed(key, false) {
                        return Err(unsupported(format!(
                            "{node}: a key of a map that is a variable"
                        )));
                    }
                    if phase::option(value).is_some() {
                        return Err(unsupported(format!(
                            "{value} under the key {key} of a map (a key a form may leave \
                             out)"
                        )));
                    }
                    keyed.push((key, phase::under_key(value).1));
                }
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
                            rest.clone()
                        }
                        Syntax::Blank => Syntax::Blank,
                        other => {
                            return Err(unsupported(format!(
                                "{node}: `... {other}`, a pattern each entry is to match,"
                            )));
                        }
                    },
                    Some(rest) => {
                        self.unread(Some(rest), node)?;
                        let entries = self.fresh("entries");
                        for (key, value) in keyed {
                            let at = self.added.len();
                            let value = self.pattern(value)?;
                            self.added.insert(
                                at,
                                phase::apply_parts(
                                    entries.clone(),
                                    "collection/member",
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

    /// What takes the members of a set, or the entries of a map, beside
    /// the ones a pattern names is every one left. That is not said on
    /// the engine, so the rule may name it there and nowhere else.
    fn unread(&mut self, rest: Option<&Syntax>, of: &Syntax) -> Result<(), Error> {
        match rest {
            Some(Syntax::Variable(name)) if self.uses.get(name).copied().unwrap_or(0) > 1 => {
                Err(unsupported(format!(
                    "{of}: ?{name}, every member a pattern leaves once it has named one, read \
                     elsewhere in the rule"
                )))
            }
            Some(Syntax::Variable(_) | Syntax::Blank) | None => Ok(()),
            Some(other) => Err(unsupported(format!(
                "{of}: `... {other}`, a pattern each part not named is to match,"
            ))),
        }
    }

    /// The value the template `node` builds.
    fn template(&mut self, node: &Syntax) -> Result<Syntax, Error> {
        if fixed(node, true) {
            return Ok(quote(node));
        }
        match node {
            // Inside a template written once for each part a variable
            // stands for one item of the list it holds, so it has to
            // hold one, nested as deep as the template is.
            Syntax::Variable(name) if self.depth > 0 => match self.holds.get(name) {
                Some(Holds::Items) if self.depth == 1 => Ok(node.clone()),
                Some(Holds::Deep(depth)) if *depth == self.depth => Ok(node.clone()),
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
                    Holds::Items | Holds::Terms | Holds::Entries | Holds::Deep(_) | Holds::Pair,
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
            Syntax::Application(operator, operand) => {
                if node.applies() == Some(QUASIQUOTE) || node.applies() == Some(QUOTE) {
                    return Err(unsupported(format!("{node}: a quote inside a template")));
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
                        let rest = match rest {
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
                        let mut members = Vec::new();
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
                for (key, value) in entries {
                    if dots(key) {
                        rest = Some(self.spliced(value, &[Holds::Entries], node)?);
                        continue;
                    }
                    pairs.push(list(vec![self.template(key)?, self.template(value)?], None));
                }
                Ok(kept("map", vec![("entries", list(pairs, rest))]))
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
        let rest = match rest {
            Some(Some(rest @ Syntax::Variable(_))) => Some(self.spliced(rest, holds, of)?),
            // A template written once for each part: built from the
            // lists its variables hold, which it has to name one of.
            Some(Some(each)) => {
                let mut named = Vec::new();
                each.variables(&mut named);
                if named.is_empty() {
                    return Err(unsupported(format!(
                        "{of}: `... {each}`, a template written once for each part that names no variable,"
                    )));
                }
                self.depth += 1;
                let each = self.template(each);
                self.depth -= 1;
                Some(each?)
            }
            Some(None) => {
                return Err(unsupported(format!(
                    "{of}: `...` with nothing after it in a template"
                )));
            }
            None => None,
        };
        let mut items = Vec::new();
        for part in before {
            items.push(self.template(part)?);
        }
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
