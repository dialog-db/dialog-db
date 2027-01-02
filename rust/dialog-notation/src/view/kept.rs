//! What the forms of stored views compile to, kept from one check to the next.
//!
//! A page asks for a dozen views, and each time it opens reads what they are
//! written as from the branch and compiles it, which takes most of the time of
//! the check ([`super::synced`]). What a form compiles to follows from the form
//! and from the shapes it reaches alone, so it is kept beside both, and used
//! where both are the same again.
//!
//! Nothing here is told that a view changed, and nothing has to be: what the
//! branch holds is read for each check, and an entry is found by all of it. A
//! view that a commit or a sync changes is another form, one it places at any
//! depth is another shape, and either is found under no entry. For the same
//! reason one store serves every branch and page of a program: which of them
//! asked says nothing of what a form compiles to. What a page's policy takes of
//! its markup is no part of that, and is asked each time.
//!
//! The rule stored beside a view is read from its definition as often, and
//! turned back into a form, so what that comes to is kept too, found by that
//! value and by the entity it is stored under.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::{self, Debug, Write};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use dialog_corpus::{Entity, Value};
use dialog_query::DeductiveRule;
use dialog_query::rule::statement::derives_entities;

use crate::phase::compile::{Lowers, Shapes};
use crate::view::shape::{Shaped, shapes_reached};
use crate::view::synced::form_of;
use crate::{Error, Step, Syntax};

/// The most entries kept of each kind: twice as many as one document reads
/// views, since a view whose list is a rule of its own is compiled in two ways.
const MOST: usize = 512;

/// The most kept of forms and of what they came to, by [`weight`]. That is 40 MB
/// of memory at most, and a page of twelve small views is some hundred
/// kilobytes. A peer writes as large a view as it likes.
const FORMS_HELD: usize = 8 << 20;

/// The most kept of stored rules, by [`weight`].
const RULES_HELD: usize = 2 << 20;

/// How much the forms that come to no shape may weigh.
const SHAPELESS_HELD: usize = 2 << 20;

static FORMS: Mutex<Kept<Entry>> = Mutex::new(Kept::new(FORMS_HELD));

/// The forms that come to no shape, as a plain rule's do, or to another rule
/// than they stand beside. They are kept apart, so that as many as a peer
/// writes take no room from a view.
static SHAPELESS: Mutex<Kept<Entry>> = Mutex::new(Kept::new(SHAPELESS_HELD));

static RULES: Mutex<Kept<(Value, Stored)>> = Mutex::new(Kept::new(RULES_HELD));

/// The most rules held that a check has read and not compiled the forms of,
/// and the most their definitions may weigh.
const READ: usize = 256;
const READ_HELD: usize = 1 << 20;

/// The rules a check has read whose forms it has yet to compile: what each
/// form comes to is the rule it was read from, and to make that again takes as
/// long as to read it. They are the check's own, and gone with it however it
/// ends: many checks wait for the branch at once.
pub(crate) struct ReadRules(Mutex<Kept<(Entity, DeductiveRule)>>);

thread_local! {
    /// The rules that were read for the forms this thread compiles now.
    static UNUSED: RefCell<Kept<(Entity, DeductiveRule)>> =
        const { RefCell::new(Kept::new(READ_HELD)) };
}

impl ReadRules {
    pub(crate) fn new() -> Self {
        ReadRules(Mutex::new(Kept::new(READ_HELD)))
    }

    fn keep(&self, entity: &Entity, rule: DeductiveRule, weight: usize) {
        let mut read = open(&self.0);
        if read.entries.len() < READ {
            read.keep((entity.clone(), rule), weight);
        }
    }

    /// What `compile` gives, which finds these rules by [`take_read`].
    pub(crate) fn within<T>(self, compile: impl FnOnce() -> T) -> T {
        /// Puts back what stood before, where `compile` panics too.
        struct Before(Option<Kept<(Entity, DeductiveRule)>>);
        impl Drop for Before {
            fn drop(&mut self) {
                if let Some(before) = self.0.take() {
                    UNUSED.set(before);
                }
            }
        }
        let read = self.0.into_inner().unwrap_or_else(PoisonError::into_inner);
        let _before = Before(Some(UNUSED.replace(read)));
        compile()
    }
}

/// The rule stored under `entity`, where the check whose forms are compiled
/// now read it, and its form was not compiled since.
pub(crate) fn take_read(entity: &Entity) -> Option<DeductiveRule> {
    UNUSED.with_borrow_mut(|unused| {
        unused
            .take(|(held, _)| held == entity)
            .map(|(_, rule)| rule)
    })
}

/// What a check asks of a rule that was read from its definition. The rule
/// itself is not among it: compiled it weighs six to ten times this, and no
/// view is drawn by it.
#[derive(Clone, Debug)]
pub(crate) struct Stored {
    rule: Entity,
    /// The relations it concludes, as [`derives_entities`] names them.
    pub(crate) concludes: BTreeSet<Entity>,
    /// The form a page compiles it by, and the relations that reads, as
    /// [`form_of`] gives them.
    pub(crate) form: Option<Arc<(Syntax, Vec<String>)>>,
}

/// What `body` stores under `entity`: `None` where it holds no rule, or
/// another. `restore` reads the rule, which goes to `read`.
pub(crate) fn stored(
    entity: &Entity,
    body: &Value,
    read: &ReadRules,
    restore: impl FnOnce() -> Option<DeductiveRule>,
) -> Option<Stored> {
    let same = |(held, stored): &(Value, Stored)| stored.rule == *entity && held == body;
    if let Some((_, stored)) = open(&RULES).find(same) {
        return Some(stored.clone());
    }
    let rule = restore()?;
    if !rule.stored_as(entity) {
        return None;
    }
    let stored = Stored {
        rule: entity.clone(),
        concludes: derives_entities(&rule),
        form: form_of(entity, body).map(Arc::new),
    };
    let entry = (body.clone(), stored.clone());
    let weight = weight(&entry);
    open(&RULES).keep(entry, weight);
    read.keep(entity, rule, weight);
    Some(stored)
}

/// Whether `body` was read as the rule stored under `entity`, which is still
/// kept: a view drawn from a branch has its rule read before its form is
/// compiled, and what its form comes to need not be read a second time.
pub(crate) fn was_read(entity: &Entity, body: &Value) -> bool {
    open(&RULES)
        .find(|(held, stored)| stored.rule == *entity && held == body)
        .is_some()
}

/// The shapes that `form`, written beside `rule`, compiles to under `shapes`
/// and is stored as `rule` by: none where it is another rule.
///
/// Where `lowers` is [`Lowers::Later`], one that no levels are made of is given
/// too.
pub(crate) fn compiled(
    rule: &Entity,
    form: &Syntax,
    shapes: &Shapes,
    lowers: Lowers,
) -> Result<Vec<Shaped>, Error> {
    let by = shapes_reached(form, shapes);
    let kept = open(&FORMS)
        .find(|entry| entry.is_of(rule, form, &by))
        .map(|entry| entry.shaped.clone());
    // One that cannot be lowered is kept of a check that left that to be found
    // later. It is refused below, as a form that was never compiled is.
    let lowered = |shaped: &Vec<Shaped>| {
        lowers == Lowers::Later || shaped.iter().all(|shaped| shaped.lowerable().is_ok())
    };
    if let Some(shaped) = kept.filter(lowered) {
        return Ok(shaped);
    }
    let shapeless = open(&SHAPELESS)
        .find(|entry| entry.is_of(rule, form, &by))
        .is_some();
    if shapeless {
        return Ok(Vec::new());
    }
    let steps = crate::compile::compiled_with(form, shapes, lowers)?;
    let shaped = steps.into_iter().filter_map(|step| match step {
        Step::Shaped(shaped) => Some(*shaped),
        _ => None,
    });
    let shaped: Vec<Shaped> = shaped
        .filter(|shaped| shaped.rule().is_some_and(|own| own.this() == *rule))
        .collect();
    let kept = match shaped.is_empty() {
        true => &SHAPELESS,
        false => &FORMS,
    };
    let entry = Entry::new(rule, form, &by, &shaped);
    let weight = entry.weight();
    open(kept).keep(entry, weight);
    Ok(shaped)
}

/// The entries of `kept`. Those left by a panic are whole, so they are good.
fn open<T>(kept: &Mutex<Kept<T>>) -> MutexGuard<'_, Kept<T>> {
    kept.lock().unwrap_or_else(PoisonError::into_inner)
}

/// How much `entry` holds: how long it is written out for a debugger, which
/// reaches every rule, level and premise in it. The memory it takes is three to
/// five times that, whether it holds text, elements or lists, where a view of a
/// hundred lists takes eight hundred times its own text. It is counted, not
/// written, in a small part of the time the form takes to compile.
fn weight(entry: &impl Debug) -> usize {
    struct Count(usize);
    impl Write for Count {
        fn write_str(&mut self, text: &str) -> fmt::Result {
            self.0 += text.len();
            Ok(())
        }
    }
    let mut count = Count(0);
    // Neither a count nor what is derived fails; one that did would be kept
    // for more than there is room for, and so not at all.
    match write!(count, "{entry:?}") {
        Ok(()) => count.0,
        Err(_) => usize::MAX,
    }
}

fn weight_of(part: &dyn Debug) -> usize {
    weight(&part)
}

/// What one form compiled to.
#[derive(Debug)]
struct Entry {
    rule: Entity,
    form: Syntax,
    /// The shapes it reached, by their relations.
    by: Shapes,
    shaped: Vec<Shaped>,
}

impl Entry {
    fn new(rule: &Entity, form: &Syntax, by: &BTreeMap<&str, &Shaped>, shaped: &[Shaped]) -> Self {
        Entry {
            rule: rule.clone(),
            form: form.clone(),
            by: by
                .iter()
                .map(|(relation, shaped)| (relation.to_string(), (*shaped).clone()))
                .collect(),
            shaped: shaped.to_vec(),
        }
    }

    /// How much it holds, by [`weight`]. A shape is among those of every form
    /// that reaches it, and is weighed once.
    fn weight(&self) -> usize {
        let shapes = self.by.values().chain(&self.shaped);
        let shapes: usize = shapes.map(|shaped| shaped.weight(&weight_of)).sum();
        weight(&self.form) + shapes
    }

    /// Whether it is what `form` compiled to beside `rule`, reaching `by`.
    fn is_of(&self, rule: &Entity, form: &Syntax, by: &BTreeMap<&str, &Shaped>) -> bool {
        self.rule == *rule
            && self.by.len() == by.len()
            && self.form == *form
            && self
                .by
                .iter()
                .zip(by)
                .all(|(one, other)| one.0 == other.0 && one.1.comes_to(other.1))
    }
}

/// Entries with the weight of each, the one used last at the end.
struct Kept<T> {
    entries: VecDeque<(T, usize)>,
    /// How much the entries weigh.
    weight: usize,
    /// How much they may.
    room: usize,
}

impl<T> Kept<T> {
    const fn new(room: usize) -> Self {
        Kept {
            entries: VecDeque::new(),
            weight: 0,
            room,
        }
    }

    /// The entry that `is` says is looked for, kept no more.
    fn take(&mut self, is: impl Fn(&T) -> bool) -> Option<T> {
        let at = self.entries.iter().position(|(entry, _)| is(entry))?;
        let (entry, weight) = self.entries.remove(at)?;
        self.weight -= weight;
        Some(entry)
    }

    /// The entry that `is` says is looked for.
    fn find(&mut self, is: impl Fn(&T) -> bool) -> Option<&T> {
        let at = self.entries.iter().position(|(entry, _)| is(entry))?;
        let entry = self.entries.remove(at)?;
        self.entries.push_back(entry);
        self.entries.back().map(|(entry, _)| entry)
    }

    /// Keep `entry`, of `weight`, and let go of those used longest ago that
    /// there is no room for beside it. One that is more than there is room for
    /// is not kept.
    fn keep(&mut self, entry: T, weight: usize) {
        if weight > self.room {
            return;
        }
        self.weight += weight;
        self.entries.push_back((entry, weight));
        while self.entries.len() > MOST || self.weight > self.room {
            let Some((_, oldest)) = self.entries.pop_front() else {
                return;
            };
            self.weight -= oldest;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use dialog_corpus::{Entity, Value};

    use super::{
        Entry, FORMS_HELD, Kept, MOST, ReadRules, Stored, compiled, derives_entities, form_of,
        stored, take_read, was_read, weight, weight_of,
    };
    use crate::phase::compile::{Lowers, Shapes};
    use crate::view::shape::{Shaped, rule_weight, shapes_reached};
    use crate::{Analyzer, Error, Step, Syntax};
    use dialog_query::DeductiveRule;

    /// A page that places a list that places a card, each after the one it
    /// places, with `card` in the card.
    fn forms(card: &str) -> Result<(Vec<Syntax>, Shapes), Error> {
        let text = format!(
            r#"
            (concept :board/name :the app.board/name :as text)
            (concept :list/board :the app.list/board :as entity)
            (concept :list/name :the app.list/name :as text)
            (concept :card/list :the app.card/list :as entity)
            (concept :card/title :the app.card/title :as text)
            (concept :board/page :the app.board/page :as {{:html any}})
            (concept :list/view :the app.list/view :as {{:html any}})
            (concept :card/view :the app.card/view :as {{:html any}})
            (view/html (?c :card/view [:li {card}]) (?c :card/title ?ct))
            (view/html (?l :list/view [:section [:h1 ?ln] [:ul ... (distinct ?card)]])
              (?l :list/name ?ln) (?c :card/list ?l) (?c :card/view {{:html ?card}}))
            (view/html (?b :board/page [:main [:h1 ?bn] [:div ... (distinct ?list)]])
              (?b :board/name ?bn) (?l :list/board ?b) (?l :list/view {{:html ?list}}))
            "#
        );
        let (views, shapes) = views(&text)?;
        assert_eq!(views.len(), 3);
        Ok((views, shapes))
    }

    /// The views that `text` writes, and what each compiles to over those
    /// before it.
    fn views(text: &str) -> Result<(Vec<Syntax>, Shapes), Error> {
        let mut analyzer = Analyzer::new()?;
        let analysis = analyzer.take(&crate::parse_document(text).trees);
        let said = &analysis.diagnostics;
        assert!(said.is_empty(), "{said:?}");
        let (mut views, mut shapes) = (Vec::new(), Shapes::new());
        for tree in analysis.analyzed {
            for step in crate::compile::compiled_with(&tree, &shapes, Lowers::Now)? {
                if let Step::Shaped(shaped) = step {
                    shapes.insert(shaped.name.clone(), *shaped);
                    views.push(tree.clone());
                }
            }
        }
        Ok((views, shapes))
    }

    /// What `body` stores under `entity`, read from it where it is not kept.
    fn read(entity: &Entity, body: &Value, rules: &ReadRules) -> Option<Stored> {
        stored(entity, body, rules, || DeductiveRule::restore(body).ok())
    }

    /// The entry of `form`, which concludes `relation`, under `shapes`.
    fn entry(form: &Syntax, relation: &str, shapes: &Shapes) -> Entry {
        let shaped = &shapes[relation];
        let rule = shaped.rule().expect("a rule").this();
        let by = shapes_reached(form, shapes);
        Entry::new(&rule, form, &by, std::slice::from_ref(shaped))
    }

    fn put(kept: &mut Kept<Entry>, entry: Entry) {
        let weight = entry.weight();
        kept.keep(entry, weight);
    }

    /// Whether `kept` has what `form` compiles to under `shapes`.
    fn found(kept: &mut Kept<Entry>, form: &Syntax, relation: &str, shapes: &Shapes) -> bool {
        let rule = shapes[relation].rule().expect("a rule").this();
        let by = shapes_reached(form, shapes);
        kept.find(|entry| entry.is_of(&rule, form, &by)).is_some()
    }

    #[test]
    fn it_finds_a_view_by_every_view_it_places() -> Result<(), Error> {
        const PAGE: &str = "app.board/page";
        let (forms, shapes) = forms("?ct")?;
        let page = &forms[2];
        let by: Vec<&str> = shapes_reached(page, &shapes).into_keys().collect();
        assert_eq!(by, [PAGE, "app.card/view", "app.list/view"]);

        let mut kept = Kept::new(FORMS_HELD);
        put(&mut kept, entry(page, PAGE, &shapes));
        assert!(found(&mut kept, page, PAGE, &shapes));

        // The card is another, and neither the page's form and rule nor the
        // list's say so.
        let (others, changed) = self::forms("[:b ?ct]")?;
        assert_eq!(others[1..], forms[1..]);
        let rule = |shapes: &Shapes, of: &str| shapes[of].rule().map(|rule| rule.this());
        for of in [PAGE, "app.list/view"] {
            assert_eq!(rule(&changed, of), rule(&shapes, of), "{of}");
        }
        assert!(!found(&mut kept, page, PAGE, &changed));

        // One it places is there no more.
        for gone in ["app.card/view", "app.list/view"] {
            let mut fewer = shapes.clone();
            fewer.remove(gone);
            assert!(!found(&mut kept, page, PAGE, &fewer), "{gone}");
        }
        // One it does not place says nothing of it.
        let mut more = shapes.clone();
        more.insert("app.other/value".into(), shapes["app.card/view"].clone());
        assert!(found(&mut kept, page, PAGE, &more));
        Ok(())
    }

    /// A page lowers the view it draws. Those it places are lowered only where
    /// each has to stand alone, which a form kept without it is asked for then.
    #[test]
    fn it_lowers_a_view_when_it_is_asked_to() -> Result<(), Error> {
        const PAGE: &str = "app.board/page";
        let (forms, shapes) = forms("[:i ?ct]")?;
        let mut later = Shapes::new();
        for (form, name) in forms.iter().zip(["app.card/view", "app.list/view", PAGE]) {
            let rule = shapes[name].rule().expect("a rule").this();
            let shaped = compiled(&rule, form, &later, Lowers::Later)?;
            assert_eq!(shaped[0].rule().map(DeductiveRule::this), Some(rule));
            assert!(!shaped[0].is_lowered(), "{name}");
            later.insert(name.into(), shaped[0].clone());
        }
        let page = later.remove(PAGE).expect("the page");
        let rule = page.rule().expect("a rule").this();
        let now = compiled(&rule, &forms[2], &later, Lowers::Now)?;
        // It is the kept one, and what it places is not lowered for it.
        assert_eq!(now, [page.clone()]);
        assert!(now[0].is_lowered() && page.is_lowered());
        assert!(!later["app.list/view"].is_lowered());
        Ok(())
    }

    #[test]
    fn it_keeps_the_forms_used_last() -> Result<(), Error> {
        let (forms, shapes) = forms("?ct")?;
        let by = shapes_reached(&forms[0], &shapes);
        let rule = |at: usize| -> Entity { format!("rule:{at}").parse().expect("an entity") };
        // As if each were the form of another rule.
        let keep = |at: usize, kept: &mut Kept<Entry>| {
            let of = entry(&forms[0], "app.card/view", &shapes);
            let rule = rule(at);
            put(kept, Entry { rule, ..of });
        };
        let has = |at: usize, kept: &mut Kept<Entry>| {
            let rule = rule(at);
            kept.find(|entry| entry.is_of(&rule, &forms[0], &by))
                .is_some()
        };
        let mut kept = Kept::new(usize::MAX);
        (0..MOST).for_each(|at| keep(at, &mut kept));
        // The first is used again, so the second goes for another.
        assert!(has(0, &mut kept));
        keep(MOST, &mut kept);
        assert_eq!(kept.entries.len(), MOST);
        assert!(has(0, &mut kept) && has(MOST, &mut kept) && !has(1, &mut kept));
        let weight: usize = kept.entries.iter().map(|(_, weight)| weight).sum();
        assert_eq!(kept.weight, weight);
        Ok(())
    }

    #[test]
    fn it_keeps_no_more_than_there_is_room_for() -> Result<(), Error> {
        const CARD: &str = "app.card/view";
        let of = |text: usize| -> Result<Entry, Error> {
            let (forms, shapes) = forms(&format!("?ct \"{}\"", "a".repeat(text)))?;
            Ok(entry(&forms[0], CARD, &shapes))
        };
        let mut kept = Kept::new(1 << 20);
        for at in 0..8 {
            put(&mut kept, of((1 << 13) + at)?);
            assert!(kept.weight <= kept.room, "{}", kept.weight);
        }
        let entries = kept.entries.len();
        assert!((2..8).contains(&entries), "{entries}");
        // One there is no room for takes none from the others.
        put(&mut kept, of(1 << 20)?);
        assert_eq!(kept.entries.len(), entries);
        Ok(())
    }

    /// A card of `lists` lists, no two alike, which would be gathered once.
    fn lists(lists: usize) -> Result<(Vec<Syntax>, Shapes), Error> {
        let lists: String = (0..lists)
            .map(|at| format!("[:ul ... (distinct [:li ?g {at}])]"))
            .collect();
        views(&format!(
            r#"
            (concept :card/title :the app.card/title :as text)
            (concept :card/tag :the app.card/tag :as text)
            (concept :card/view :the app.card/view :as {{:html any}})
            (view/html (?c :card/view [:li ?t {lists}]) (?c :card/title ?t) (?c :card/tag* ?g))
            "#
        ))
    }

    /// A list is levels and rules of its own, so a view of many holds far more
    /// than its text says.
    #[test]
    fn it_weighs_a_view_by_the_rules_and_levels_of_its_lists() -> Result<(), Error> {
        let of = |many: usize| -> Result<(usize, usize), Error> {
            let (views, shapes) = lists(many)?;
            let text = views[0].to_string().len();
            Ok((entry(&views[0], "app.card/view", &shapes).weight(), text))
        };
        let ((one, _), (many, text)) = (of(1)?, of(16)?);
        assert!(many > 6 * one, "{many} for sixteen, {one} for one");
        assert!(many > 32 * text, "{many} for a text of {text}");
        Ok(())
    }

    /// A rule weighs by its definition about what it does written out, which is
    /// what the room for the kept is counted in ([`weight`]).
    #[test]
    fn it_weighs_a_rule_by_its_definition() -> Result<(), Error> {
        let long = format!("?ct \"{}\"", "a".repeat(1 << 14));
        for (_, shapes) in [
            forms("?ct")?,
            forms("[:b {:class \"one\"} [:i ?ct]]")?,
            forms(&long)?,
            lists(1)?,
            lists(16)?,
            lists(64)?,
        ] {
            for (name, shaped) in &shapes {
                for stored in &shaped.stored {
                    let by = rule_weight(&stored.rule, &weight_of);
                    let written = weight(&stored.rule);
                    assert!(
                        2 * by > written && by < 2 * written,
                        "{name}: {by}, {written}"
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn it_reaches_nothing_from_a_form_that_reads_no_view() -> Result<(), Error> {
        let (forms, shapes) = forms("?ct")?;
        let none: BTreeMap<&str, &Shaped> = BTreeMap::new();
        let mut others = shapes;
        others.remove("app.card/view");
        assert_eq!(shapes_reached(&forms[0], &others), none);
        Ok(())
    }

    #[test]
    fn it_finds_a_stored_rule_by_its_definition_and_entity() -> Result<(), Error> {
        let (_, shapes) = forms("?ct")?;
        let rule = |of: &str| shapes[of].rule().expect("a rule").clone();
        let (card, list) = (rule("app.card/view"), rule("app.list/view"));
        let body = card.stored();
        let none = Value::String("no rule".into());
        for _ in 0..2 {
            let found = read(&card.this(), &body, &ReadRules::new()).map(|stored| stored.rule);
            assert_eq!(found, Some(card.this()));
            // The same definition beside another entity are no rule of its.
            assert!(read(&list.this(), &body, &ReadRules::new()).is_none());
            assert!(read(&card.this(), &none, &ReadRules::new()).is_none());
        }
        Ok(())
    }

    /// A page's rules are kept as the forms it compiles them by, which is what
    /// reading their definitions anew gives, and weigh less than compiled.
    #[test]
    fn it_keeps_a_stored_rule_as_its_form() -> Result<(), Error> {
        let (_, shapes) = forms("[:b ?ct]")?;
        for shaped in shapes.values() {
            let rule = shaped.rule().expect("a rule");
            let (entity, body) = (rule.this(), rule.stored());
            let first = read(&entity, &body, &ReadRules::new()).expect("a rule");
            let again = read(&entity, &body, &ReadRules::new()).expect("a rule");
            let of = |stored: &Stored| stored.form.as_deref().cloned();
            assert!(of(&first).is_some());
            assert_eq!(of(&first), form_of(&entity, &body));
            assert_eq!(of(&first), of(&again));
            assert_eq!(first.concludes, derives_entities(rule));
            assert!(2 * weight(&first) < weight(rule));
        }
        Ok(())
    }

    /// A rule that was read is handed on once, to its own entity and to the
    /// check that read it, and to none once that is over.
    #[test]
    fn it_hands_a_read_rule_on_once() -> Result<(), Error> {
        let (_, shapes) = forms("[:i ?ct]")?;
        let rule = |of: &str| shapes[of].rule().expect("a rule").clone();
        let (card, list) = (rule("app.card/view"), rule("app.list/view"));
        let (one, other) = (ReadRules::new(), ReadRules::new());
        assert!(read(&card.this(), &card.stored(), &one).is_some());
        assert!(read(&list.this(), &list.stored(), &other).is_some());
        assert!(take_read(&card.this()).is_none());
        one.within(|| {
            assert!(take_read(&list.this()).is_none());
            assert!(take_read(&card.this()).is_some());
            assert!(take_read(&card.this()).is_none());
        });
        other.within(|| ());
        assert!(take_read(&list.this()).is_none());
        Ok(())
    }

    /// What a form comes to is read back from its definition unless that was
    /// read already, as the rule of that entity: never for one nobody read, as
    /// a commit's is, nor for a value that is no rule.
    #[test]
    fn it_takes_only_what_it_read_for_read() -> Result<(), Error> {
        let (_, shapes) = forms("[:em ?ct]")?;
        let rule = |of: &str| shapes[of].rule().expect("a rule").clone();
        let (card, list) = (rule("app.card/view"), rule("app.list/view"));
        let body = card.stored();
        let none = Value::String("no rule".into());
        assert!(!was_read(&card.this(), &body));
        assert!(read(&card.this(), &body, &ReadRules::new()).is_some());
        assert!(was_read(&card.this(), &body));
        assert!(!was_read(&list.this(), &body));
        assert!(read(&card.this(), &none, &ReadRules::new()).is_none());
        assert!(!was_read(&card.this(), &none));
        Ok(())
    }

    /// A read of a keyed collection is compiled to a read of `<domain>/entry`,
    /// which is looked for among the shapes, though the form writes no such name.
    /// With that view kept as a shape the form is refused, so one compiled
    /// without it is not to be found.
    #[test]
    fn it_reaches_a_view_named_as_the_entries_of_a_collection() -> Result<(), Error> {
        let text = r#"
            (concept :list/name :the app.list/name :as text)
            (concept :list/card :the app.list.card :as {text entity})
            (concept :entry/view :the app.list.card/entry :as {:html any})
            (concept :list/view :the app.list/view :as {:html any})
            (view/html (?l :list/view [:section [:h1 ?n] [:ul ... {?k [:li ?t]}]])
              (?l :list/name ?n) (?l :list/card {?k ?c}) (?c :list/name ?t))
            (view/html (?l :entry/view [:p ?n]) (?l :list/name ?n))
            "#;
        let (views, mut shapes) = views(text)?;
        shapes.remove("app.list/view");
        let by: Vec<&str> = shapes_reached(&views[0], &shapes).into_keys().collect();
        assert_eq!(by, ["app.list.card/entry"]);
        Ok(())
    }
}
