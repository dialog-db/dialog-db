//! The paths that lead to a branch's pages, and the page an address opens.
//!
//! A page is a view, and a path to it is a fact of the page's name:
//!
//! ```clj
//! (:note/page :page/path* '[:notes (entity ?note)])
//! ```
//!
//! It is one flat list, and each item is what stands between two slashes. A
//! keyword is itself, and `?day` takes the one part that is there. A variable
//! with a type takes a whole value of it, slashes included: `(entity ?note)`,
//! `(text ?name)`. A text is written into the address as it is, with no slash
//! put beside it: `[?item "@" ?model]` is one part made of two. A variable takes
//! up to the first occurrence of the text after it, or to the end. `... ?rest`
//! takes the parts that are left as a list, none among them, and `(option …)` at
//! the end may be left out.

use std::collections::{BTreeMap, BTreeSet};
use std::pin::pin;

use dialog_corpus::history::{Edition, Version};
use dialog_corpus::selector::Constrained;
use dialog_corpus::{DialogCorpusError, Entity, Relation, Selector, Value};
use dialog_notation::Syntax;
use dialog_notation::live::Reader;
use dialog_repository::{Branch, StackEnv};
use futures_util::StreamExt as _;
use futures_util::future::{join, try_join_all};

use crate::RouterError;
use crate::matching::{Route, Table, Take, Term};

/// The relation that says what a rule concludes, `on:app.note/page`.
const CONCLUDES: &str = "dialog.rule/derives";
/// The relation of a concept's declaration, said of its name.
const CONCEPT: &str = "dialog.concept/value";

/// The relation of a path, said of its page's name.
const PATH: &str = "router.dialog/path";
/// The relation of the path a tab has open, `:route/at` of the document: what
/// the embedder writes [`Opened::at`] under, on the tab, in the session.
pub const AT: &str = "router.dialog/at";

/// A page a path leads to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page {
    /// Its name, `:note/page`, which its paths are said of.
    pub name: Entity,
    /// The concept of the page, by its whole name, as an entity.
    pub concept: Entity,
    /// The page is its own view, as one written with `view/route` is: its
    /// concept holds the markup, under `:html`. A page that is not is drawn by
    /// a view declared apart, which the embedder finds.
    pub view: bool,
}

/// What an address opens.
#[derive(Clone, Debug, PartialEq)]
pub struct Opened {
    /// The page.
    pub page: Page,
    /// The address in parts, as the path is written, each variable's value in
    /// its place.
    pub at: Value,
    /// What each variable took, by its name.
    pub params: Vec<(String, String)>,
}

/// The paths of a branch.
#[derive(Clone, Debug, Default)]
pub struct Paths {
    table: Table<(Page, Vec<Syntax>)>,
    unread: Vec<(Entity, Value)>,
}

/// A path as it is held, before it is ordered among the others.
struct Held {
    /// It came with a library, and gives way to the space's own.
    library: bool,
    /// Since when it has stood.
    since: Option<(Edition, [u8; 32])>,
    route: Route,
    path: Vec<Syntax>,
    page: Page,
}

/// A fact as a branch keeps it.
struct Kept {
    of: Entity,
    is: Value,
    standing: Option<(Edition, [u8; 32])>,
    /// Since when it has stood: written again, it is no newer.
    since: Option<(Edition, [u8; 32])>,
    /// The commits that wrote it.
    versions: Vec<Version>,
}

impl Paths {
    /// The paths `branch` holds. One that is no path, or whose page the
    /// branch does not define, is left out, and keeps none of the others
    /// from being read.
    ///
    /// The most literal path wins. Of two as literal the one stored later
    /// does, by the commit that stored it first, so an app that applies its
    /// document again takes no address back. Of two stored in one commit it
    /// is the one whose page's name sorts later, as of two rules.
    pub async fn of<E>(branch: &Branch, env: &E) -> Result<Paths, RouterError>
    where
        E: Reader + StackEnv,
    {
        Self::over_library(branch, |_| false, env).await
    }

    /// The paths `branch` holds, as [`Paths::of`] reads them, where a path
    /// that came with a library gives way to one as literal that the space
    /// wrote. `library` says which commits a library came in.
    pub async fn over_library<E>(
        branch: &Branch,
        library: impl Fn(&Version) -> bool,
        env: &E,
    ) -> Result<Paths, RouterError>
    where
        E: Reader + StackEnv,
    {
        let paths = kept(branch, Selector::new().the(relation(PATH)?), env).await?;
        let names: BTreeSet<&Entity> = paths.iter().map(|path| &path.of).collect();
        let pages = names.into_iter().map(async |name| {
            let page = page(branch, name, env).await?;
            Ok::<_, RouterError>((name, page))
        });
        let pages: BTreeMap<_, _> = try_join_all(pages).await?.into_iter().collect();
        let (mut held, mut unread) = (Vec::new(), Vec::new());
        for fact in &paths {
            let path = Syntax::try_from(&fact.is).ok();
            let routes = path.map(|path| routes(&path)).unwrap_or_default();
            if routes.is_empty() {
                unread.push((fact.of.clone(), fact.is.clone()));
            }
            let Some(page) = &pages[&fact.of] else {
                continue;
            };
            let library = !fact.versions.is_empty() && fact.versions.iter().all(&library);
            held.extend(routes.into_iter().map(|(route, path)| Held {
                library,
                since: fact.since,
                route,
                path,
                page: page.clone(),
            }));
        }
        // The table keeps the order given among routes as literal.
        held.sort_by(|a, b| {
            let (one, other) = (a.page.name.as_str(), b.page.name.as_str());
            a.library
                .cmp(&b.library)
                .then_with(|| b.since.cmp(&a.since))
                .then_with(|| other.cmp(one))
        });
        let held = held.into_iter();
        let table = held.map(|held| (held.route, (held.page, held.path)));
        let table = table.collect();
        Ok(Paths { table, unread })
    }

    /// What the branch holds as a path that is none, each with the page it is
    /// said of: another device wrote it, or a document without `view/route`.
    /// It opens nothing.
    pub fn unread(&self) -> &[(Entity, Value)] {
        &self.unread
    }

    /// The page `address` opens, the part of a tab's path after its space.
    pub fn open(&self, address: &str) -> Option<Opened> {
        let address = spelled(address);
        let ((page, path), took) = self.table.find(&address)?;
        let params = took
            .iter()
            .map(|(name, is)| ((*name).to_owned(), decoded(is)));
        Some(Opened {
            page: page.clone(),
            at: filled(path, &took)?.value().ok()?,
            params: params.collect(),
        })
    }
}

fn relation(name: &str) -> Result<Relation, RouterError> {
    Ok(name.parse()?)
}

/// The value `value`, a record, holds under `name`.
fn field(value: &Value, name: &str) -> Option<Value> {
    let Value::Composite(value) = value else {
        return None;
    };
    value.first(&Value::String(name.to_owned()))
}

/// What `facts` picks in `branch`.
async fn kept<E>(
    branch: &Branch,
    facts: Selector<Constrained>,
    env: &E,
) -> Result<Vec<Kept>, RouterError>
where
    E: Reader + StackEnv,
{
    let facts = branch.claims().select(facts).perform(env).await;
    let mut facts = pin!(facts.map_err(DialogCorpusError::from)?);
    let mut kept = Vec::new();
    while let Some(fact) = facts.next().await {
        let fact = fact?;
        let versions = fact.versions().cloned().collect();
        let (standing, since) = (fact.standing(), fact.first_standing());
        let fact = fact.to_owned()?;
        kept.push(Kept {
            of: fact.of,
            is: fact.is,
            standing,
            since,
            versions,
        });
    }
    Ok(kept)
}

/// The page called `name`, where `branch` declares one. A view was taken away
/// where no rule concludes it any more and no markup is stored as it, and its
/// paths stay behind. A page that is a concept with a view of its own beside it
/// may never have had a rule.
async fn page<E>(branch: &Branch, name: &Entity, env: &E) -> Result<Option<Page>, RouterError>
where
    E: Reader + StackEnv,
{
    let concepts = Selector::new().the(relation(CONCEPT)?).of(name.clone());
    let concepts = kept(branch, concepts, env).await?;
    let newest = concepts.into_iter().max_by_key(|concept| concept.standing);
    let Some(concept) = newest else {
        return Ok(None);
    };
    let Some(Value::Symbol(the)) = field(&concept.is, "the") else {
        return Ok(None);
    };
    let kind = field(&concept.is, "type").and_then(|kind| field(&kind, "record"));
    let view = kind.and_then(|kind| field(&kind, "html")).is_some();
    let (Ok(is), Ok(concluded)) = (
        format!("{the}:").parse::<Entity>(),
        format!("on:{the}").parse::<Entity>(),
    ) else {
        return Ok(None);
    };
    if view {
        let rules = Selector::new().the(relation(CONCLUDES)?);
        let rules = rules.is(Value::Entity(concluded));
        let markup = Selector::new().the(the.clone());
        let (rules, markup) = join(kept(branch, rules, env), stored(branch, markup, env)).await;
        if rules?.is_empty() && !markup {
            return Ok(None);
        }
    }
    Ok(Some(Page {
        name: name.clone(),
        concept: is,
        view,
    }))
}

/// Whether `branch` stores one of `facts`. One that can't be read, as a long
/// text that no remote holds, counts as stored: it costs its own page, which
/// says why when it is drawn, and none of the others.
async fn stored<E>(branch: &Branch, facts: Selector<Constrained>, env: &E) -> bool
where
    E: Reader + StackEnv,
{
    match branch.claims().select(facts).perform(env).await {
        Ok(facts) => pin!(facts).next().await.is_some(),
        Err(_) => true,
    }
}

/// The routes `path` says, each with the path it is: more than one where a
/// part may be left out. None where it is no path.
fn routes(path: &Syntax) -> Vec<(Route, Vec<Syntax>)> {
    let Syntax::Tuple(parts) = path else {
        return Vec::new();
    };
    let mut paths = vec![parts.clone()];
    if let Some((Syntax::Application(head, given), before)) = parts.split_last()
        && let [part] = given.items.as_slice()
        && named(head, "option")
    {
        let mut with = before.to_vec();
        with.push(part.clone());
        paths = vec![with, before.to_vec()];
    }
    // What is left may be nothing, which no text between slashes says.
    let bare = paths.iter().filter_map(|parts| {
        let at = parts.iter().position(|part| rest(part).is_some())?;
        let mut bare = parts.clone();
        bare.remove(at);
        Some((bare, parts.clone()))
    });
    let bare: Vec<_> = bare.collect();
    let whole = paths.into_iter().map(|parts| (parts.clone(), parts));
    let routes = whole
        .chain(bare)
        .map(|(parts, path)| Some((Route::new(terms(&parts)?), path)));
    routes.collect::<Option<Vec<_>>>().unwrap_or_default()
}

/// What an address has for `parts`. None where they are no path.
fn terms(parts: &[Syntax]) -> Option<Vec<Term>> {
    let mut terms = Vec::new();
    // Whether the part before this one is a text, which stands beside its
    // neighbours as it is written.
    let mut joined = false;
    for (at, part) in parts.iter().enumerate() {
        if let Syntax::Constant(Value::String(text)) = part {
            // A text of nothing would leave two variables with no place to
            // part.
            if text.is_empty() {
                return None;
            }
            if at == 0 && !text.starts_with('/') {
                literal(&mut terms, "/");
            }
            literal(&mut terms, &encoded(text));
            joined = true;
            continue;
        }
        if !joined {
            literal(&mut terms, "/");
        }
        joined = false;
        if let Some(name) = keyword(part) {
            literal(&mut terms, &encoded(name));
            continue;
        }
        let taken = variable(part)?;
        // One list of what is left: a second has no place to begin.
        if taken.given == Given::Rest && parts[at + 1..].iter().any(|part| rest(part).is_some()) {
            return None;
        }
        terms.push(Term::Take(taken.name.to_owned(), taken.take()));
    }
    if parts.is_empty() {
        literal(&mut terms, "/");
    }
    Some(terms)
}

/// A variable of a path, and what is said of what it takes.
struct Variable<'a> {
    name: &'a str,
    given: Given,
}

/// What is said of a variable where a path writes it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Given {
    /// Nothing, `?day`: one part.
    Part,
    /// `(text ?name)`: a text, slashes included.
    Text,
    /// `(entity ?note)`: an entity, whose name may hold slashes.
    Entity,
    /// `... ?rest`: the parts that are left.
    Rest,
}

impl Variable<'_> {
    fn take(&self) -> Take {
        Take {
            slashes: self.given != Given::Part,
            entity: self.given == Given::Entity,
        }
    }
}

/// The variable `part` is. None where it is none, or where what is said of it
/// is nothing a path knows.
fn variable(part: &Syntax) -> Option<Variable<'_>> {
    let (head, given) = match part {
        Syntax::Variable(name) => {
            let given = Given::Part;
            return Some(Variable { name, given });
        }
        Syntax::Application(head, given) if given.terms.is_empty() => (&**head, &*given.items),
        _ => return None,
    };
    let (Syntax::Reference(head), [Syntax::Variable(name)]) = (head, given) else {
        return None;
    };
    let given = match head.as_str() {
        "..." => Given::Rest,
        "entity" => Given::Entity,
        "text" => Given::Text,
        _ => return None,
    };
    Some(Variable { name, given })
}

/// The variable that takes the parts that are left, where `part` is one:
/// `... ?rest`.
fn rest(part: &Syntax) -> Option<&str> {
    variable(part)
        .filter(|taken| taken.given == Given::Rest)
        .map(|taken| taken.name)
}

/// The name of the keyword `part` is.
fn keyword(part: &Syntax) -> Option<&str> {
    let Syntax::Constant(Value::Entity(name)) = part else {
        return None;
    };
    let name = name.as_str().strip_suffix(':')?;
    (!name.contains(':')).then_some(name)
}

fn named(head: &Syntax, name: &str) -> bool {
    matches!(head, Syntax::Reference(head) if head == name)
}

fn literal(terms: &mut Vec<Term>, text: &str) {
    match terms.last_mut() {
        Some(Term::Text(before)) => before.push_str(text),
        _ => terms.push(Term::Text(text.to_owned())),
    }
}

/// `path` with what each variable took in its place.
fn filled(path: &[Syntax], params: &BTreeMap<&str, &str>) -> Option<Syntax> {
    let mut is = Vec::new();
    for part in path {
        let Some(taken) = variable(part) else {
            is.push(part.clone());
            continue;
        };
        let given = params.get(taken.name);
        if taken.given == Given::Rest {
            let parts = given.into_iter().flat_map(|given| given.split('/'));
            is.extend(parts.map(|one| Syntax::Constant(Value::String(decoded(one)))));
            continue;
        }
        let text = decoded(given?);
        is.push(Syntax::Constant(match taken.given {
            Given::Entity => Value::Entity(text.parse().ok()?),
            _ => Value::String(text),
        }));
    }
    Some(Syntax::Tuple(is))
}

/// `text` as a browser writes it in an address.
fn encoded(text: &str) -> String {
    use std::fmt::Write as _;

    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        match byte {
            b' ' | b'"' | b'#' | b'<' | b'>' | b'?' | b'`' | b'{' | b'}' | b'^' | b'%' => {
                let _ = write!(out, "%{byte:02X}");
            }
            0x21..=0x7e => out.push(char::from(byte)),
            _ => {
                let _ = write!(out, "%{byte:02X}");
            }
        }
    }
    out
}

/// `address` with its escapes in capitals, as [`encoded`] writes them: `%2f` is
/// `%2F`.
fn spelled(address: &str) -> String {
    let mut out = address.to_owned();
    for (at, _) in address.match_indices('%') {
        let escape = out.get_mut(at + 1..at + 3);
        let escape = escape.filter(|hex| hex.bytes().all(|digit| digit.is_ascii_hexdigit()));
        if let Some(escape) = escape {
            escape.make_ascii_uppercase();
        }
    }
    out
}

/// `text` as it was before it was put in an address, or as it is where an
/// escape in it is none.
pub fn decoded(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at] != b'%' {
            out.push(bytes[at]);
            at += 1;
            continue;
        }
        let byte = bytes
            .get(at + 1..at + 3)
            .filter(|hex| hex.iter().all(u8::is_ascii_hexdigit))
            .and_then(|hex| std::str::from_utf8(hex).ok())
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        let Some(byte) = byte else {
            return text.to_owned();
        };
        out.push(byte);
        at += 3;
    }
    String::from_utf8(out).unwrap_or_else(|_| text.to_owned())
}
