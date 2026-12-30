//! What a person made of what an earlier library wrote as data: the first
//! notebook's title, its text. A library states it again as it goes in, and
//! what a person made of it stands.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::{Cardinality, Entity, Fact, Relation, Selector, Statement, Update, Value};
use dialog_notation::live::Reader;
use dialog_notation::{Did, DocumentReport, FormReport, Point, Segment, parse_written};
use dialog_query::attribute::Attribution;
use dialog_repository::Branch;
use futures_util::{StreamExt as _, TryStreamExt as _, stream};

use crate::store::{READS, ReadError, defining, last};

/// A fact that a library states.
#[derive(Clone, Debug)]
pub(crate) struct Stated {
    pub fact: Fact,
    held: Cardinality,
    /// The layer it names, the primary's name included: what takes its place
    /// in one transaction names the same.
    layer: Option<Entity>,
}

impl Stated {
    /// Whether its place holds one value.
    pub fn is_one(&self) -> bool {
        self.held != Cardinality::Many
    }
}

impl Statement for Stated {
    fn assert(self, update: &mut impl Update) {
        let Fact { the, of, is } = self.fact;
        match self.layer {
            Some(layer) => update.associate_in(layer, the, of, is, self.held),
            None => update.associate(the, of, is, self.held),
        }
    }

    fn retract(self, _: &mut impl Update) {}
}

/// What a person has where a library states something else.
#[derive(Clone, Debug)]
pub(crate) struct Theirs {
    pub stated: Stated,
    /// Their value, or none: they took away what the library of before wrote.
    is: Option<Value>,
}

impl Statement for Theirs {
    fn assert(self, update: &mut impl Update) {
        let Stated { fact, held, layer } = self.stated;
        let Fact { the, of, is } = fact;
        // One value of a cell takes the place of the one staged before it,
        // and writes nothing where it is what stands.
        match (self.is, layer) {
            (Some(is), Some(layer)) => update.associate_in(layer, the, of, is, held),
            (Some(is), None) => update.associate(the, of, is, held),
            (None, Some(layer)) => update.dissociate_in(layer, the, of, is),
            (None, None) => update.dissociate(the, of, is),
        }
    }

    fn retract(self, _: &mut impl Update) {}
}

/// The facts that staging a document wrote, but for what defines.
pub(crate) fn stated(report: &DocumentReport) -> Vec<Stated> {
    report.forms.iter().flat_map(said_by).collect()
}

fn said_by(form: &FormReport) -> Vec<Stated> {
    let did = form.did.iter();
    let statements = did.filter_map(|did| match did {
        Did::Asserted(statement) => Some(statement),
        _ => None,
    });
    let stated = statements.flat_map(|statement| {
        let stated = |said: &Attribution| Stated {
            fact: Fact {
                the: said.the.clone(),
                of: statement.this.clone(),
                is: said.is.clone(),
            },
            held: said.cardinality,
            layer: said.layer.clone(),
        };
        statement.with.iter().map(stated)
    });
    stated.collect()
}

/// `text` without the forms that say nothing but facts of a document, and those
/// facts, where staging it wrote `report`. A write of what stands already is a
/// write all the same, and a device that has not seen it could lose by it.
pub(crate) fn parted(text: &str, report: &DocumentReport) -> Option<(String, Vec<Stated>)> {
    let mut documents = Vec::new();
    let mut spans = Vec::new();
    let (_, written) = parse_written(text).ok()?;
    for form in &report.forms {
        let asserts = |did: &Did| matches!(did, Did::Asserted(_));
        let said = said_by(form);
        if said.is_empty()
            || !form.did.iter().all(asserts)
            || !said.iter().all(|said| is_document(&said.fact))
        {
            continue;
        }
        spans.push(written.span(&[Segment::Item(form.form)])?);
        documents.extend(said);
    }
    if documents.is_empty() {
        return None;
    }
    let mut left = String::new();
    let mut at = Point::default();
    for held in text.chars() {
        if held == '\n'
            || !spans
                .iter()
                .any(|span| (span.start..span.end).contains(&at))
        {
            left.push(held);
        }
        at = match held {
            '\n' => Point {
                line: at.line + 1,
                column: 0,
            },
            _ => Point {
                column: at.column + 1,
                ..at
            },
        };
    }
    Some((left, documents))
}

/// Of what a library states, what a person has made of it on `branch`, where
/// the libraries of before wrote `before`.
///
/// A value that none of those wrote is a person's, and so is that one of
/// theirs is gone. What defines a thing is the library's all the same, and
/// so is a value that names one of `library`, its definitions of before: an
/// install that is not in the record left those.
pub(crate) async fn theirs<E: Reader>(
    branch: &Branch,
    stated: Vec<Stated>,
    before: &[Fact],
    library: &BTreeSet<String>,
    env: &E,
) -> Result<Vec<Theirs>, ReadError> {
    let wrote: BTreeSet<String> = before.iter().map(said).collect();
    let cells: BTreeSet<(String, &Entity)> = before.iter().map(cell).collect();
    let (wrote, cells) = (&wrote, &cells);
    let data = stated.into_iter().filter(|it| !defining(&it.fact));
    let of_library =
        |value: &Value| matches!(value, Value::Entity(of) if library.contains(of.as_str()));
    let of_library = &of_library;
    let read = data.map(|stated| async move {
        let fact = &stated.fact;
        let one = stated.held != Cardinality::Many;
        let standing = standing(branch, &fact.the, &fact.of, env).await?;
        // What stands in a document stays, the library's own words too.
        if is_document(fact) {
            let stands = !standing.is_empty() || cells.contains(&cell(fact));
            return Ok::<_, ReadError>(stands.then_some(Theirs { stated, is: None }));
        }
        if standing.contains(&fact.is) {
            return Ok(None);
        }
        let known = match one {
            true => cells.contains(&cell(fact)),
            false => wrote.contains(&said(fact)),
        };
        if !one || standing.is_empty() {
            return Ok(known.then_some(Theirs { stated, is: None }));
        }
        let now = last(branch, &fact.the, &fact.of, env).await?;
        let now = now.filter(|now| !wrote.contains(&said(now)) && !of_library(&now.is));
        Ok(now.map(|now| Theirs {
            stated,
            is: Some(now.is),
        }))
    });
    let read = stream::iter(read).buffered(READS);
    let read: Vec<Option<Theirs>> = read.try_collect().await?;
    Ok(read.into_iter().flatten().collect())
}

/// Of `library`, all that a library stores, the data that a person has made
/// their own on `branch`: leave these out when the library is installed again.
/// `before` is what the installs of it wrote, each that there was and not only
/// the last: what one of them left out is not in it.
///
/// A value of a person's stands, and so does that they took one away. What
/// defines a thing is never among them, nor is what still stands as it was
/// written.
///
/// Of a document ([`is_document`]) all is left out that has a value or had one,
/// an earlier install's too. So don't take one back with that install either,
/// or what nobody touched is gone.
pub async fn yielding<E: Reader>(
    branch: &Branch,
    library: &[Fact],
    before: &[Fact],
    env: &E,
) -> Result<Vec<Fact>, ReadError> {
    // A cell with several values in one text holds as many as are written.
    let mut values: BTreeMap<(String, &Entity), BTreeSet<String>> = BTreeMap::new();
    for fact in library {
        values.entry(cell(fact)).or_default().insert(said(fact));
    }
    let stated = library.iter().map(|fact| Stated {
        fact: fact.clone(),
        held: match values[&cell(fact)].len() {
            1 => Cardinality::One,
            _ => Cardinality::Many,
        },
        layer: None,
    });
    let theirs = theirs(branch, stated.collect(), before, &BTreeSet::new(), env).await?;
    Ok(theirs
        .into_iter()
        .map(|theirs| theirs.stated.fact)
        .collect())
}

/// Whether `fact` is of a document: a notebook, a table or a page of prose. A
/// library brings one of each as an example, and from there on it is a
/// person's. An install that finds one writes nothing over it, and one that is
/// taken back leaves it. All else that a library says of a thing is its own to
/// change.
pub fn is_document(fact: &Fact) -> bool {
    const DOCUMENTS: [&str; 3] = ["io.gozala.prose", "xyz.tonk.notebook", "xyz.tonk.table"];
    let the = fact.the.to_string();
    DOCUMENTS.into_iter().any(|of| {
        let rest = the.strip_prefix(of);
        rest.is_some_and(|rest| rest.starts_with(['.', '/']))
    })
}

fn cell(fact: &Fact) -> (String, &Entity) {
    (fact.the.to_string(), &fact.of)
}

fn said(fact: &Fact) -> String {
    format!("{} {} {:?}", fact.the, fact.of, fact.is)
}

async fn standing<E: Reader>(
    branch: &Branch,
    the: &Relation,
    of: &Entity,
    env: &E,
) -> Result<Vec<Value>, ReadError> {
    let facts = Selector::new().the(the.clone()).of(of.clone());
    let facts = branch.claims().select(facts).to_owned().perform(env);
    let facts: Vec<Fact> = facts.await?.try_collect().await?;
    Ok(facts.into_iter().map(|fact| fact.is).collect())
}
