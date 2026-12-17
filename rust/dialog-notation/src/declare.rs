//! What a document declares, as data another back end walks.
//!
//! [`check`](crate::check()) gives, beside what a document compiles to,
//! its declarations in the order written: each concept and command,
//! with the comment above it, its lines as written and the comment
//! above each, and the Dialog-DB descriptor a read of it compiles to.

use dialog_query::{AttributeDescriptor, ConceptDescriptor};

use crate::Error;
use crate::analyze::Analyzer;
use crate::compile::{Step, compile};
use crate::form::Kind;
use crate::syntax::{Parameters, Syntax};
use crate::written::{Segment, Span, Written};

/// One thing a document declares.
#[derive(Clone, Debug, PartialEq)]
pub enum Declaration {
    /// A concept and its defining lines.
    Concept(Concept),
    /// A claim, including one written using a macro.
    Claim(DeclaredClaim),
}

/// The original top-level form that produced a declaration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeclarationSource {
    /// Index of the form before macro expansion.
    pub index: usize,
    /// None when applied from trees: the written form is the caller's tree at `index`.
    pub span: Option<Span>,
}

impl DeclarationSource {
    pub(crate) fn new(index: usize, written: &Written) -> Self {
        Self {
            index,
            span: written.span(&[Segment::Item(index)]),
        }
    }
}

/// The claim as resolved and the attribute descriptor a read uses.
#[derive(Clone, Debug, PartialEq)]
pub struct DeclaredClaim {
    /// Its resolved name, type, cardinality, attribute and layer.
    pub claim: crate::phase::Claim,
    /// Where the author wrote this declaration.
    pub source: DeclarationSource,
    /// The comment above the written form.
    pub description: Option<String>,
    /// The descriptor Dialog-DB uses for its attribute.
    pub descriptor: AttributeDescriptor,
}

impl DeclaredClaim {
    pub(crate) fn new(
        claim: &crate::phase::Claim,
        at: usize,
        written: &Written,
    ) -> Result<Self, Error> {
        use crate::phase::{Relations, Type, core::Member, resolve};
        let value = Syntax::Variable("value".into());
        let value = match claim.value {
            Type::Keyed { .. } => Syntax::Map(vec![(Syntax::Variable("key".into()), value)]),
            _ => value,
        };
        let read = Syntax::Application(
            Box::new(Syntax::Variable("subject".into())),
            Parameters {
                items: vec![crate::phase::keyword(&claim.name), value],
                ..Default::default()
            },
        );
        let mut relations = Relations::new();
        relations.declare(claim.clone());
        let (fact, _) = resolve::fact(
            &Member::at(read, Vec::new()),
            &relations,
            resolve::Role::Read,
        )
        .map_err(|(_, error)| error)?;
        let read = crate::primitive::read(&crate::phase::compile::engine_read(&fact)?)?;
        let [field] = read.fields.as_slice() else {
            return Err(Error::Refused(format!(
                "{} must resolve to one attribute",
                claim.form
            )));
        };
        Ok(Self {
            claim: claim.clone(),
            source: DeclarationSource::new(at, written),
            description: said(written, &[Segment::Item(at)]),
            descriptor: crate::compile::descriptor(field)?,
        })
    }
}

/// A concept, as declared.
#[derive(Clone, Debug, PartialEq)]
pub struct Concept {
    /// Where the author wrote this declaration.
    pub source: DeclarationSource,
    /// Its name.
    pub name: String,
    /// What the comment right above it says.
    pub description: Option<String>,
    /// The variable its head names the entity by, for a concept.
    pub entity: Option<String>,
    /// Its head's fields, by parameter name, each with its variable.
    pub fields: Vec<(String, Syntax)>,
    /// Its lines, in the order written.
    pub lines: Vec<Line>,
    /// What a read of it compiles to: one descriptor a domain it reads.
    pub descriptors: Vec<ConceptDescriptor>,
}

/// One line of a concept: one attribute.
#[derive(Clone, Debug, PartialEq)]
pub struct Line {
    /// The attribute by its full name, as written: `xyz.todo/title`, or
    /// `xyz.example.notebook/?k` for every entry of a collection.
    pub attribute: String,
    /// What it is of: `of:`.
    pub of: Syntax,
    /// What it is: `is:`.
    pub is: Syntax,
    /// `as:`, as written: a type's label, or a variant's cases.
    pub kind: Option<Syntax>,
    /// The attribute's cardinality, `one` or `many`, as Dialog-DB reads
    /// it. A line of a concept or a command always writes
    /// `cardinality:`, so for one it is what was written. A concept
    /// written as a read of a domain, `(xyz.todo ?t text: ?x)`, says none,
    /// and is `many`, since such a read takes every claim.
    /// None only where the line does not compile.
    pub cardinality: Option<String>,
    /// `optional: true`: a read binds the field present or absent, and a
    /// write may leave it out.
    pub optional: bool,
    /// `in:`, the layer: a label's name, `channel` for `:channel`, or
    /// a variable as written, `?layer`.
    pub layer: Option<String>,
    /// The key, where the line is over a collection.
    pub key: Option<Key>,
    /// What the comment right above the line says.
    pub description: Option<String>,
    /// The parameter name the concept's head gives the line's value, `title` for
    /// `(todo ?t title: ?x)` over `(xyz.todo/title of: ?t is: ?x)`: the
    /// name a field goes by. None where the value is no head field.
    pub parameter_name: Option<String>,
    /// The attribute descriptor the line compiles to, as Dialog-DB reads
    /// it.
    pub descriptor: Option<AttributeDescriptor>,
}

/// The key of a line over a collection.
#[derive(Clone, Debug, PartialEq)]
pub struct Key {
    /// The key: a variable, or the name of one cell, `"N1"`.
    pub term: Syntax,
    /// What a key is, `by:`: `name` or `position`.
    pub by: String,
    /// The parameter name of the head field that holds the key, `key:` of
    /// `(notebook/blocks ?n key: ?k block: ?b)`: the field whose variable
    /// stands in the line's attribute name. `None` where the key is a
    /// constant of the line itself.
    pub parameter_name: Option<String>,
}

/// What the comments right above the node at `path` say.
pub(crate) fn said(written: &Written, path: &[Segment]) -> Option<String> {
    crate::written::description(written.comments(path))
}

fn keyword(node: Option<&Syntax>) -> Option<String> {
    node.and_then(Syntax::as_label).map(str::to_string)
}

/// The lines a body part says: one, for a line, or one a field, for a
/// read of a domain, as the walker writes the lines of one entity.
fn lines_of(part: &Syntax, description: Option<String>) -> Result<Vec<Line>, Error> {
    let (Some(name), Some(operand)) = (part.applies(), part.operand()) else {
        return Ok(Vec::new());
    };
    if Kind::of(name) == Kind::Attribute {
        let (of, is) = match (operand.items.as_slice(), operand.terms.get("is")) {
            ([of], Some(is)) => (of.clone(), is.clone()),
            ([of, is], None) => (of.clone(), is.clone()),
            _ => (Syntax::Blank, Syntax::Blank),
        };
        let key = keyword(operand.terms.get("by")).map(|by| {
            let field = name
                .split_once('/')
                .map(|(_, field)| field)
                .unwrap_or_default();
            Key {
                term: match field.strip_prefix('?') {
                    Some(variable) => Syntax::Variable(variable.to_string()),
                    None => Syntax::Constant(dialog_corpus::Value::String(field.to_string())),
                },
                by,
                parameter_name: None,
            }
        });
        return Ok(vec![Line {
            attribute: name.to_string(),
            of,
            is,
            kind: operand.terms.get("as").cloned(),
            cardinality: keyword(operand.terms.get("cardinality")),
            optional: matches!(
                operand.terms.get("optional"),
                Some(Syntax::Constant(dialog_corpus::Value::Boolean(true)))
            ),
            layer: operand.terms.get("in").map(|layer| {
                layer
                    .as_label()
                    .map_or_else(|| layer.to_string(), str::to_string)
            }),
            key,
            description,
            parameter_name: None,
            descriptor: None,
        }]);
    }
    // A read, `(xyz.todo ?t title: (:last (:text ?x)))`: a line a field,
    // what it is written under taken off it as the primitive forms read it.
    let of = operand.items.first().cloned().unwrap_or(Syntax::Blank);
    operand
        .terms
        .iter()
        .map(|(label, term)| {
            let wrapped = crate::primitive::wrapped(term)?;
            let cardinality = wrapped.cardinality.or(match wrapped.pick.as_deref() {
                Some("last") => Some("one".into()),
                // `all` reads every claim, and an elector chooses one of
                // several: the attribute holds many.
                Some(_) => Some("many".into()),
                None => None,
            });
            let attribute = if label.contains('/') {
                label.clone()
            } else {
                format!("{name}/{label}")
            };
            Ok(Line {
                attribute,
                of: of.clone(),
                is: wrapped.inner.clone(),
                kind: wrapped.cases.or(wrapped.kind.map(|(_, written)| written)),
                cardinality,
                optional: wrapped.optional,
                layer: wrapped.layer.as_ref().map(|layer| {
                    crate::primitive::written_layer(layer)
                        .trim_start_matches(':')
                        .to_string()
                }),
                key: wrapped.key.map(|(at, by, _)| Key {
                    term: at.clone(),
                    by,
                    parameter_name: None,
                }),
                description: description.clone(),
                parameter_name: None,
                descriptor: None,
            })
        })
        .collect()
}

/// A concept written as a fact. Resolve each relation through the declarations
/// in force, using the same attribute descriptors as a read.
fn fact_concept(
    head: &Syntax,
    body: &[Syntax],
    at: usize,
    written: &Written,
    analyzer: &Analyzer,
) -> Result<Option<Concept>, Error> {
    use crate::phase::{self, core::Member, primitive::The};
    let Some((subject, relation, payload)) = phase::fact_parts(head) else {
        return Ok(None);
    };
    let Some(name) = relation.as_label() else {
        return Ok(None);
    };
    let fields = match &payload {
        Syntax::Map(entries) => entries
            .iter()
            .filter_map(|(key, value)| {
                phase::member(key).map(|key| (key.to_owned(), value.clone()))
            })
            .collect::<Vec<_>>(),
        _ => Vec::new(),
    };
    let mut lines = Vec::new();
    for (i, form) in body.iter().enumerate() {
        let description = said(written, &[Segment::Item(at), Segment::Item(i + 1)]);
        let parts = phase::read::several(form).unwrap_or_else(|| vec![form.clone()]);
        for part in parts {
            if !phase::is_fact(&part) {
                continue;
            }
            let Some((of, _, value)) = phase::fact_parts(&part) else {
                continue;
            };
            let member = Member::at(part.clone(), Vec::new());
            let fact =
                phase::resolve::body(&member, analyzer.relations()).map_err(|(_, err)| err)?;
            let read = crate::primitive::read(&phase::compile::engine_read(&fact)?)?;
            // A read of one relation is one field; one that is not is no
            // line of this concept's metadata, and refuses nothing the
            // check accepted.
            let Some(field) = read.fields.first() else {
                continue;
            };
            // A field a read may find missing, `(option ?d)`, is the
            // variable it binds, the line `optional`: in the head
            // as in the premise.
            let bare = |term: &Syntax| phase::option(term).unwrap_or(term).clone();
            let parameter = |term: &Syntax| {
                fields
                    .iter()
                    .find(|(_, v)| bare(v) == *term && matches!(term, Syntax::Variable(_)))
                    .map(|(k, _)| k.clone())
            };
            let value = bare(&value);
            let (attribute, key) = match &fact.the {
                The::Attribute(name) => (name.clone(), None),
                The::Entry { domain, key, by } => (
                    domain.clone(),
                    Some(Key {
                        term: key.clone(),
                        by: match by {
                            crate::primitive::Keyed::Name => "name",
                            crate::primitive::Keyed::Position => "position",
                        }
                        .into(),
                        parameter_name: parameter(key),
                    }),
                ),
                The::Variable(name) => (name.clone(), None),
            };
            let descriptor = crate::compile::descriptor(field)?;
            lines.push(Line {
                attribute,
                of: of.cloned().unwrap_or(Syntax::Blank),
                parameter_name: parameter(&value),
                is: value,
                kind: field.kind.as_deref().map(phase::keyword),
                cardinality: Some(
                    match descriptor.cardinality() {
                        dialog_query::Cardinality::One => "one",
                        dialog_query::Cardinality::Many => "many",
                    }
                    .into(),
                ),
                optional: field.optional,
                layer: match &fact.layer {
                    Syntax::Blank => None,
                    layer => Some(
                        layer
                            .as_label()
                            .map(str::to_owned)
                            .unwrap_or_else(|| layer.to_string()),
                    ),
                },
                key,
                description: description.clone(),
                descriptor: Some(descriptor),
            });
        }
    }
    let mut descriptors = Vec::new();
    for claim in analyzer.relations().claims(name) {
        let declared = DeclaredClaim::new(claim, at, written)?;
        let label = declared.descriptor.name().unwrap_or("entry").to_owned();
        descriptors.push(
            ConceptDescriptor::try_from(vec![(label, declared.descriptor)])
                .map_err(|err| Error::Refused(err.to_string()))?,
        );
    }
    Ok(Some(Concept {
        source: DeclarationSource::new(at, written),
        name: name.into(),
        description: said(written, &[Segment::Item(at)]),
        entity: match subject {
            Some(Syntax::Variable(var)) => Some(var.clone()),
            _ => None,
        },
        fields,
        lines,
        descriptors,
    }))
}

/// The concept a `(concept head line…)` tree at `at` declares, with the
/// descriptors a read of it compiles to through `analyzer`.
pub(crate) fn concept(
    tree: &Syntax,
    at: usize,
    written: &Written,
    analyzer: &Analyzer,
) -> Result<Option<Concept>, Error> {
    let Some([head, body @ ..]) = tree.operand().map(|operand| operand.items.as_slice()) else {
        return Ok(None);
    };
    if crate::phase::is_fact(head) {
        return fact_concept(head, body, at, written, analyzer);
    }
    let (Some(name), Some(head_operand)) = (head.applies(), head.operand()) else {
        return Ok(None);
    };
    let name = name.to_string();
    let entity = match head_operand.items.first() {
        Some(Syntax::Variable(variable)) => Some(variable.clone()),
        _ => None,
    };
    let mut lines: Vec<Line> = Vec::new();
    for (index, part) in body.iter().enumerate() {
        let mut these = lines_of(
            part,
            said(written, &[Segment::Item(at), Segment::Item(index + 1)]),
        )?;
        // The descriptor each line compiles to: the primitive read the part
        // is, a field a line. Its cardinality is the line's, as Dialog-DB
        // reads it.
        let read = match crate::expand::line(part)? {
            Some(read) => Some(read),
            None if part.is_read() => Some(part.clone()),
            None => None,
        };
        if let Some(read) = read {
            let read = crate::primitive::read(&read)?;
            if read.fields.len() == these.len() {
                for (line, field) in these.iter_mut().zip(&read.fields) {
                    let descriptor = crate::compile::descriptor(field)?;
                    line.cardinality = Some(
                        match descriptor.cardinality() {
                            dialog_query::Cardinality::One => "one",
                            dialog_query::Cardinality::Many => "many",
                        }
                        .into(),
                    );
                    line.descriptor = Some(descriptor);
                }
            }
        }
        lines.extend(these);
    }
    // The parameter name the head gives each line's value and key: each a field of
    // the head, the key the one whose variable the line's name holds.
    let labelled = |term: &Syntax| {
        head_operand.terms.iter().find_map(|(label, field)| {
            let value = match field {
                Syntax::Map(pair) => match pair.as_slice() {
                    [(_, value)] => value,
                    _ => field,
                },
                _ => field,
            };
            // A field an elector chooses is named as the value it
            // chooses from.
            let value = crate::expand::elected(value).map_or(value, |(_, inner)| inner);
            (value == term && matches!(term, Syntax::Variable(_))).then(|| label.clone())
        })
    };
    for line in &mut lines {
        line.parameter_name = labelled(&line.is);
        if let Some(key) = &mut line.key {
            key.parameter_name = head_operand.terms.iter().find_map(|(label, field)| {
                (field == &key.term && matches!(key.term, Syntax::Variable(_)))
                    .then(|| label.clone())
            });
        }
    }
    // What a read of it compiles to: the descriptors Dialog-DB reads it
    // through.
    // The head is asked with what an elector in it chooses from: the
    // elector is the concept's pick, and a read is of the value.
    let mut asked = head.clone();
    if let Syntax::Application(_, operand) = &mut asked {
        for term in operand.terms.values_mut() {
            if let Some((_, inner)) = crate::expand::elected(term) {
                *term = inner.clone();
            }
        }
    }
    let query = Syntax::Application(
        Box::new(Syntax::Reference("select".into())),
        Parameters {
            items: vec![asked],
            ..Parameters::default()
        },
    );
    let analysis = analyzer.trial(&[query]);
    if let Some(error) = analysis
        .refusals()
        .find_map(|refused| refused.refusal.clone())
    {
        return Err(error);
    }
    let mut descriptors = Vec::new();
    for rule in &analysis.analyzed {
        for step in compile(rule)? {
            if let Step::Query(query) = step {
                descriptors.push(query.select.predicate);
            }
        }
    }
    Ok(Some(Concept {
        name,
        description: said(written, &[Segment::Item(at)]),
        source: DeclarationSource::new(at, written),
        entity,
        fields: head_operand
            .terms
            .iter()
            .map(|(label, term)| (label.clone(), term.clone()))
            .collect(),
        lines,
        descriptors,
    }))
}
