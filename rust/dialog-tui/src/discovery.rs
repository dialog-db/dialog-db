//! Discover terminal views in the notation documents supplied by a host.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Value;
use dialog_notation::view::policy::Policies;
use dialog_notation::{Analyzer, Parameters, Plan, Step, Syntax, compile_with, parse};
use thiserror::Error;

use crate::policy::{TUI, Terminal};

/// A named query that supplies terminal markup.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ViewDefinition {
    /// The name to select in notation.
    pub name: String,
    /// The single declared concept read directly on the view's subject.
    /// Independent views and views with more than one such read have no
    /// inferred association and can be chosen by name.
    pub concept: Option<String>,
}

/// A discovery or terminal query selection error.
#[derive(Debug, Error)]
pub enum DiscoveryError {
    /// The source or selected query failed notation checking.
    #[error(transparent)]
    Notation(#[from] dialog_notation::Error),
    /// Nothing matched the requested concept or name.
    #[error("no terminal view matches concept {concept:?} and name {name:?}")]
    Missing {
        /// The requested concept.
        concept: Option<String>,
        /// The requested view name.
        name: Option<String>,
    },
    /// More than one name matches. Let the caller choose.
    #[error("choose a terminal view from {0:?}")]
    Ambiguous(Vec<String>),
    /// The selected query compiled without a terminal markup plan.
    #[error("{0} did not produce a terminal view plan")]
    NotView(String),
}

/// An index of discoverable terminal views and the source used to compile them.
pub struct Catalog {
    definitions: Vec<ViewDefinition>,
    source: Vec<Syntax>,
}

impl Catalog {
    /// Discover query definitions across the supplied notation documents.
    ///
    /// A candidate has a `view` clause and either `display: :tui` or a
    /// variable display. The notation compiler checks that the selection
    /// really supports the terminal display before it can be mounted.
    pub fn read(documents: &[&str]) -> Result<Self, DiscoveryError> {
        let mut source = Vec::new();
        for document in documents {
            source.extend(parse(document)?);
        }
        Ok(Self::from_syntax(source))
    }

    /// Index a snapshot of notation forms already loaded by the host.
    /// Supply the concepts, query definitions and their dependencies
    /// from the same snapshot so names compile as they were indexed.
    pub fn from_syntax(source: Vec<Syntax>) -> Self {
        let concepts: BTreeSet<&str> = source
            .iter()
            .filter(|form| form.applies() == Some("concept"))
            .filter_map(|form| form.operand()?.items.first()?.applies())
            .collect();
        let definitions = source
            .iter()
            .filter_map(|form| definition(form, &concepts))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        Self {
            definitions,
            source,
        }
    }

    /// Candidate views in deterministic order.
    pub fn views(&self) -> &[ViewDefinition] {
        &self.definitions
    }

    /// Choose the only matching query name. A missing concept or name
    /// leaves that filter open. Different definitions of one query
    /// name are resolved later by the notation compiler.
    pub fn choose(
        &self,
        concept: Option<&str>,
        name: Option<&str>,
    ) -> Result<&str, DiscoveryError> {
        let mut names: Vec<&str> = self
            .views()
            .iter()
            .filter(|entry| concept.is_none_or(|c| entry.concept.as_deref() == Some(c)))
            .filter(|entry| name.is_none_or(|name| entry.name == name))
            .map(|entry| entry.name.as_str())
            .collect();
        names.dedup();
        match names.as_slice() {
            [name] => Ok(name),
            [] => Err(DiscoveryError::Missing {
                concept: concept.map(str::to_owned),
                name: name.map(str::to_owned),
            }),
            _ => Err(DiscoveryError::Ambiguous(
                names.into_iter().map(str::to_owned).collect(),
            )),
        }
    }

    /// Compile a discovered view for an optional subject and additional
    /// query terms. The catalog supplies `is:` and `display:`. Pass any
    /// other renderer policies needed to check the surrounding document.
    pub fn plan(
        &self,
        name: &str,
        subject: Option<Value>,
        mut terms: BTreeMap<String, Syntax>,
        policies: Policies,
    ) -> Result<Plan, DiscoveryError> {
        self.choose(None, Some(name))?;
        let display = "tui:".parse().map_err(|error| {
            dialog_notation::Error::Refused(format!("invalid terminal display: {error}"))
        })?;
        terms.insert("display".into(), Syntax::Constant(Value::Entity(display)));
        terms.insert("is".into(), Syntax::Variable("terminal-view".into()));
        let ask = application(
            name,
            vec![subject.map_or(Syntax::Blank, Syntax::Constant)],
            terms,
        );
        let mut source = self.source.clone();
        source.push(application("select", vec![ask], BTreeMap::new()));
        let policies = policies.with(TUI, Terminal);
        let analysis = Analyzer::new()?
            .with_policies(policies.clone())
            .analyze(&source);
        if let Some(refusal) = analysis
            .diagnostics
            .into_iter()
            .find_map(|item| item.refusal)
        {
            return Err(refusal.into());
        }
        if let Some(selection) = analysis.analyzed.last()
            && let [Step::View(plan)] = compile_with(selection, &policies)?.as_slice()
        {
            return Ok((**plan).clone());
        }
        Err(DiscoveryError::NotView(name.to_owned()))
    }
}

fn application(name: &str, items: Vec<Syntax>, terms: BTreeMap<String, Syntax>) -> Syntax {
    Syntax::Application(
        Box::new(Syntax::Reference(name.into())),
        Parameters { items, terms },
    )
}

fn definition(form: &Syntax, concepts: &BTreeSet<&str>) -> Option<ViewDefinition> {
    if form.applies() != Some("query") {
        return None;
    }
    let (head, body) = form.operand()?.items.split_first()?;
    if !body.iter().any(|form| form.applies() == Some("view")) {
        return None;
    }
    let head_args = head.operand()?;
    match head_args.terms.get("display")? {
        Syntax::Constant(Value::String(name)) if name == TUI => {}
        Syntax::Variable(_) => {}
        label if label.as_label() == Some(TUI) => {}
        _ => return None,
    }
    let subject = head_args.items.first();
    let subject_concepts: BTreeSet<&str> = body
        .iter()
        .filter_map(|read| {
            let name = read.applies()?;
            (subject.is_some()
                && read.operand()?.items.first() == subject
                && concepts.contains(name))
            .then_some(name)
        })
        .collect();
    let concept = match subject_concepts.into_iter().collect::<Vec<_>>().as_slice() {
        [name] => Some((*name).to_owned()),
        _ => None,
    };
    Some(ViewDefinition {
        name: head.applies()?.to_owned(),
        concept,
    })
}
