//! Discover terminal views in the notation documents supplied by a host.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Value;
use dialog_notation::view::policy::Policies;
use dialog_notation::{Analyzer, Form, Parameters, Plan, Step, Syntax, compile_with, parse, read};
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
        let mut forms = Vec::new();
        let mut source = Vec::new();
        for document in documents {
            forms.extend(read(document)?);
            source.extend(parse(document)?);
        }
        let concepts: BTreeSet<&str> = forms
            .iter()
            .filter(|form| form.is("concept"))
            .filter_map(|form| form.bare().first()?.head())
            .collect();
        let definitions = forms
            .iter()
            .filter_map(|form| definition(form, &concepts))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        Ok(Self {
            definitions,
            source,
        })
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

fn definition(form: &Form, concepts: &BTreeSet<&str>) -> Option<ViewDefinition> {
    if !form.is("query") {
        return None;
    }
    let bare = form.bare();
    let (head, body) = bare.split_first()?;
    if !body.iter().any(|form| form.is("view")) {
        return None;
    }
    match head.at("display")? {
        Form::Keyword(name) | Form::Text(name) if name == TUI => {}
        Form::Variable(_) => {}
        _ => return None,
    }
    let subject = head.bare().first().copied();
    let subject_concepts: BTreeSet<&str> = body
        .iter()
        .filter_map(|read| {
            let name = read.head()?;
            (subject.is_some()
                && read.bare().first().copied() == subject
                && concepts.contains(name))
            .then_some(name)
        })
        .collect();
    let concept = match subject_concepts.into_iter().collect::<Vec<_>>().as_slice() {
        [name] => Some((*name).to_owned()),
        _ => None,
    };
    Some(ViewDefinition {
        name: head.head()?.to_owned(),
        concept,
    })
}
