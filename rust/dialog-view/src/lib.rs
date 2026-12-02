//! A view mounted by name, on the branch its element names, under one
//! element of a page: the mount element of `design/views/tonk-constructs.md`
//! (#1, #5), a prototype.
//!
//! # The gap every installed library depends on
//!
//! The views an element can name come from the embedder's [`Library`],
//! as text. The notation reads no stored view back from a branch: a
//! view's query is stored as a rule, but its markup is compiled from the
//! document text the analyzer is given, never from the branch. So a
//! library installed in a space cannot be named until this closes.
//! Closing it needs:
//! - a view's definition stored whole, its template with its query, as
//!   any rule is stored and synced;
//! - an analyzer that reads definitions from a branch, so that
//!   `(select (note/card ?e is: ?x))` resolves `note/card` from what the
//!   branch holds;
//! - each definition read under the reading replica's policies, since a
//!   synced view was checked only where it was written (open in
//!   `design/views/facets.md`).
//!
//! # What it does
//!
//! An outer view writes `[:dialog-view {:name "note/card" :entity ?n
//! :branch ?b :repo ?r}]` and gives it no children. The view is named by
//! `name`: a template reads an attribute `view` as a view nested by
//! reference, and refuses it.
//!
//! The page's element reads its attributes into [`Attributes`] and
//! connects a [`ViewElement`] over a host on itself. The element:
//! - asks `(select (<name> ?e is: ?x))` of its [`Library`];
//! - watches it on the branch its attributes name;
//! - draws each frame under itself.
//!
//! Its subtree is its own: the outer mount writes the element and its
//! attributes, never its children.
//!
//! While its name, branch or repository is absent, as an outer frame
//! leaves an attribute out when its hole has no value, it waits and
//! mounts nothing. Disconnected, it holds nothing; connected again, it
//! starts from a snapshot.
//!
//! An attribute is a row's value, never notation: a view name is
//! checked as a name and an entity parsed as an entity, and neither is
//! read as source.
//!
//! Nothing tells a page that a branch moved. A branch's level
//! subscriptions, the ones `Live` keeps, are pulled. The pushes
//! `dialog-repository` has do not reach them:
//! - `Stack::subscribe`, whose reader's `next` waits for `Stack::settle`,
//!   which a stack's dispatch runs after its writes;
//! - a stack channel's `landed`;
//! - a remote branch's `watch` of upstream heads.
//!
//! So a page refreshes ([`ViewElement::refresh`]) on its own scheduler,
//! one tick for every element on it, never a timer per element: N elements
//! cost N comparisons of two stamps a tick while their branches stand
//! still. Keeping a view on a stack instead, its subscription settled by
//! the stack, is the route to a push.
//!
//! Each connect parses and analyzes the whole library's text again
//! ([`Library`]): a cost that must go before more than a handful of
//! elements mount, by compiling a library once and asking it by name.
//!
//! Each element is a subscription of its own. That fits a view that
//! stands once on a page; a view chosen per row of a list takes the
//! union of definitions told apart by a head constant instead.

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
mod browser;
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub use browser::{connects, define, schedulers, set_tick, sleep};

use std::str::FromStr;
use std::sync::{Arc, Weak};

use dialog_corpus::{Entity, Value};
use dialog_html::{HtmlError, HtmlHost, HtmlMount};
use dialog_notation::live::{Live, LiveError, Reader, Watched};
use dialog_notation::view::mount::{Mount, MountError};
use dialog_notation::view::places::{PlaceError, Places};
use dialog_notation::view::policy::Policies;
use dialog_notation::{Analyzer, Step, compile_with, parse};
use dialog_repository::Branch;

/// What an element's attributes say, each absent where the element does
/// not have it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Attributes {
    /// The view's name, a query whose answer is markup: `note/card`,
    /// from the element's `name`.
    pub view: Option<String>,
    /// The entity it is drawn for, written as an entity: `note:1`.
    pub entity: Option<String>,
    /// The branch it is kept on.
    pub branch: Option<String>,
    /// The repository the branch is of.
    pub repo: Option<String>,
}

/// Why an element was not connected, or a frame not drawn.
#[derive(Debug, thiserror::Error)]
pub enum ElementError {
    /// The view's name is not a name.
    #[error("{0:?} is no view's name: a name is lowercase words joined by `/`, `-` or `.`")]
    Name(String),
    /// The entity is not an entity.
    #[error("{0:?} is no entity")]
    Entity(String),
    /// No branch is open by that name.
    #[error("no branch {branch} of {repo}")]
    NoBranch {
        /// The repository.
        repo: String,
        /// The branch.
        branch: String,
    },
    /// The library defines no view by that name, or refuses the ask.
    #[error("no view {view}: {why}")]
    NoView {
        /// The view's name.
        view: String,
        /// What the notation said.
        why: String,
    },
    /// The notation refused the library or the ask.
    #[error(transparent)]
    Notation(#[from] dialog_notation::Error),
    /// Where the view's chains stand could not be read from its plan.
    #[error(transparent)]
    Places(#[from] PlaceError),
    /// The view could not be kept.
    #[error(transparent)]
    Live(#[from] LiveError),
    /// A frame did not apply to the mount.
    #[error(transparent)]
    Mount(#[from] MountError),
    /// The page refused an edit.
    #[error(transparent)]
    Html(#[from] HtmlError),
}

/// The branches a page can open, by repository and name.
pub trait Branches {
    /// The branch `name` of `repo`, if the page has it.
    fn branch(&self, repo: &str, name: &str) -> Option<Branch>;
}

impl<F: Fn(&str, &str) -> Option<Branch>> Branches for F {
    fn branch(&self, repo: &str, name: &str) -> Option<Branch> {
        self(repo, name)
    }
}

/// The views an element can name: the documents that define them, and
/// the policies each display is read under.
#[derive(Clone)]
pub struct Library {
    text: String,
    policies: Policies,
}

impl Library {
    /// A library of the views `text` defines, read under `policies`.
    pub fn new(text: &str, policies: Policies) -> Result<Self, ElementError> {
        parse(text)?;
        Ok(Self {
            text: text.to_string(),
            policies,
        })
    }

    /// The ask of `view` for an entity, compiled against the library.
    fn plan(&self, view: &str) -> Result<dialog_notation::Plan, ElementError> {
        let ask = format!("{}\n(select ({view} ?e is: ?x))", self.text);
        let no_view = |why: String| ElementError::NoView {
            view: view.to_string(),
            why,
        };
        let analysis = Analyzer::new()?
            .with_policies(self.policies.clone())
            .analyze(&parse(&ask)?);
        if let Some(refused) = analysis.refusals().next() {
            let why = refused
                .refusal
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_else(|| format!("{refused:?}"));
            return Err(no_view(why));
        }
        let asked = analysis
            .analyzed
            .last()
            .ok_or_else(|| no_view("nothing asked".into()))?;
        match compile_with(asked, &self.policies)?.as_slice() {
            [Step::View(plan)] => Ok((**plan).clone()),
            _ => Err(no_view("its answer is not markup".into())),
        }
    }
}

/// A view's name: lowercase words of letters and digits, joined by `/`,
/// `-` or `.`, starting with a letter. Anything else, a space or a
/// paren among them, is refused, so a name is never read as more
/// notation than a name.
///
/// This is narrower than a name the notation takes, which may hold an
/// uppercase letter, `_`, `*` or any other character but a space, a `?`
/// and a misplaced `/`. No view of the notation's fixtures, the tonk
/// port's included, has a name this refuses.
fn name(text: &str) -> Result<&str, ElementError> {
    let worded = text.split(['/', '-', '.']).all(|word| {
        !word.is_empty()
            && word
                .chars()
                .all(|part| part.is_ascii_lowercase() || part.is_ascii_digit())
    });
    if worded && text.starts_with(|first: char| first.is_ascii_lowercase()) {
        Ok(text)
    } else {
        Err(ElementError::Name(text.to_string()))
    }
}

/// Where a branch stands: its revision and its overlay's. A refresh draws
/// when either moved.
type Stamp = (
    Option<dialog_corpus::Revision>,
    dialog_repository::EphemeralRevision,
);

fn stamp(branch: &Branch) -> Stamp {
    (branch.revision(), branch.overlay().revision())
}

/// A view kept on a branch and drawn under one element.
struct Mounted<H: HtmlHost> {
    /// The branch it is kept on, to tell whether it moved.
    branch: Branch,
    /// Where the branch stood at the last draw, `None` before the first.
    drawn: Option<Stamp>,
    watched: Watched,
    /// Dropped with this struct, and so with `watched`: what
    /// [`ViewElement::subscription`] hands a weak handle to. It is a
    /// token beside the subscription, not inside it.
    alive: Arc<()>,
    mount: Mount,
    html: HtmlMount<H>,
}

enum Held<H: HtmlHost> {
    /// A part it needs is absent: nothing is mounted.
    Waiting(H),
    /// Kept and drawn.
    Mounted(Box<Mounted<H>>),
}

/// A view mounted by name under one element, on the branch its
/// attributes name.
pub struct ViewElement<H: HtmlHost> {
    held: Held<H>,
}

impl<H: HtmlHost> ViewElement<H> {
    /// Connect an element whose attributes are `attributes` over `host`,
    /// a host on the element itself. While its view, branch or
    /// repository is absent it waits, and mounts nothing.
    pub fn connect(
        library: &Library,
        attributes: &Attributes,
        branches: &impl Branches,
        host: H,
    ) -> Result<Self, ElementError> {
        let (Some(view), Some(branch), Some(repo)) = (
            attributes.view.as_deref(),
            attributes.branch.as_deref(),
            attributes.repo.as_deref(),
        ) else {
            return Ok(Self {
                held: Held::Waiting(host),
            });
        };
        let view = name(view)?;
        let entity = attributes
            .entity
            .as_deref()
            .map(|text| {
                Entity::from_str(text)
                    .map(Value::Entity)
                    .map_err(|_| ElementError::Entity(text.to_string()))
            })
            .transpose()?;
        let branch = branches
            .branch(repo, branch)
            .ok_or_else(|| ElementError::NoBranch {
                repo: repo.to_string(),
                branch: branch.to_string(),
            })?;
        let plan = library.plan(view)?;
        let places = Places::of(&plan)?;
        let mut watched = Live::new(branch.clone()).watch(plan, entity)?;
        let mount = Mount::new(watched.chains()?.to_vec())?;
        let html = HtmlMount::new(host, places)?;
        Ok(Self {
            held: Held::Mounted(Box::new(Mounted {
                branch,
                drawn: None,
                watched,
                alive: Arc::new(()),
                mount,
                html,
            })),
        })
    }

    /// A handle on a token the element holds beside its subscription,
    /// `None` while it waits. The token is dropped with the struct that
    /// owns the subscription, so a test that it is gone after
    /// [`disconnect`](Self::disconnect) proves the element let go of
    /// what it held.
    ///
    /// It does not prove that the subscription released what it held on
    /// the branch: the token sits beside the subscription, not inside
    /// what `Live::watch` returns. A level subscription is pulled and
    /// registers nothing on the branch; what the patch path lays there is
    /// checked by the overlay's revision.
    pub fn subscription(&self) -> Option<Weak<()>> {
        match &self.held {
            Held::Waiting(_) => None,
            Held::Mounted(mounted) => Some(Arc::downgrade(&mounted.alive)),
        }
    }

    /// Whether a view is mounted: false while the element waits.
    pub fn mounted(&self) -> bool {
        matches!(self.held, Held::Mounted(_))
    }

    /// Draw what changed on the branch since the last update: the first
    /// update draws a snapshot. While the element waits it draws
    /// nothing. On an error, disconnect and connect again.
    pub async fn update<E: Reader>(&mut self, env: &E) -> Result<(), ElementError> {
        let Held::Mounted(mounted) = &mut self.held else {
            return Ok(());
        };
        let now = stamp(&mounted.branch);
        let frame = mounted.watched.frame(env).await?;
        let edits = mounted.mount.apply(frame)?;
        mounted.html.apply(&edits)?;
        mounted.drawn = Some(now);
        Ok(())
    }

    /// Draw if the branch moved since the last draw, or nothing has been
    /// drawn: whether it drew. Nothing tells a page that a branch moved,
    /// so a page calls this on a tick of its own; a tick on which the
    /// branch stood still costs a comparison.
    pub async fn refresh<E: Reader>(&mut self, env: &E) -> Result<bool, ElementError> {
        let Held::Mounted(mounted) = &self.held else {
            return Ok(false);
        };
        if mounted.drawn.as_ref() == Some(&stamp(&mounted.branch)) {
            return Ok(false);
        }
        self.update(env).await?;
        Ok(true)
    }

    /// Refresh at each tick `tick` gives, until it gives `false`: how many
    /// ticks drew. The page's scheduler is the tick, a timer or an
    /// animation frame; an error ends it, and the element is then
    /// disconnected and connected again.
    pub async fn follow<E, T, F>(&mut self, env: &E, mut tick: T) -> Result<usize, ElementError>
    where
        E: Reader,
        T: FnMut() -> F,
        F: std::future::Future<Output = bool>,
    {
        let mut drawn = 0;
        while tick().await {
            if self.refresh(env).await? {
                drawn += 1;
            }
        }
        Ok(drawn)
    }

    /// The host it draws on.
    pub fn host(&self) -> &H {
        match &self.held {
            Held::Waiting(host) => host,
            Held::Mounted(mounted) => mounted.html.host(),
        }
    }

    /// Disconnect: the subscription is dropped and the host given back.
    pub fn disconnect(self) -> H {
        match self.held {
            Held::Waiting(host) => host,
            Held::Mounted(mounted) => mounted.html.into_host(),
        }
    }
}
