//! A select kept on a page by the view its branch holds now.
//!
//! [`Live::watch`] keeps a select by one view, the one it was checked with.
//! Views are stored and synced as every rule is, so another device may add
//! one, define it again or take it away while the page is open. A
//! [`Followed`] select watches the rules that a read of each relation it is
//! drawn by is answered by. Which they are the engine says, so one that is set
//! aside is as one taken away. When they change it is checked again, and where
//! it comes to another view the page is told to draw anew ([`Shown::Drawn`]).
//!
//! What the branch holds decides, also where the page's own program defines
//! the view: of several the one stored last is drawn, the program's own among
//! them, and none once each is retracted. The first draw waits for nothing
//! but what the check reads: a view the program knows is drawn as it knows it,
//! and the branch is looked at beside that.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::{Entity, Relation};
use dialog_repository::Subscription;
use futures_util::future::{join, try_join_all};

use super::answering::Answering;
use super::leveled::Leveled;
use super::mount::Frame;
use super::places::Places;
use super::shape;
use crate::live::{Live, LiveError, Reader, Standing};
use crate::syntax::Syntax;
use crate::{Analyzer, Checked, Diagnostic, Error, Step, check};

/// What a poll of a [`Followed`] select tells its page.
#[derive(Debug)]
pub enum Shown {
    /// Nothing changed.
    Unchanged,
    /// Rows of the view on the page changed: a frame for the
    /// [`Mount`](super::mount::Mount) made when it was drawn.
    Changed(Frame),
    /// A view to draw from nothing: the first, or another in place of what
    /// the page shows. The page makes a mount of `places` and applies `frame`
    /// to it, and whatever it showed before goes.
    Drawn {
        /// The view's markup and its chains.
        places: Box<Places>,
        /// Every row it shows.
        frame: Frame,
    },
    /// The answers, all of them, of a select no view is drawn for: none where
    /// the branch holds no view, and the values whole where it holds one the
    /// page cannot draw ([`Followed::said`]). Whatever the page showed before
    /// goes.
    Rows(Vec<Syntax>),
}

/// How the select is kept now.
enum Kept {
    /// By a view's levels, with its markup until that is told.
    View(Leveled, Option<Box<Places>>),
    /// By its answers.
    Rows(Standing),
}

/// What was polled and not told yet: kept over a poll that fails after.
enum Told {
    Frame(Frame),
    Rows(Option<Vec<Syntax>>),
}

/// The rules a read of one relation is answered by.
struct Watched {
    /// `None` for a relation no rule can say it concludes.
    feed: Option<Subscription<Answering>>,
    /// Whether it was read yet.
    read: bool,
}

/// A select kept on a page, by the view its branch holds now. Made by
/// [`Live::follow`].
pub struct Followed {
    live: Live,
    /// The page's program, with no shape of its own: the branch says which
    /// view is drawn.
    analyzer: Analyzer,
    text: String,
    kept: Kept,
    told: Told,
    /// The rule each view it is drawn by is of.
    views: BTreeMap<String, Option<Entity>>,
    watched: BTreeMap<String, Watched>,
    /// Whether the select is to be checked again.
    stale: bool,
    said: Vec<Diagnostic>,
}

impl Live {
    /// The select `text` kept on a page by the view the branch holds now
    /// ([`Followed`]): `analyzer` is the page's program, with its policy.
    /// Over a stack the rows are read through every layer, and the views are
    /// those of the primary, as [`check`] finds them: one stored in another
    /// layer is not drawn.
    /// Refused where `text` is refused, or is no single select.
    pub async fn follow<E: Reader>(
        &self,
        analyzer: &Analyzer,
        text: &str,
        env: &E,
    ) -> Result<Followed, LiveError> {
        let checked = check(analyzer, self.branch(), text, env).await?;
        let kept = kept(self, analyzer, &checked)?;
        let mut analyzer = analyzer.clone();
        analyzer.forget_shapes();
        let mut followed = Followed {
            live: self.clone(),
            analyzer,
            text: text.to_string(),
            told: Told::none(&kept),
            kept,
            views: checked.views.clone(),
            watched: BTreeMap::new(),
            stale: false,
            said: checked.diagnostics().to_vec(),
        };
        followed.watch();
        Ok(followed)
    }
}

/// The one select `checked` is, kept over `live`.
fn kept(live: &Live, analyzer: &Analyzer, checked: &Checked) -> Result<Kept, LiveError> {
    if let Some(refused) = checked.refusals().next() {
        let said = || Error::Refused(refused.message.clone());
        return Err(refused.refusal.clone().unwrap_or_else(said).into());
    }
    match checked.steps() {
        [Step::Subscribed(select)] => view(live, analyzer, select),
        [Step::Query(query)] => Ok(Kept::Rows(live.standing(&**query)?)),
        _ => {
            Err(Error::Refused("a page follows one select, and this is another text".into()).into())
        }
    }
}

fn view(live: &Live, analyzer: &Analyzer, select: &shape::Subscription) -> Result<Kept, LiveError> {
    let places = Places::shaped(&select.shaped, analyzer.policies())?;
    Ok(Kept::View(live.watch(select)?, Some(Box::new(places))))
}

impl Told {
    fn none(kept: &Kept) -> Self {
        match kept {
            Kept::View(..) => Self::Frame(Frame::new()),
            Kept::Rows(_) => Self::Rows(None),
        }
    }
}

impl Kept {
    /// Poll it, and add what it says to `told`.
    async fn poll<E: Reader>(&mut self, told: &mut Told, env: &E) -> Result<(), LiveError> {
        match self {
            Self::View(leveled, _) => {
                let frame = leveled.poll(env).await?;
                match told {
                    Told::Frame(held) => held.extend(frame),
                    Told::Rows(_) => *told = Told::Frame(frame),
                }
            }
            Self::Rows(standing) => {
                if let Some(rows) = standing.poll(env).await? {
                    *told = Told::Rows(Some(rows));
                }
            }
        }
        Ok(())
    }
}

impl Watched {
    /// Whether the rules were written to since the last read, `drawn` being
    /// the rule that is on the page. The first read is a change where it finds
    /// any rule but that one, and where the check had something to say
    /// (`warned`): what it warned of may be gone since.
    ///
    /// A delta may say nothing: a rule stored again is the last of several
    /// without being new, and may have its form for the first time.
    async fn poll<E: Reader>(
        &mut self,
        drawn: Option<&Entity>,
        warned: bool,
        env: &E,
    ) -> Result<bool, LiveError> {
        let Some(feed) = &mut self.feed else {
            return Ok(false);
        };
        let Some(delta) = feed.poll(env).await? else {
            return Ok(false);
        };
        let first = !std::mem::replace(&mut self.read, true);
        let rules: BTreeSet<Entity> = delta.asserted.into_iter().map(|rule| rule.0).collect();
        Ok(!first || warned || !rules.iter().eq(drawn))
    }
}

impl Followed {
    /// Watch the rules of each relation it is drawn by, and of no other.
    fn watch(&mut self) {
        let views = &self.views;
        self.watched
            .retain(|relation, _| views.contains_key(relation));
        for relation in views.keys() {
            if self.watched.contains_key(relation) {
                continue;
            }
            let on = relation.parse::<Relation>().ok();
            let answering = on.and_then(|relation| Answering::of(&relation).ok());
            let feed = answering.map(|answering| self.live.branch().subscribe(answering));
            let watched = Watched { feed, read: false };
            self.watched.insert(relation.clone(), watched);
        }
    }

    /// What there is to say of the select as it is kept now: that no view is
    /// drawn and why, that several are held and which is drawn, or that the
    /// select is refused by now and the page keeps what it shows.
    pub fn said(&self) -> &[Diagnostic] {
        &self.said
    }

    /// What changed since the last poll. The first tells the whole of it.
    ///
    /// A poll that fails, or that is dropped before it ends, loses nothing: the
    /// next one that does neither tells what changed since.
    pub async fn poll<E: Reader>(&mut self, env: &E) -> Result<Shown, LiveError> {
        let views = &self.views;
        let warned = !self.said.is_empty();
        let watching = self.watched.iter_mut().map(|(relation, watched)| {
            let drawn = views.get(relation).and_then(Option::as_ref);
            watched.poll(drawn, warned, env)
        });
        // What tells of a change tells it once. Stale until each has been
        // heard, so that a poll dropped before has the next one look again.
        let stale = std::mem::replace(&mut self.stale, true);
        // Side by side: a page waits for its rows alone.
        let (moved, polled) = join(
            try_join_all(watching),
            Box::pin(self.kept.poll(&mut self.told, env)),
        )
        .await;
        // Where one failed, another may have told of a change.
        self.stale = stale | moved?.contains(&true);
        polled?;
        if self.stale {
            self.look(env).await?;
        }
        Ok(self.tell())
    }

    /// Check the select again, and keep it by the view it comes to, where
    /// that is another.
    async fn look<E: Reader>(&mut self, env: &E) -> Result<(), LiveError> {
        let checking = check(&self.analyzer, self.live.branch(), &self.text, env);
        let checked = Box::pin(checking).await?;
        self.said = checked.diagnostics().to_vec();
        let drawn = matches!(checked.steps(), [Step::Subscribed(_)]);
        // A relation that has no view changes nothing of what is drawn: one
        // that a view which is not drawn reads is only to be watched.
        let of = |views: &BTreeMap<String, Option<Entity>>| {
            let drawn = views.iter().filter(|(_, rule)| rule.is_some());
            drawn
                .map(|(on, rule)| (on.clone(), rule.clone()))
                .collect::<Vec<_>>()
        };
        if of(&checked.views) != of(&self.views) || drawn != matches!(self.kept, Kept::View(..)) {
            match kept(&self.live, &self.analyzer, &checked) {
                Ok(mut kept) => {
                    let mut told = Told::none(&kept);
                    Box::pin(kept.poll(&mut told, env)).await?;
                    self.kept = kept;
                    self.told = told;
                    self.views = checked.views;
                    self.watch();
                }
                // What synced in leaves the select no sense, a macro it is
                // written by that is gone. The page goes on with what it has.
                Err(error) => self.said.push(Diagnostic::warned(
                    None,
                    Vec::new(),
                    format!("the page keeps the view it shows: {error}"),
                )),
            }
        } else if checked.views != self.views {
            self.views = checked.views;
            self.watch();
        }
        self.stale = false;
        Ok(())
    }

    fn tell(&mut self) -> Shown {
        let told = std::mem::replace(&mut self.told, Told::none(&self.kept));
        match (&mut self.kept, told) {
            (Kept::View(_, places), Told::Frame(frame)) => match places.take() {
                Some(places) => Shown::Drawn { places, frame },
                None if frame.is_empty() => Shown::Unchanged,
                None => Shown::Changed(frame),
            },
            (_, Told::Rows(Some(rows))) => Shown::Rows(rows),
            _ => Shown::Unchanged,
        }
    }
}
