//! Telling an analyzer what a branch holds: every document on it read
//! together, so that none depends on the order they are told in.

use std::borrow::Cow;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, VecDeque, btree_map};

use dialog_corpus::{Entity, Value};
use dialog_query::EvaluationError;
use dialog_query::attribute::query::all::AttributeQueryAll;
use dialog_query::rule::source::form_attr;
use dialog_query::rule::statement::{
    derives_attr, finding_attrs, induces_attr, on_attr, reads_attr, source_attr, trigger_attr,
};
use dialog_query::{InductiveRule, Relation, Term, the};
use dialog_repository::Branch;
use futures_util::future::{try_join, try_join_all, try_join3};

use crate::analyze::{Analyzer, Landing};
use crate::check::{Checked, check_landed};
use crate::claimed::SetAside;
use crate::diagnostic::{Diagnostic, Severity};
use crate::live::Reader;
use crate::names::{claims_of, relations, used};
use crate::phase::Relations;
use crate::phase::Words;
use crate::phase::claim::{Claim, INFERRED, Wanted};
use crate::phase::member;
use crate::phase::view::HTML;
use crate::rule::{self, Taken};
use crate::store::Read;
use crate::syntax::WHILE;
use crate::syntax_rules::{Document, StoredRules, documents};
use crate::written::Segment;
use crate::{Error, Meta, Parsed, Syntax, parse_document};

mod slots;

use slots::{Named as OfName, Slots, Use, Way, matched, uses};

/// What [`landed`] took in this thread since [`told_by`] was last asked, and
/// whether it tries [each meaning apart](try_apart).
#[cfg(feature = "inspect")]
#[derive(Clone, Copy, Debug, Default)]
pub struct Told {
    /// The readings made of a document.
    pub readings: usize,
    /// The meanings of a document told from one tried before.
    pub shared: usize,
    /// The names and relations looked up in the branch, as no document told
    /// claims them.
    pub looked_up: usize,
    apart: bool,
}

#[cfg(feature = "inspect")]
thread_local! {
    static TOLD: std::cell::Cell<Told> = std::cell::Cell::default();
}

/// What [`landed`] took in this thread since this was last asked.
#[cfg(feature = "inspect")]
pub fn told_by() -> Told {
    TOLD.with(|told| {
        let now = told.get();
        told.set(Told {
            apart: now.apart,
            ..Told::default()
        });
        now
    })
}

/// Whether [`landed`] is, in this thread, to try each meaning of a document
/// by reading every document again, and tell none from another: what it tells
/// so is what it has to tell otherwise.
#[cfg(feature = "inspect")]
pub fn try_apart(apart: bool) {
    TOLD.with(|told| {
        told.set(Told {
            apart,
            ..told.get()
        })
    });
}

/// Count towards [`told_by`].
fn count(readings: usize, shared: usize) {
    #[cfg(feature = "inspect")]
    TOLD.with(|told| {
        let mut now = told.get();
        now.readings += readings;
        now.shared += shared;
        told.set(now);
    });
    #[cfg(not(feature = "inspect"))]
    let _ = (readings, shared);
}

/// Count names looked up towards [`told_by`].
fn count_looked_up(names: usize) {
    #[cfg(feature = "inspect")]
    TOLD.with(|told| {
        let mut now = told.get();
        now.looked_up += names;
        told.set(now);
    });
    #[cfg(not(feature = "inspect"))]
    let _ = names;
}

/// Whether each meaning is tried apart ([`try_apart`]).
fn apart() -> bool {
    #[cfg(feature = "inspect")]
    return TOLD.get().apart;
    #[cfg(not(feature = "inspect"))]
    false
}

/// The forms of a document set aside, with what was said of each.
type Aside = BTreeMap<usize, Vec<Diagnostic>>;

/// The claims a document is read without, each by its name and what tells it
/// from another of the name.
type Hidden = BTreeSet<(String, String)>;

/// The most combinations of the claims of several names that one document is
/// read by, where no rule of the branch says which its author meant. Each
/// claim of a name is tried alone beside them, however many there are.
const READINGS: usize = 64;

/// The most claims of a name for which the rules a form may have come to are
/// guessed ([`Readings::guessed`]), and their facts asked for beside the index
/// that says which there are, so in no round more. Two or three authors claim
/// a name in earnest. A form is read about twice for each claim, which would
/// cost more than the wait where a peer claims a name without end, and the
/// facts of each rule guessed are a read: beyond this the index is waited for.
const GUESSED: usize = 8;

/// The most times one document is read anew for what the others came to.
const ANEW: usize = 4;

/// Put in force in `analyzer` what `texts`, documents `branch` holds,
/// define: what a host opening a branch again tells a new analyzer, and
/// what it tells the one it has when documents arrive with a pull. Given back
/// is each document as read, in the order of `texts`, its refusals the
/// forms set aside.
///
/// The documents may come of several replicas, each accepted where it was
/// written by an author who did not know the others, so none is refused
/// for what another defines. Of two that define one name both definitions
/// stand, and a new document that uses the name is refused where both fit
/// ([`Error::Several`]). A document reads a name it claims itself as its
/// own claim says. A form that only uses such a name is read by each claim
/// its author may have known, and the branch says which one that was: the
/// one under which the form comes to a rule the branch holds, and one held
/// for no other form given. Several forms that may each have come to the same
/// rules are read so that each of the rules is some form's. Where there is
/// none, or several, the form is set aside, reported and never guessed, and
/// the rest of its document is in force. So is a rule that concludes a name neither a
/// document given nor the branch claims, and a form that reads one. What reads a name that is
/// claimed is in force though a rule that concludes it is set aside; what reads
/// the name of a view set aside, which claims nothing else, says which form it
/// began with ([`Error::Unfounded`]). A rule the branch holds answers whether or not the
/// form it came of is set aside: what is lost is what the form defines for
/// documents to come.
///
/// A form can come to a rule the branch holds by more than one reading, where
/// several authors wrote it over definitions of their own. Any of those may
/// then be taken, with nothing reported: the rules answer as they were
/// stored, and a document to come reads the form's relation as the reading
/// taken defines it.
///
/// The body of a rule says for which attribute its author claimed each name, and
/// of which type. So of the claims of a name the one its author knew is told by
/// itself, however many others a peer wrote, of that name or of the others. A
/// form that comes to a rule whose body this release does not read is read by
/// the claims of one attribute in up to 64 combinations over its names. So is
/// one that counts what it reads, or shows it in the rows of a list: such a name
/// is read in a rule stored beside the form's own, which is not looked up.
///
/// A form in the primitive form names no claim, and is held to those of its
/// relation. Its author may have known none of them, so where the branch does not
/// hold what it comes to by all, it is read by none and by each alone too, and
/// what it comes to so is asked for beside the rest.
///
/// A name is looked for among the claims of `texts` and of `analyzer`. One that
/// neither has is looked up in the branch, as [`check_on`](crate::check_on)
/// does, for each form that defines something and that the branch says a rule
/// came of (`dialog.source/form`): so what a check accepted and `apply` stored
/// is in force though the document that claims a name is not told. A form of a
/// rule stored without that, saved in Rust or by an earlier release, needs the
/// document. Each claim found
/// is one its author may have known, as if a document told it, and a relation
/// written in the primitive form is held to its claims so too. The analyzer is
/// not told of it: a document to come reads the name where it claims it, or where
/// `check_on` looks it up. What is stored under such a name and is no claim is
/// set aside, and the documents that use the name say so
/// ([`Checked::set_aside`]). A name that some document told claims is not
/// looked up, so tell the documents that claim a name with those that use it: a
/// form whose author knew another claim of it is set aside.
///
/// Where the ways to read a form differ and are more than are tried, it is set
/// aside too, and never read as one of them. A document that claims the names
/// itself has it in force.
///
/// A view is a rule of the branch as any other. One written again has taken the
/// place of the one before, so of those two the one the branch holds is in
/// force, and the other is [`Error::Unheld`].
///
/// What a document says of a rule is not taken from its text: a rule may
/// have been uninstalled since, or uninstalled and written again. A form whose
/// rules the branch does not hold defines nothing, [`Error::Unheld`]. A
/// branch holding rules of an earlier release holds them under other
/// identities: run `Branch::upgrade_rules` before this.
///
/// A document that only writes facts or asks is never set aside: what it
/// wrote is on the branch, however its text would read now. Nor is a form for
/// what is said of it, `@key value`, which are facts too.
///
/// Of the branch it asks whether it holds the rules the documents come to,
/// and beside that what the effects among them are called, which the refusal of
/// a name in `(uninstall …)` lists: a text says a name that may be taken since. All is asked
/// for together, and so is, where a form writes a name with several claims,
/// which rules it may have come to: those that conclude what a concept does,
/// or fire on what an effect does. Those it comes to by each claim of the
/// names are asked about in the same round, where a name has few claims, so
/// where the branch holds one nothing is waited for. Else one round more asks
/// for the rules found, and what they stand on. A form not in force as first
/// read is then read by the claims they stand on, so a claim that no rule
/// stands on changes nothing, however many there are. A few rounds may follow,
/// where what is found changes how others read. Names no document claims are
/// looked up beside the first round, and so are the rules stored as come of the
/// forms that use them. Where every name is claimed none is looked up.
///
/// The documents are read together, whatever their order. It decides one
/// thing alone: where two authors each wrote a view of one relation, neither
/// knowing the other's, the branch holds both, and a page is drawn by the later
/// in `texts`.
///
/// What a word expands to is said by the rules about syntax the branch holds,
/// those `check` expands a document by, whichever documents are told: a word
/// of a document not among them is no less one. They are read in one round for
/// all the words, or a few where one comes to another, and none for documents
/// of Dialog's own words alone; the branch is asked beside them about the
/// forms that write no such word. A document's rule about syntax that
/// the branch no longer holds is refused as any other, [`Error::Unheld`], and
/// takes part only for a word the branch has no rule of now, so that the forms
/// written by it are still known by the rules they came to.
///
/// So a peer that stores a rule of a word can take out of force what forms of
/// the word defined before, though the branch still holds the rules they came
/// to, and those still answer. The form is then refused with the reason, where
/// the word refuses it or does not end, or as [`Error::Unheld`], where the
/// branch holds nothing of what it makes today. Where it makes something else
/// that is in force, and one of the documents defines a rule of the word the
/// branch holds no more by which it defined something it does not today, that
/// is warned of. It is not known, and nothing is said, where no document told
/// has the old rule, of a form that makes a fact, or a concept another form comes
/// to as well.
///
/// Documents told later are read by what is in force then, and those told
/// before are not read again: a form in force stays so where a document
/// told later claims a name it uses. To come to what a host opening the
/// branch now has, tell a new analyzer every document again.
///
/// It fails where the branch cannot be read, and `analyzer` is then as it
/// was.
///
/// ```no_run
/// # use dialog_notation::{Analyzer, landed};
/// # async fn open<E: dialog_notation::live::Reader>(
/// #     branch: &dialog_repository::Branch,
/// #     env: &E,
/// #     documents: &[&str],
/// # ) -> anyhow::Result<()> {
/// let mut analyzer = Analyzer::new()?;
/// for document in landed(&mut analyzer, branch, documents, env).await? {
///     for aside in document.refusals() {
///         println!("set aside: {}", aside.message);
///     }
/// }
/// # Ok(())
/// # }
/// ```
pub async fn landed<E: Reader>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    texts: &[&str],
    env: &E,
) -> Result<Vec<Checked>, EvaluationError> {
    let before = analyzer.clone();
    // Each conclusion of a rule is stored as a rule, so each is a form here,
    // which stands or not by itself.
    let (parsed, taken): (Vec<Parsed>, Vec<Taken>) = texts.iter().map(|text| read(text)).unzip();
    // What the forms of no author's word come to waits for no rule about
    // syntax, so the branch is asked of it beside those.
    let ahead = Ahead::of(&before, branch, texts, &parsed, env);
    let store = |error: Error| EvaluationError::Store(error.to_string());
    let made = async {
        let made = documents(&before, parsed.clone(), StoredRules::Of(branch), env).await;
        made.map_err(store)
    };
    let ((made, marked), ahead) = try_join(made, ahead).await?;
    let Ahead {
        mut told,
        mut untold,
        mut earlier,
    } = ahead;
    let own = made.len();
    let mut made: Vec<Text<'_>> = (texts.iter().zip(made))
        .map(|(text, document)| Text::of(*text, document))
        .collect();
    let (settled, says) = loop {
        // Each claim the branch holds of a name no document claims is read as
        // one more document, by an author nobody knows.
        made.truncate(own);
        made.extend(untold.texts(&made));
        let mut readings = Readings::new(&before, marked.clone(), &made);
        readings.bring(&untold.brought);
        readings.after(earlier.take().map(|earlier| earlier.beside(made.len())));
        let mut aside = vec![Aside::new(); made.len()];
        let settled = settle(&mut readings, &mut aside, &absent(&told.held), None);
        let looking = untold.look(&readings, &settled, branch, env);
        let asked = asked_first(&mut readings, &settled, branch, &mut told, true, env);
        let ((), found) = try_join(asked, looking).await?;
        if untold.take(found, &mut told) {
            let whole = vec![untold.brought.is_empty(); made.len()];
            earlier = Some(readings.earlier(whole));
            continue;
        }
        let settled = at_rest(&mut readings, &mut aside, branch, &mut told, settled, env).await?;
        // A form set aside for a rule that was taken to be absent and not asked
        // for: the branch is asked, and all are read again.
        let refused = settled.documents.iter().flat_map(Checked::refusals);
        let unheld = refused
            .filter(|said| matches!(&said.refusal, Some(Error::Unheld(..) | Error::Several(..))))
            .count();
        if !told.assumed.is_empty() && unheld > 0 {
            for rule in std::mem::take(&mut told.assumed) {
                told.held.remove(&rule);
            }
            told.asks_all = true;
            let whole = vec![untold.brought.is_empty(); made.len()];
            earlier = Some(readings.earlier(whole));
            continue;
        }
        break (settled, readings.says);
    };
    let effects = settled.documents.iter();
    let effects = effects.flat_map(|document| document.landing.effects());
    let effects = effects.filter(|rule| told.held.get(*rule) == Some(&true));
    let effects: BTreeSet<Entity> = effects.cloned().collect();
    // A claim the branch alone told is not this analyzer's to know.
    *analyzer = match made.len() == own {
        true => settled.analyzer,
        false => {
            let given: Vec<_> = texts.iter().copied().zip(&settled.landings).collect();
            knowing(&before, &given, None)
        }
    };
    let names = told.names.into_iter();
    let names = names.filter(|said| effects.contains(&said.of));
    names.for_each(|said| analyzer.call(said));
    let mut documents = settled.documents;
    for (document, forms) in documents.iter_mut().zip(&says) {
        let silent = |said: &Diagnostic| {
            said.severity() == Severity::Error
                && matches!(said.path.first(), Some(Segment::Item(at)) if forms.contains(at))
        };
        document.diagnostics.retain(|said| !silent(said));
    }
    documents.truncate(own);
    for (document, text) in documents.iter_mut().zip(&made) {
        let words = written(&text.text);
        let set_aside = untold.set_aside.iter();
        let set_aside = set_aside.filter(|aside| words.contains(&aside.name));
        document.set_aside.extend(set_aside.cloned());
    }
    let documents = documents.into_iter().zip(&made);
    let documents = documents.map(|(document, text)| text.document.told(document));
    let documents = documents.zip(taken).map(|(mut document, taken)| {
        document.of_text(taken);
        document
    });
    Ok(documents.collect())
}

/// `text` parsed, each rule among its forms as the later phases read it.
fn read(text: &str) -> (Parsed, Taken) {
    let mut parsed = parse_document(text);
    let taken = rule::take(&mut parsed);
    (parsed, taken)
}

/// What the branch said so far: facts of its rules, whatever they were asked
/// for.
#[derive(Default)]
struct Asked {
    /// Whether it holds each rule asked about.
    held: BTreeMap<Entity, bool>,
    /// What effects are called.
    names: Vec<Meta>,
    /// Those told to be held by the form they came of alone.
    by_form: BTreeSet<Entity>,
    /// Those not asked for and taken to be absent: what else a form may have
    /// come to that is told to have come to one of `by_form`.
    assumed: BTreeSet<Entity>,
    /// Whether nothing is to be taken to be absent any more.
    asks_all: bool,
}

/// What a branch claims of the names that the documents told use and none of
/// them claims.
#[derive(Default)]
struct Untold {
    /// The names and the relations looked for so far.
    asked: BTreeSet<String>,
    claims: Vec<Claim>,
    /// Those a view brings for its name.
    brought: Vec<Claim>,
    /// What is stored under those names and is no claim a document could use.
    set_aside: Vec<SetAside>,
}

/// What is found of names, and what was looked for.
struct Found {
    /// The rules stored as come of a form that uses such a name, and what they
    /// are called.
    rules: BTreeSet<Entity>,
    called: Vec<Meta>,
    asked: BTreeSet<String>,
    /// Those of them that a form uses which a rule is stored as come of.
    held: BTreeSet<String>,
    claims: Vec<Claim>,
    /// Those found under a relation, each called by it.
    of_relations: Vec<Claim>,
    set_aside: Vec<SetAside>,
}

impl Untold {
    /// Look up in `branch` what the forms of `readings` name, no document of
    /// them gives in `settled` or would, and the host has not told the analyzer.
    /// A form that only writes facts or asks is in force whatever its names
    /// mean, so its names are not looked up.
    fn look<'b, E: Reader>(
        &self,
        readings: &Readings<'_>,
        settled: &Settled,
        branch: &'b Branch,
        env: &'b E,
    ) -> impl Future<Output = Result<Found, EvaluationError>> + use<'b, E> {
        let known = readings.before.relations();
        let landings = settled.landings.iter();
        let claimed = landings.flat_map(|landing| landing.declared.claimed());
        let mut given: BTreeSet<String> = claimed.map(|name| bare(name).to_string()).collect();
        given.extend(known.in_force().map(|(name, _)| bare(name).to_string()));
        given.extend(self.asked.iter().cloned());
        let (mut names, mut of) = (BTreeSet::new(), BTreeSet::new());
        for (text, says) in readings.texts.iter().zip(&readings.says) {
            // A rule concludes a name only where it is claimed.
            let declared = text.trees.iter().filter(|tree| !is_rule(tree));
            let declared = declared.filter_map(declares);
            given.extend(declared.map(|name| bare(name).to_string()));
            let forms = text.trees.iter().enumerate();
            for (_, form) in forms.filter(|(at, _)| !says.contains(at)) {
                names.extend(used(form));
                of.extend(relations(form));
            }
        }
        names.retain(|name| !given.contains(name));
        of.retain(|the| !given.contains(the) && known.kept_under(the).is_empty());
        let mut forms: BTreeMap<Vec<u8>, BTreeSet<String>> = BTreeMap::new();
        let mut calls = BTreeSet::new();
        // Beside those that use such a name, those that wait for one of them, as
        // what nothing concludes yet refuses what reads it.
        let looks = !names.is_empty() || !of.is_empty();
        let documents = settled.documents.iter().filter(|_| looks);
        let texts = readings.texts.iter().zip(&readings.says).zip(documents);
        for ((text, says), document) in texts {
            for (at, form) in text.trees.iter().enumerate() {
                let mut uses: BTreeSet<String> = used(form);
                uses.extend(relations(form));
                uses.retain(|name| names.contains(name) || of.contains(name));
                let untold = !uses.is_empty() || document.landing.refused.contains(&at);
                if says.contains(&at) || !untold {
                    continue;
                }
                // The form of the text, which is what the rule was stored with.
                let Some(form) = text.document.form(at) else {
                    continue;
                };
                if let Some(Value::Bytes(form)) = form.source() {
                    forms.entry(form).or_default().extend(uses);
                }
                calls.extend(crate::relate::names(form));
            }
        }
        async move {
            let asked: BTreeSet<String> = names.union(&of).cloned().collect();
            count_looked_up(asked.len());
            let claims = async {
                let found = claims_of(names, of, branch, env).await;
                found.map_err(|error| EvaluationError::Store(error.to_string()))
            };
            let by = forms.keys().cloned().collect();
            let ((claims, of_relations, set_aside), (rules, called)) =
                try_join(claims, came_of(branch, by, calls, env)).await?;
            let came = rules.iter().filter_map(|(form, _)| forms.get(form));
            let held = came.flatten().cloned().collect();
            Ok(Found {
                rules: rules.into_iter().map(|(_, rule)| rule).collect(),
                called,
                asked,
                held,
                claims,
                of_relations,
                set_aside,
            })
        }
    }

    /// Take what was `found`, the rules into `told`, and say whether it is
    /// anything to read by.
    fn take(&mut self, found: Found, told: &mut Asked) -> bool {
        for rule in found.rules {
            // What the branch said of the rule itself goes before.
            if let btree_map::Entry::Vacant(held) = told.held.entry(rule.clone()) {
                held.insert(true);
                told.names
                    .extend(found.called.iter().filter(|said| said.of == rule).cloned());
                told.by_form.insert(rule);
            }
        }
        let before = self.claims.len() + self.brought.len();
        self.asked.extend(found.asked);
        self.set_aside.extend(found.set_aside);
        for claim in found.claims.into_iter().chain(found.of_relations) {
            // Read for a form with a rule that says it came of it. What another
            // came to is told by its claims in a round of its own.
            if !found.held.contains(&claim.name) && !found.held.contains(&claim.the) {
                continue;
            }
            let own = claim.the.strip_prefix(INFERRED);
            let own = own.and_then(|own| own.strip_prefix('.'));
            let claim = match own.filter(|own| own.contains('/')).map(str::to_string) {
                Some(own) => claim.called(own),
                None => claim,
            };
            let into = match claim.brought() {
                true => &mut self.brought,
                false => &mut self.claims,
            };
            // One found by its name says more than the same by its relation.
            if !into.iter().any(|known| {
                known.refers() == claim.refers()
                    && (known.name == claim.name || claim.name == claim.the)
            }) {
                into.push(claim);
            }
        }
        self.claims.len() + self.brought.len() > before
    }

    /// Each claim as a document that claims it alone. One found by its relation
    /// goes by a name that none of `texts` writes.
    fn texts<'a>(&self, texts: &[Text<'_>]) -> Vec<Text<'a>> {
        let written: BTreeSet<String> = texts.iter().flat_map(|it| written(&it.text)).collect();
        let mut nameless = (0..)
            .map(|at| format!("claim/of{at}"))
            .filter(|name| !written.contains(name));
        let claims = self.claims.iter().map(|claim| {
            let line = match claim.name == claim.the {
                true => {
                    let name = nameless.next().unwrap_or_default();
                    claim.clone().called(name).line()
                }
                false => claim.line(),
            };
            let document = Document::plain(read(&line).0);
            Text::of(line, document)
        });
        claims.collect()
    }
}

/// What the forms of no author's word came to, read before the rules about
/// syntax were found.
struct Ahead {
    told: Asked,
    untold: Untold,
    /// `None` where no form writes such a word, and nothing was read.
    earlier: Option<Earlier>,
}

impl Ahead {
    /// `texts`, read as `parsed`, without their forms of an author's word, and
    /// which of them have none. `None` where no form is of one.
    fn wordless<'t>(
        before: &Analyzer,
        texts: &[&'t str],
        parsed: &[Parsed],
    ) -> Option<(Vec<Text<'t>>, Vec<bool>)> {
        let wordless = parsed.iter().map(|one| Document::wordless(before, one));
        let wordless: Vec<Option<Document>> = wordless.collect();
        let same: Vec<bool> = wordless.iter().map(Option::is_none).collect();
        if same.iter().all(|same| *same) {
            return None;
        }
        let documents = texts.iter().zip(parsed).zip(wordless);
        let texts = documents.map(|((text, parsed), wordless)| {
            let plain = || Document::plain(parsed.clone());
            Text::of(*text, wordless.unwrap_or_else(plain))
        });
        Some((texts.collect(), same))
    }

    /// Read the forms of `texts` of no author's word, and ask the branch what is
    /// first asked of any document: of those with no other form it is asked no
    /// more.
    async fn of<E: Reader>(
        before: &Analyzer,
        branch: &Branch,
        texts: &[&str],
        parsed: &[Parsed],
        env: &E,
    ) -> Result<Ahead, EvaluationError> {
        let mut told = Asked::default();
        let mut untold = Untold::default();
        let Some((texts, same)) = Ahead::wordless(before, texts, parsed) else {
            return Ok(Ahead {
                told,
                untold,
                earlier: None,
            });
        };
        let mut readings = Readings::new(before, Vec::new(), &texts);
        let mut aside = vec![Aside::new(); texts.len()];
        let settled = settle(&mut readings, &mut aside, &BTreeSet::new(), None);
        let hinted = hinted(branch, hints(parsed, &settled), env);
        let looking = untold.look(&readings, &settled, branch, env);
        let asked = asked_first(&mut readings, &settled, branch, &mut told, true, env);
        let ((), hinted, found) = try_join3(asked, hinted, looking).await?;
        for stated in hinted {
            if told.held.insert(stated.rule, stated.held).is_none() {
                told.names.extend(stated.names);
            }
        }
        untold.take(found, &mut told);
        // What a view brings is told to every document, so one read without it
        // is read again.
        let whole = same.iter().map(|same| *same && untold.brought.is_empty());
        let earlier = Some(readings.earlier(whole.collect()));
        Ok(Ahead {
            told,
            untold,
            earlier,
        })
    }
}

/// Ask `branch` whether it holds the rules the documents of `settled` come to,
/// what is in doubt of them, and, where it is asked `first`, what they may have
/// come to: all in one round.
async fn asked_first<E: Reader>(
    readings: &mut Readings<'_>,
    settled: &Settled,
    branch: &Branch,
    told: &mut Asked,
    first: bool,
    env: &E,
) -> Result<(), EvaluationError> {
    // Beside the rules, for each form that writes a name with several
    // claims, which rules it may have come to, and then what those stand
    // on.
    let mut guessed = match first {
        true => readings.guessed(settled),
        false => BTreeSet::new(),
    };
    let mut beside = BTreeSet::new();
    if !told.asks_all {
        readings.tell_forms(&told.by_form);
        let (told_by_form, others) = readings.guesses_apart();
        guessed.retain(|rule| others.contains(rule));
        beside = told_by_form;
    }
    let doubted = readings.doubted(settled, &told.held);
    let documents = settled.documents.iter();
    let asked = ask(branch, documents, &mut told.held, &mut told.names, env);
    let asked = try_join(asked, standing(branch, doubted, env));
    let (((), standing), guessed) = try_join(asked, stated(branch, guessed, env)).await?;
    readings.standing.extend(standing);
    readings.state(guessed, &mut told.held, &mut told.names);
    for rule in beside {
        if let btree_map::Entry::Vacant(held) = told.held.entry(rule.clone()) {
            held.insert(false);
            told.assumed.insert(rule);
        }
    }
    Ok(())
}

/// The documents of `readings` read together until the branch says of each form
/// in force that it holds what it comes to, the others set aside in `aside`:
/// from `settled`, of which it was [asked first](asked_first).
async fn at_rest<E: Reader>(
    readings: &mut Readings<'_>,
    aside: &mut [Aside],
    branch: &Branch,
    told: &mut Asked,
    settled: Settled,
    env: &E,
) -> Result<Settled, EvaluationError> {
    let texts = readings.texts;
    let mut anew = vec![0; texts.len()];
    let mut from = None;
    let mut first = Some(settled);
    loop {
        let settled = match first.take() {
            Some(settled) => settled,
            None => {
                let settled = settle(readings, aside, &absent(&told.held), from.take());
                asked_first(readings, &settled, branch, told, false, env).await?;
                settled
            }
        };
        let Asked { held, names, .. } = &mut *told;
        let candidates = readings.candidates(&settled, held);
        let found = stated(branch, candidates, env).await?;
        readings.state(found, held, names);
        // Each form that is not in force as it was read may be meant
        // otherwise, and what reads one waits on it. So all are read at once,
        // by what the others come to in some reading, and the branch is
        // asked in one round for the rules of every reading.
        let amiss = readings.waiting(&settled, &anew, held);
        let ways = readings.others(&settled, amiss, held, BTreeSet::new());
        let read = ways.iter().flat_map(|(_, ways)| &ways.read);
        let read = read.map(|(_, read)| read);
        ask(branch, read, held, names, env).await?;
        let mut again = false;
        let mut tied = Vec::new();
        let relations = settled.analyzer.relations();
        for (at, ways) in ways {
            let now = readings.in_force(at, &settled.documents[at], held);
            let mut meant = readings.meant(at, ways, held, &now, relations);
            match (meant.pop(), meant.is_empty()) {
                (Some(meant), true) => {
                    anew[at] += 1;
                    meant.take(&settled.documents[at], &mut aside[at]);
                    readings.hidden[at] = Some(meant.hidden);
                    again = true;
                }
                (Some(last), false) => {
                    meant.push(last);
                    tied.push((at, meant));
                }
                (None, _) => {}
            }
        }
        // The branch holds what several readings come to. A rule may be held
        // for another form that comes to it, and says nothing of this one:
        // the one meant is that by which the documents account for all the
        // others do, and more. That is told once all else is in force.
        if again {
            tied.clear();
        }
        // Those no one reading of which accounts for all its others do.
        let mut undecided = Vec::new();
        // Each is told by what was in force before any of them is, so that
        // which is looked at first says nothing.
        let mut decided = Vec::new();
        for (at, mut meant) in tied {
            anew[at] += 1;
            let mut accounted: Vec<BTreeSet<Entity>> = Vec::new();
            // What reads the document reads it the same by most of them, so
            // each such is told from the one read before it: the rules the
            // others come to, and its own.
            let mut tries: Vec<(&Meant, BTreeSet<Entity>, BTreeSet<usize>)> = Vec::new();
            for meant in &meant {
                let like = tries.iter().find(|(tried, ..)| tried.reads_as(meant));
                if let Some((_, others, taken)) = like.filter(|_| !apart()) {
                    count(0, 1);
                    let own = accounted_by(&meant.landing, taken, held);
                    accounted.push(others.iter().cloned().chain(own).collect());
                    continue;
                }
                let mut aside = aside.to_vec();
                meant.take(&settled.documents[at], &mut aside[at]);
                let before = readings.hidden[at].replace(meant.hidden.clone());
                let gone = absent(held);
                let documents = match apart() {
                    true => {
                        let from = Some(settled.landings.clone());
                        settle(readings, &mut aside, &gone, from).documents
                    }
                    false => tried(readings, &mut aside, &gone, &settled, at),
                };
                readings.hidden[at] = before;
                ask(branch, documents.iter(), held, names, env).await?;
                let taken = readings.in_force(at, &documents[at], held);
                tries.push((meant, readings.accounted(&documents, Some(at), held), taken));
                accounted.push(readings.accounted(&documents, None, held));
            }
            let most = accounted.iter().position(|one| {
                let others = accounted.iter().filter(|other| *other != one);
                others.clone().count() + 1 == accounted.len()
                    && others.clone().all(|other| other.is_subset(one))
            });
            match most.map(|most| meant.swap_remove(most)) {
                Some(meant) => decided.push((at, meant)),
                None => undecided.push((at, meant, accounted)),
            }
        }
        for (at, meant) in decided {
            meant.take(&settled.documents[at], &mut aside[at]);
            readings.hidden[at] = Some(meant.hidden);
            again = true;
        }
        // Two forms that may each have come to either of two rules are told
        // together: one came to the one, and one to the other.
        if !again && !undecided.is_empty() {
            undecided.sort_by_key(|(at, ..)| &*texts[*at].text);
            let known = readings.accounted(&settled.documents, None, held);
            let ways: Vec<_> = undecided.iter().map(|(.., ways)| ways.clone()).collect();
            let taken = together(ways, &known);
            for ((at, mut meant, _), taken) in undecided.into_iter().zip(taken) {
                let Some(meant) = taken.map(|taken| meant.swap_remove(taken)) else {
                    continue;
                };
                meant.take(&settled.documents[at], &mut aside[at]);
                readings.hidden[at] = Some(meant.hidden);
                again = true;
            }
        }
        if again {
            // It only put more in force: what rests on the rest stands.
            from = Some(settled.landings);
            continue;
        }
        // A rule guessed and held may be of another form that comes to it.
        if readings.doubt_guesses(&settled, held) {
            from = Some(settled.landings);
            continue;
        }
        for ((document, text), aside) in settled.documents.iter().zip(texts).zip(aside.iter_mut()) {
            let set = aside.len();
            unheld(document, text, held, aside);
            again |= aside.len() > set;
        }
        if !again {
            return Ok(settled);
        }
    }
}

/// Which of its ways each of several documents is read by, where no way of one
/// accounts for all its others do: `ways` holds, for each document and each
/// way, the rules all are accounted for by, `known` those that are without.
///
/// The documents that could account for the same rules are told together. They
/// are read so that each of those rules is accounted for, and which document
/// takes which rule is then no matter: what they define together is what the
/// rules conclude. Where they are too few for the rules, one of the rules came
/// of another form or of one uninstalled since, and none is read.
fn together(mut ways: Vec<Vec<BTreeSet<Entity>>>, known: &BTreeSet<Entity>) -> Vec<Option<usize>> {
    // What every way of some document accounts for tells none apart.
    let mut known = known.clone();
    for ways in &ways {
        let mut ways = ways.iter();
        let common = ways.next().cloned().unwrap_or_default();
        known.extend(ways.fold(common, |common, way| &common & way));
    }
    for way in ways.iter_mut().flatten() {
        way.retain(|rule| !known.contains(rule));
    }
    let mut by: BTreeMap<&Entity, Vec<(usize, usize)>> = BTreeMap::new();
    for (at, ways) in ways.iter().enumerate() {
        for (way, rules) in ways.iter().enumerate() {
            for rule in rules {
                by.entry(rule).or_default().push((at, way));
            }
        }
    }
    let mut taken: Vec<Option<usize>> = vec![None; ways.len()];
    let mut held: BTreeMap<&Entity, usize> = BTreeMap::new();
    let mut seen: BTreeSet<&Entity> = BTreeSet::new();
    for rule in by.keys() {
        if seen.contains(rule) {
            continue;
        }
        // The rules and the documents that hang together with this one.
        let mut rules = BTreeSet::from([*rule]);
        let mut group = BTreeSet::new();
        let mut reached = vec![*rule];
        while let Some(rule) = reached.pop() {
            for (at, _) in &by[rule] {
                if group.insert(*at) {
                    let more = ways[*at].iter().flatten();
                    reached.extend(more.filter(|rule| rules.insert(*rule)));
                }
            }
        }
        seen.extend(&rules);
        for rule in &rules {
            cover(rule, &ways, &by, &mut taken, &mut held);
        }
        let of = |at: &usize| taken[*at].map(|way| &ways[*at][way]);
        let covered: BTreeSet<&Entity> = group.iter().filter_map(of).flatten().collect();
        let all = covered.is_superset(&rules);
        for at in group {
            // One whose rules the others account for may be read either way.
            taken[at] = all.then(|| taken[at].unwrap_or(0));
        }
    }
    taken
}

/// Have a document of `ways` account for `rule`, by `by`, those that may, and
/// count it in `held`, how many account for each: one read for another rule is
/// read for this one where a further document can account for that.
fn cover<'a>(
    rule: &'a Entity,
    ways: &'a [Vec<BTreeSet<Entity>>],
    by: &BTreeMap<&'a Entity, Vec<(usize, usize)>>,
    taken: &mut [Option<usize>],
    held: &mut BTreeMap<&'a Entity, usize>,
) {
    if held.get(rule).is_some_and(|held| *held > 0) {
        return;
    }
    // The documents reached, each with the way it is to be read by and the
    // document that would then be free to do what it does now.
    let mut reached: BTreeMap<usize, (usize, Option<usize>)> = BTreeMap::new();
    let mut next = VecDeque::from([(rule, None)]);
    while let Some((rule, freed)) = next.pop_front() {
        for (at, way) in &by[rule] {
            if reached.contains_key(at) {
                continue;
            }
            reached.insert(*at, (*way, freed));
            // What only this document accounts for, once read otherwise.
            let now = taken[*at].map(|now| &ways[*at][now]);
            let lost = now.into_iter().flatten();
            let mut lost =
                lost.filter(|rule| held.get(rule) == Some(&1) && !ways[*at][*way].contains(*rule));
            match (lost.next(), lost.next()) {
                (None, _) => {
                    let mut last = Some(*at);
                    while let Some(at) = last {
                        let (way, freed) = reached[&at];
                        for rule in taken[at].iter().flat_map(|now| &ways[at][*now]) {
                            held.entry(rule).and_modify(|held| *held -= 1);
                        }
                        for rule in &ways[at][way] {
                            *held.entry(rule).or_default() += 1;
                        }
                        taken[at] = Some(way);
                        last = freed;
                    }
                    return;
                }
                (Some(lost), None) => next.push_back((lost, Some(*at))),
                // Two others would have to be read for it: not tried, and
                // where no other document does, the group is left aside.
                (Some(_), Some(_)) => {}
            }
        }
    }
}

/// The ways to read a document otherwise.
struct Ways {
    /// Each by the claims it is read without.
    read: Vec<(Hidden, Checked)>,
    /// The forms that may be read in a way that is not among them.
    more: BTreeSet<usize>,
}

/// A way to read a document that its author may have meant.
struct Meant {
    hidden: Hidden,
    /// Its forms that are then in force.
    taken: BTreeSet<usize>,
    /// Those that would be, and come to something else by another way as
    /// good. They keep no rule the branch could tell the ways apart by.
    unsure: BTreeSet<usize>,
    /// What it gives.
    landing: Landing,
}

impl Meant {
    /// Whether the documents that read this one read the same by `other`.
    fn reads_as(&self, other: &Meant) -> bool {
        self.taken == other.taken
            && self.unsure == other.unsure
            && self.landing.reads_as(&other.landing)
    }

    /// Leave in `aside`, of the document so far read as `document`, no form
    /// this puts in force, and each it is not sure of, with what was said.
    fn take(&self, document: &Checked, aside: &mut Aside) {
        aside.retain(|form, _| !self.taken.contains(form));
        for form in &self.unsure {
            let said = document.refusals();
            let said = said.filter(|said| said.path.first() == Some(&Segment::Item(*form)));
            let said: Vec<Diagnostic> = said.cloned().collect();
            aside.entry(*form).or_insert(said);
        }
    }
}

/// What the branch is asked for the rules of.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Under {
    /// Those indexed under an attribute they read or write.
    Attribute(String),
    /// The effects that fire on an attribute.
    Trigger(String),
}

/// What a form is told by: the relation a concept concludes, or an effect
/// fires on.
struct Head {
    name: String,
    /// Whether an effect fires on it.
    fires: bool,
    /// Whether its value is one value rather than the entries of a
    /// collection.
    whole: bool,
}

/// The rules of `held` the branch does not hold.
fn absent(held: &BTreeMap<Entity, bool>) -> BTreeSet<Entity> {
    held.iter()
        .filter(|(_, held)| !**held)
        .map(|(rule, _)| rule.clone())
        .collect()
}

/// Ask `branch` whether it holds each rule `documents` come to that `held`
/// does not say, and beside that, so in no round more, what those that are
/// effects are called.
async fn ask<'a, E: Reader>(
    branch: &Branch,
    documents: impl Iterator<Item = &'a Checked>,
    held: &mut BTreeMap<Entity, bool>,
    names: &mut Vec<Meta>,
    env: &E,
) -> Result<(), EvaluationError> {
    let (mut rules, mut effects) = (BTreeSet::new(), BTreeSet::new());
    for document in documents {
        let kept = document.landing.kept().map(|(_, rule)| rule);
        rules.extend(kept.filter(|rule| !held.contains_key(*rule)).cloned());
        effects.extend(document.landing.effects().cloned());
    }
    effects.retain(|effect| rules.contains(effect));
    let rules = rules
        .into_iter()
        .map(|rule| (effects.contains(&rule), rule));
    let asked = try_join(
        holding(branch, rules.collect(), env),
        called(branch, effects, env),
    );
    let (rules, called) = asked.await?;
    held.extend(rules);
    names.extend(called);
    Ok(())
}

/// Whether `branch` holds each of `rules`, all asked for together, each given
/// with whether it is an effect. What is
/// asked for is all it says of the rule: the body of one uninstalled stays, and
/// the facts beside it are what tells that it is held.
async fn holding<E: Reader>(
    branch: &Branch,
    rules: Vec<(bool, Entity)>,
    env: &E,
) -> Result<Vec<(Entity, bool)>, EvaluationError> {
    try_join_all(rules.into_iter().map(|(effect, rule)| async move {
        let facts = AttributeQueryAll::new(
            Term::var("the"),
            Term::from(rule.clone()),
            Term::var("is"),
            Term::var("cause"),
        );
        let found = branch.read(facts, &[], env).await?;
        let held = holds(effect, found.rows.iter().map(|fact| &fact.the));
        Ok((rule, held))
    }))
    .await
}

/// Whether a rule of which these facts are stored is held: its body, and one
/// that finds a rule of its kind, an `effect` or not. One without the latter is
/// uninstalled, whatever else a peer wrote beside its body.
fn holds<'a>(effect: bool, facts: impl Iterator<Item = &'a Relation>) -> bool {
    let (source, on) = (source_attr(), on_attr());
    let (mut body, mut found) = (false, false);
    for the in facts {
        body |= *the == Relation::from(source.clone());
        found |= finding_attrs()
            .into_iter()
            .filter(|finding| (*finding == on) == effect)
            .any(|finding| *the == Relation::from(finding));
    }
    body && found
}

/// The rules of `branch` stored as come of one of `forms`, each with that form,
/// and what is called one of `calls`, all asked for together.
async fn came_of<E: Reader>(
    branch: &Branch,
    forms: BTreeSet<Vec<u8>>,
    calls: BTreeSet<Entity>,
    env: &E,
) -> Result<(Vec<(Vec<u8>, Entity)>, Vec<Meta>), EvaluationError> {
    let under = |the: Relation, is: Value| async move {
        let facts = AttributeQueryAll::new(
            Term::from(the),
            Term::var("of"),
            Term::Constant(is),
            Term::var("cause"),
        );
        Ok::<_, EvaluationError>(branch.read(facts, &[], env).await?.rows)
    };
    let form = Relation::from(form_attr());
    let forms = forms.into_iter().map(Value::Bytes);
    let forms = try_join_all(forms.map(|is| under(form.clone(), is)));
    let calls = calls.into_iter().map(Value::Entity);
    let calls = try_join_all(calls.map(|is| under(the!("dialog.meta/name"), is)));
    let (rules, called) = try_join(forms, calls).await?;
    let rules = rules.into_iter().flatten().filter_map(|fact| {
        let Value::Bytes(form) = &fact.is else {
            return None;
        };
        Some((form.clone(), fact.of.clone()))
    });
    let called = called.into_iter().flatten().map(|fact| Meta {
        the: fact.the.clone().into(),
        of: fact.of.clone(),
        is: fact.is.clone(),
    });
    Ok((rules.collect(), called.collect()))
}

/// The rules of `branch` under each of `asked`, all asked for together.
async fn standing<E: Reader>(
    branch: &Branch,
    asked: BTreeSet<Under>,
    env: &E,
) -> Result<Vec<(Under, BTreeSet<Entity>)>, EvaluationError> {
    try_join_all(asked.into_iter().map(|under| async move {
        let (value, indexes) = match &under {
            Under::Attribute(attribute) => (
                format!("on:{attribute}").parse().ok().map(Value::Entity),
                vec![reads_attr(), derives_attr(), on_attr(), induces_attr()],
            ),
            Under::Trigger(attribute) => (
                attribute.parse().ok().map(Value::Symbol),
                vec![trigger_attr()],
            ),
        };
        let Some(value) = value else {
            return Ok((under, BTreeSet::new()));
        };
        let named = AttributeQueryAll::new(
            Term::var("the"),
            Term::var("of"),
            Term::Constant(value),
            Term::var("cause"),
        );
        let found = branch.read(named, &[], env).await?;
        let indexes: Vec<Relation> = indexes.into_iter().map(Relation::from).collect();
        let rules = found.rows.into_iter();
        let rules = rules.filter(|claim| indexes.contains(&claim.the));
        Ok((under, rules.map(|claim| claim.of.clone()).collect()))
    }))
    .await
}

/// What a branch says of a rule.
struct Stated {
    rule: Entity,
    held: bool,
    /// The attributes it is indexed under.
    on: BTreeSet<String>,
    /// What is stored as its body, by a peer too.
    bodies: Vec<Value>,
    /// What it is called.
    names: Vec<Meta>,
}

/// What `branch` says of each of `rules`, all asked for together: these are
/// facts of the rule itself, so they lie beside its body.
async fn stated<E: Reader>(
    branch: &Branch,
    rules: BTreeSet<Entity>,
    env: &E,
) -> Result<Vec<Stated>, EvaluationError> {
    try_join_all(rules.into_iter().map(|rule| async move {
        let facts = AttributeQueryAll::new(
            Term::var("the"),
            Term::from(rule.clone()),
            Term::var("is"),
            Term::var("cause"),
        );
        let facts = branch.read(facts, &[], env).await?.rows;
        let source = Relation::from(source_attr());
        let named = the!("dialog.meta/name");
        let on = facts.iter().filter_map(|fact| match &fact.is {
            Value::Entity(on) => on.to_string().strip_prefix("on:").map(str::to_string),
            _ => None,
        });
        let bodies = facts.iter().filter(|fact| fact.the == source);
        let bodies: Vec<Value> = bodies.map(|fact| fact.is.clone()).collect();
        let effect = bodies.iter().any(|body| match body {
            Value::Bytes(body) => {
                InductiveRule::decode(body).is_ok_and(|body| body.stored_as(&rule))
            }
            _ => false,
        });
        Ok(Stated {
            held: holds(effect, facts.iter().map(|fact| &fact.the)),
            on: on.collect(),
            bodies,
            names: facts
                .iter()
                .filter(|fact| fact.the == named)
                .map(|fact| Meta {
                    the: fact.the.clone().into(),
                    of: fact.of.clone(),
                    is: fact.is.clone(),
                })
                .collect(),
            rule,
        })
    }))
    .await
}

/// The attributes a form of an author's word may conclude or fire on, before
/// it is known what the word makes of it: those of each name such a form of
/// `parsed` writes, by the claims of `settled`. None of a name with more claims
/// than [`GUESSED`].
fn hints(parsed: &[Parsed], settled: &Settled) -> BTreeSet<String> {
    let relations = settled.analyzer.relations();
    let kept: BTreeSet<&str> = settled.analyzer.words().builtins().collect();
    let trees = parsed.iter().flat_map(|parsed| &parsed.trees);
    let trees = trees.filter(|tree| !Document::expands_ahead(&kept, tree));
    let words: BTreeSet<String> = trees.flat_map(|tree| written(&tree.to_string())).collect();
    let mut unclaimed: BTreeSet<&String> = words.iter().filter(|it| it.contains('/')).collect();
    let mut hints = BTreeSet::new();
    for (name, claims) in relations.in_force() {
        let name = bare(name);
        if words.contains(name) {
            unclaimed.remove(&name.to_string());
            if claims.len() <= GUESSED {
                hints.extend(claims.iter().flat_map(|claim| claim.indexed(&words)));
            }
        }
    }
    hints.extend(unclaimed.iter().map(|name| format!("{INFERRED}.{name}")));
    hints
}

/// What `branch` says of the rules that conclude each of `attributes` or fire
/// on it: asked beside the rules about syntax, which too are found by an index
/// first. So what a word makes of a form is mostly answered for once it is
/// known, and is asked for then where it is not. None of an attribute with more
/// such rules than [`GUESSED`]. Where the rules of the branch are few, all it
/// says of them is fetched beside, and what is asked for then waits for
/// nothing.
async fn hinted<E: Reader>(
    branch: &Branch,
    attributes: BTreeSet<String>,
    env: &E,
) -> Result<Vec<Stated>, EvaluationError> {
    if attributes.is_empty() {
        return Ok(Vec::new());
    }
    let found = try_join_all(attributes.iter().map(|attribute| async move {
        let concluded = format!("on:{attribute}").parse().ok().map(Value::Entity);
        let trigger = attribute.parse().ok().map(Value::Symbol);
        let under = [(derives_attr(), concluded), (trigger_attr(), trigger)];
        let under = under.into_iter().filter_map(|(the, is)| Some((the, is?)));
        let found = try_join_all(under.map(|(the, is)| async move {
            let named = AttributeQueryAll::new(
                Term::from(Relation::from(the)),
                Term::var("of"),
                Term::Constant(is),
                Term::var("cause"),
            );
            branch.read(named, &[], env).await
        }));
        let rows = found.await?.into_iter().flat_map(|found| found.rows);
        let rules: BTreeSet<Entity> = rows.map(|claim| claim.of.clone()).collect();
        Ok::<_, EvaluationError>(rules)
    }));
    let found = branch.beside_rules(found, env).await?.into_iter();
    let rules = found.filter(|rules| rules.len() <= GUESSED).flatten();
    stated(branch, rules.collect(), env).await
}

/// What `branch` says that each of `effects` is called, all asked for
/// together: a name written where an entity stands is refused with the effects
/// that go by it.
async fn called<E: Reader>(
    branch: &Branch,
    effects: BTreeSet<Entity>,
    env: &E,
) -> Result<Vec<Meta>, EvaluationError> {
    let names = try_join_all(effects.into_iter().map(|effect| async move {
        let names = AttributeQueryAll::new(
            Term::from(the!("dialog.meta/name")),
            Term::from(effect),
            Term::var("is"),
            Term::var("cause"),
        );
        branch.read(names, &[], env).await
    }))
    .await?;
    let names = names.into_iter().flat_map(|read| read.rows);
    Ok(names
        .map(|claim| Meta {
            the: claim.the.clone().into(),
            of: claim.of.clone(),
            is: claim.is.clone(),
        })
        .collect())
}

/// Set aside each form of `document`, read of `text`, that comes to rules
/// none of which is `held`.
fn unheld(document: &Checked, text: &Text<'_>, held: &BTreeMap<Entity, bool>, aside: &mut Aside) {
    let mut forms: BTreeMap<usize, Vec<&Entity>> = BTreeMap::new();
    for (at, rule) in document.landing.kept() {
        forms.entry(at).or_default().push(rule);
    }
    for (at, rules) in forms {
        if rules.iter().any(|rule| held.get(rule) != Some(&false)) {
            continue;
        }
        let path = vec![Segment::Item(at)];
        let form = text.document.form(at).cloned();
        let error = Error::Unheld(
            form.as_ref().map(ToString::to_string).unwrap_or_default(),
            rules.iter().map(ToString::to_string).collect(),
        );
        let mut diagnostic = Diagnostic::refused(form, path, error);
        diagnostic.span = diagnostic.place(&document.written);
        aside.insert(at, vec![diagnostic]);
    }
}

/// Documents read together, come to rest.
struct Settled {
    /// What was in force before with what they define.
    analyzer: Analyzer,
    /// Each as last read.
    documents: Vec<Checked>,
    /// What each gives.
    landings: Vec<Landing>,
    /// The most rounds it took with one set of forms set aside.
    #[cfg_attr(not(test), allow(dead_code))]
    rounds: usize,
}

/// Read the documents of `readings` together, their rules `gone` held by no
/// branch, and set aside in `aside` each form that clashes with what the
/// others define.
///
/// The claims the documents write are in force from the start: they rest on
/// nothing, and a concept read before the claim written for it is known
/// would declare one of its own for a round, which a form beside the claim
/// would be refused for and set aside.
///
/// It goes in rounds. Each reads every document, form by form, by what all
/// the others defined in the round before, and none sees another of its own
/// round, so the order they are given in tells nothing. A form that reads
/// what is not in force yet is read again the next round. One in force that
/// is then refused clashes with what came into force since: it is set aside
/// for good, and the rounds start again without it, so that nothing rests
/// on what it defined. Were it read again, two forms could take turns at
/// being in force for ever.
///
/// Once a round puts no new form in force the next finds the same, as a
/// form is typed by its own text and written claims and by no definition it
/// reads. Should some go on changing all the same, they are set aside and
/// said ([`unsettled`]), so that no document a peer wrote keeps a branch
/// from opening.
///
/// So the rounds end. Each puts one more form in force, or changes one more
/// form, or is one of the few that go beyond; and each start sets one more
/// form aside.
///
/// The first start goes on from the landings `from`, where they are given.
fn settle(
    readings: &mut Readings<'_>,
    aside: &mut [Aside],
    gone: &BTreeSet<Entity>,
    from: Option<Vec<Landing>>,
) -> Settled {
    let (before, texts) = (readings.before, readings.texts);
    let from = from.map(From::Landings);
    let (mut documents, landings, rounds) = rest(readings, aside, gone, from);
    let known = texts.iter().map(|text| &*text.text);
    let known: Vec<_> = known.zip(&landings).collect();
    let analyzer = knowing(before, &known, None);
    // A document was read by those it names alone; what reads a command it
    // sends may be of any.
    for document in &mut documents {
        document.diagnostics.retain(|said| {
            said.unread
                .as_ref()
                .is_none_or(|command| !analyzer.reads_command(command))
        });
    }
    founded(&mut documents, texts);
    Settled {
        analyzer,
        documents,
        landings,
        rounds,
    }
}

/// What the documents of `settled` come to where the one at `at` is read
/// otherwise than it was, its forms set aside as `aside` says of all: the
/// rules are those reading every one again comes to, but what is said of the
/// documents may be what was said before.
fn tried(
    readings: &mut Readings<'_>,
    aside: &mut [Aside],
    gone: &BTreeSet<Entity>,
    settled: &Settled,
    at: usize,
) -> Vec<Checked> {
    rest(readings, aside, gone, Some(From::Otherwise(settled, at))).0
}

/// What documents are read together from.
enum From<'a> {
    /// What each gives.
    Landings(Vec<Landing>),
    /// Documents that came to rest, one of which is read otherwise now.
    Otherwise(&'a Settled, usize),
}

/// The rounds of [`settle`]: each document as last read, what each gives, and
/// the most rounds it took.
fn rest(
    readings: &mut Readings<'_>,
    aside: &mut [Aside],
    gone: &BTreeSet<Entity>,
    mut from: Option<From<'_>>,
) -> (Vec<Checked>, Vec<Landing>, usize) {
    let texts = readings.texts;
    let mut most = 0;
    loop {
        // Those to read in the next round: every one in the first, and then
        // those that read what one gave otherwise in the last.
        let every: BTreeSet<usize> = (0..texts.len()).collect();
        let (landings, mut documents, mut next, trying) = match from.take() {
            Some(From::Landings(landings)) => (landings, Vec::new(), every, false),
            Some(From::Otherwise(settled, at)) => (
                settled.landings.clone(),
                settled.documents.clone(),
                BTreeSet::from([at]),
                true,
            ),
            None => (readings.claims(aside), Vec::new(), every, false),
        };
        // The names given otherwise than where it was tried from.
        let mut differing: BTreeSet<String> = BTreeSet::new();
        let mut given = readings.given(landings);
        let mut rounds = 0;
        // The rounds since one put a form in force, and the forms that
        // changed in them.
        let mut quiet = 0;
        let mut changed: BTreeSet<(usize, usize)> = BTreeSet::new();
        let settled = loop {
            rounds += 1;
            most = most.max(rounds);
            let read = readings.round(&next, &given, aside);
            let mut clashed = false;
            for (at, document) in &read {
                clashed |= clashing(document, &given.landings[*at], &mut aside[*at]);
            }
            let mut otherwise: Vec<(usize, Landing)> = Vec::new();
            for (at, document) in read {
                let landing = document.landing.clone().without(gone);
                if landing != given.landings[at] {
                    otherwise.push((at, landing));
                }
                match documents.get_mut(at) {
                    Some(known) => *known = document,
                    // The first round reads them all, in order.
                    None => documents.push(document),
                }
            }
            if clashed {
                break None;
            }
            if otherwise.is_empty() {
                break Some(documents);
            }
            let taken = |landing: &Landing| landing.forms - landing.refused.len();
            let mut pairs = otherwise.iter();
            if pairs.any(|(at, landing)| taken(landing) != taken(&given.landings[*at])) {
                quiet = 0;
                changed.clear();
            }
            quiet += 1;
            let restless: BTreeSet<(usize, usize)> = otherwise
                .iter()
                .flat_map(|(at, landing)| {
                    let restless = landing.restless(&given.landings[*at]);
                    restless.into_iter().map(|form| (*at, form))
                })
                .collect();
            changed.extend(&restless);
            if quiet > 2 * changed.len() + 2 {
                // With no form left to set aside, what differs is of forms
                // refused, which give nothing.
                match unsettled(&restless, texts, aside) {
                    true => break None,
                    false => break Some(documents),
                }
            }
            if trying {
                for (at, landing) in &otherwise {
                    differing.extend(gives(&given.landings[*at]));
                    differing.extend(gives(landing));
                }
            }
            next = readings.give(&mut given, otherwise);
            if trying {
                next.retain(|at| !Readings::stuck(&documents[*at], &aside[*at], &differing));
            }
        };
        if let Some(documents) = settled {
            return (documents, given.landings, most);
        }
    }
}

/// `before` with `landings`, each beside its text, in force.
///
/// Only what they give of the names `read`, where those are given.
fn knowing(before: &Analyzer, landings: &[(&str, &Landing)], read: Option<&Wanted>) -> Analyzer {
    let mut known = before.clone();
    known.put_all(landings, read);
    known
}

/// What each document gives, as of a round.
struct Given {
    landings: Vec<Landing>,
    /// Which of the landings its document ever gave each is.
    which: Vec<usize>,
    /// The documents that give each name.
    giving: BTreeMap<String, BTreeSet<usize>>,
}

/// The names `landing` gives.
fn gives(landing: &Landing) -> BTreeSet<String> {
    let names = landing.names().map(|name| bare(name).to_string());
    names.collect()
}

/// What a reading of a document rests on: the documents that give what it
/// names, each by which of its landings, its forms set aside, the claims it
/// is read without, and the names it reads of what those give.
type Rests = (Vec<(usize, usize)>, BTreeSet<usize>, Hidden, Wanted);

/// What a document is read by ([`Readings::reads_by`]): the documents, and the
/// names it reads of what they give.
type ReadBy = (BTreeSet<usize>, Wanted);

/// How forms are read in the first way they are taken.
type Guesses = (Vec<usize>, BTreeMap<Entity, bool>, BTreeSet<String>);

/// What a document is read by, each by which of its landings.
type Which = (Vec<(usize, usize)>, Wanted);

/// The readings of the documents, each made once for what it rests on. A
/// document is read by the documents that give a name it writes, or one
/// they write, and no others: reading it by all of them costs as much as
/// they all define, for every document, every round.
struct Readings<'a> {
    before: &'a Analyzer,
    /// What was in force before, with the claims of what the names mean that
    /// the rules about syntax wrote in the forms they made. A text writes no
    /// such name, so none is in force once the documents are read.
    reading: Analyzer,
    texts: &'a [Text<'a>],
    /// The names each document writes, in what its forms are or in what a
    /// macro of the host makes of them.
    written: Vec<BTreeSet<String>>,
    /// Those that each form of each document writes.
    forms: Vec<Vec<BTreeSet<String>>>,
    /// The documents that write each name.
    writing: BTreeMap<String, BTreeSet<usize>>,
    /// What each form of each is told by, a concept or an effect.
    heads: Vec<Vec<Option<Head>>>,
    /// The forms of each that only write facts or ask, which define nothing:
    /// what they wrote is on the branch, however they would read now.
    says: Vec<BTreeSet<usize>>,
    /// The names each claims itself.
    owned: Vec<BTreeSet<String>>,
    /// Whether each only claims names, and so rests on nothing of others.
    claims: Vec<bool>,
    /// The claims each document is read without, as its author did not know
    /// them, where a way to read it was found. Else it is as first read.
    hidden: Vec<Option<Hidden>>,
    /// The rules of the branch under each thing asked for.
    standing: BTreeMap<Under, BTreeSet<Entity>>,
    /// The attributes that each rule asked for is indexed under.
    stated: BTreeMap<Entity, BTreeSet<String>>,
    /// What is stored as the body of each.
    bodies: BTreeMap<Entity, Vec<Value>>,
    /// The forms told of by a rule stored as come of them.
    told_forms: BTreeSet<(usize, usize)>,
    /// The rules each form of each document was guessed to come to.
    guessed: BTreeMap<(usize, usize), BTreeSet<Entity>>,
    /// Every landing each document gave, once.
    landings: Vec<Vec<Landing>>,
    made: Vec<BTreeMap<Rests, Checked>>,
    /// What each document was last read by.
    last: Vec<Option<Rests>>,
    /// What the claims of each document give, by the forms left out.
    claimed: Vec<BTreeMap<BTreeSet<usize>, Landing>>,
    /// Where forms are read in the first way they are taken: how often each
    /// document was so far, the rules the branch is known to hold, and the
    /// names no form that writes one is read so for.
    guesses: Option<Guesses>,
    /// Whether the rules forms may have come to are being guessed, and nothing
    /// is told by which of them the branch holds.
    guessing: bool,
    /// How often each document was checked.
    #[cfg(test)]
    times: Vec<usize>,
    /// How often one was checked without some claims.
    #[cfg(test)]
    tried: usize,
    /// Whether every document is read by all of them.
    #[cfg(test)]
    whole: bool,
}

impl Earlier {
    /// This beside others not read yet, so that there are `all`.
    fn beside(mut self, all: usize) -> Earlier {
        self.whole.resize(all, true);
        self.landings.resize_with(all, Vec::new);
        self.made.resize_with(all, BTreeMap::new);
        self.last.resize_with(all, || None);
        self.claimed.resize_with(all, BTreeMap::new);
        self
    }
}

/// What was read of documents before, for a reading of them with more forms.
struct Earlier {
    /// Which of them have the same forms still.
    whole: Vec<bool>,
    standing: BTreeMap<Under, BTreeSet<Entity>>,
    landings: Vec<Vec<Landing>>,
    made: Vec<BTreeMap<Rests, Checked>>,
    last: Vec<Option<Rests>>,
    claimed: Vec<BTreeMap<BTreeSet<usize>, Landing>>,
}

impl<'a> Readings<'a> {
    /// What was read, of documents that are `whole` or are to have more forms.
    fn earlier(self, whole: Vec<bool>) -> Earlier {
        Earlier {
            whole,
            standing: self.standing,
            landings: self.landings,
            made: self.made,
            last: self.last,
            claimed: self.claimed,
        }
    }

    /// Read no document again that was read `earlier` with the forms it has. A
    /// reading rests on what the others give, and what those with more forms now
    /// gave without them is known by its place among all they ever gave.
    fn after(&mut self, earlier: Option<Earlier>) {
        let Some(mut earlier) = earlier else {
            return;
        };
        for (at, whole) in earlier.whole.iter().enumerate() {
            if !whole {
                earlier.made[at].clear();
                earlier.last[at] = None;
                earlier.claimed[at].clear();
            }
        }
        self.standing = earlier.standing;
        self.landings = earlier.landings;
        self.made = earlier.made;
        self.last = earlier.last;
        self.claimed = earlier.claimed;
    }

    fn new(before: &'a Analyzer, marked: Vec<Claim>, texts: &'a [Text<'a>]) -> Self {
        let words = before.words();
        let forms: Vec<Vec<_>> = texts.iter().map(|text| text.forms(words)).collect();
        let written: Vec<BTreeSet<String>> = (forms.iter())
            .map(|forms| forms.iter().flatten().cloned().collect())
            .collect();
        let mut writing: BTreeMap<String, BTreeSet<usize>> = BTreeMap::new();
        for (at, names) in written.iter().enumerate() {
            for name in names {
                writing.entry(name.clone()).or_default().insert(at);
            }
        }
        Readings {
            before,
            reading: match marked.is_empty() {
                true => before.clone(),
                false => before.beside(marked),
            },
            texts,
            written,
            writing,
            forms,
            heads: texts.iter().map(Text::heads).collect(),
            says: texts.iter().map(Text::says).collect(),
            owned: texts.iter().map(Text::owned).collect(),
            claims: texts.iter().map(Text::claims).collect(),
            hidden: vec![None; texts.len()],
            standing: BTreeMap::new(),
            stated: BTreeMap::new(),
            bodies: BTreeMap::new(),
            told_forms: BTreeSet::new(),
            guessed: BTreeMap::new(),
            landings: vec![Vec::new(); texts.len()],
            made: vec![BTreeMap::new(); texts.len()],
            last: vec![None; texts.len()],
            claimed: vec![BTreeMap::new(); texts.len()],
            guesses: None,
            guessing: false,
            #[cfg(test)]
            times: vec![0; texts.len()],
            #[cfg(test)]
            tried: 0,
            #[cfg(test)]
            whole: false,
        }
    }

    /// Read every document by `claims` too, which views bring for their names
    /// ([`Relations::supply`]).
    fn bring(&mut self, claims: &[Claim]) {
        for claim in claims {
            let name = bare(&claim.name).to_string();
            self.reading
                .relations_mut()
                .supply(&name, vec![claim.clone()]);
        }
    }

    /// What the claims alone of each document give, but those `aside`: every
    /// other form is as one refused, in force not yet.
    fn claims(&mut self, aside: &[Aside]) -> Vec<Landing> {
        let known = &self.reading;
        (0..self.texts.len())
            .map(|at| {
                let mut waiting = aside[at].clone();
                for (form, tree) in self.texts[at].trees.iter().enumerate() {
                    if tree.bare().applies() != Some("concept") {
                        waiting.entry(form).or_default();
                    }
                }
                let forms: BTreeSet<usize> = waiting.keys().copied().collect();
                self.claimed[at]
                    .entry(forms.clone())
                    .or_insert_with(|| {
                        let read = check_landed(&known.landed(waiting), self.texts[at].read());
                        let mut landing = read.landing;
                        landing.refused.extend(forms);
                        landing
                    })
                    .clone()
            })
            .collect()
    }

    /// `landings`, with what tells which document gives a name.
    fn given(&mut self, landings: Vec<Landing>) -> Given {
        let which = landings.iter().enumerate();
        let which = which.map(|(at, landing)| self.which(at, landing)).collect();
        let mut giving: BTreeMap<String, BTreeSet<usize>> = BTreeMap::new();
        for (at, landing) in landings.iter().enumerate() {
            for name in gives(landing) {
                giving.entry(name).or_default().insert(at);
            }
        }
        Given {
            landings,
            which,
            giving,
        }
    }

    /// Put what documents give `otherwise` than they did into `given`, and
    /// say which documents are [read by](Self::reads_by) one of them, before
    /// or after. The others would read as they did.
    fn give(&mut self, given: &mut Given, otherwise: Vec<(usize, Landing)>) -> BTreeSet<usize> {
        let mut names: BTreeSet<String> = BTreeSet::new();
        let mut next: BTreeSet<usize> = BTreeSet::new();
        for (at, landing) in otherwise {
            // One read in another way than it was is read so once more.
            if self.guesses.is_some() {
                next.insert(at);
            }
            for name in gives(&given.landings[at]) {
                if let Some(by) = given.giving.get_mut(&name) {
                    by.remove(&at);
                }
                names.insert(name);
            }
            for name in gives(&landing) {
                given.giving.entry(name.clone()).or_default().insert(at);
                names.insert(name);
            }
            given.which[at] = self.which(at, &landing);
            given.landings[at] = landing;
        }
        given.giving.retain(|_, by| !by.is_empty());
        #[cfg(test)]
        if self.whole {
            return (0..self.texts.len()).collect();
        }
        let mut seen: BTreeSet<usize> = BTreeSet::new();
        let mut reading: Vec<String> = names.into_iter().collect();
        while let Some(name) = reading.pop() {
            for at in self.writing.get(&name).into_iter().flatten() {
                if seen.insert(*at) {
                    reading.extend(gives(&given.landings[*at]));
                }
            }
        }
        next.extend(seen);
        next
    }

    /// Read each document of `next` by what the others have `given`, its
    /// forms `aside` set aside.
    fn round(
        &mut self,
        next: &BTreeSet<usize>,
        given: &Given,
        aside: &[Aside],
    ) -> Vec<(usize, Checked)> {
        next.iter()
            .map(|at| {
                let made = self.read(*at, given, &aside[*at]);
                (*at, self.guess(*at, given, made))
            })
            .collect()
    }

    /// Read the document at `at` by what the others have `given`, its forms
    /// `aside` set aside.
    fn read(&mut self, at: usize, given: &Given, aside: &Aside) -> Checked {
        let by = self.reads_by(at, given, true);
        let rests: Rests = (
            by.0.iter().map(|by| (*by, given.which[*by])).collect(),
            aside.keys().copied().collect(),
            self.hidden[at].clone().unwrap_or_default(),
            by.1.clone(),
        );
        if let Some(made) = self.made[at].get(&rests) {
            let made = made.clone();
            self.last[at] = Some(rests);
            return made;
        }
        let made = self.unchanged(at, &rests, given).unwrap_or_else(|| {
            #[cfg(test)]
            {
                self.times[at] += 1;
            }
            let mut known = self.knowing(&by.0, Some(&by.1), &given.landings);
            known.hide(&rests.2);
            count(1, 0);
            check_landed(&known.landed(aside.clone()), self.texts[at].read())
        });
        self.made[at].insert(rests.clone(), made.clone());
        self.last[at] = Some(rests);
        made
    }

    /// Whether `made`, how the document at `at` was read, its forms `aside`
    /// set aside, comes to nothing still where the names `otherwise` are given
    /// otherwise: every form of it was refused for a call that fits several
    /// claims, of a name that is none of those. What else would be said of it
    /// may differ, so it is asked only where the rules that documents come to
    /// are.
    ///
    /// Each concept a peer's claims leave in doubt would else be read again
    /// for each other of its name that is tried.
    fn stuck(made: &Checked, aside: &Aside, otherwise: &BTreeSet<String>) -> bool {
        let mut stuck = BTreeSet::new();
        for said in made.refusals() {
            if let (Some(Segment::Item(form)), Some(Error::Several(call, ..))) =
                (said.path.first(), &said.refusal)
                && written(call).is_disjoint(otherwise)
            {
                stuck.insert(*form);
            }
        }
        (0..made.landing.forms).all(|form| aside.contains_key(&form) || stuck.contains(&form))
    }

    /// The document at `at` as it was last read, where reading it by `rests`
    /// says the same: each form of it reads, itself or through others,
    /// nothing that is given otherwise since, or was refused for names
    /// nothing declared, and nothing has `given` any of those yet.
    fn unchanged(&self, at: usize, rests: &Rests, given: &Given) -> Option<Checked> {
        #[cfg(test)]
        if self.whole {
            return None;
        }
        let last = self.last[at].as_ref()?;
        if (&last.1, &last.2) != (&rests.1, &rests.2) {
            return None;
        }
        let made = self.made[at].get(last)?;
        let (before, now): (BTreeSet<_>, BTreeSet<_>) =
            (last.0.iter().collect(), rests.0.iter().collect());
        let mut otherwise: BTreeSet<String> = before
            .symmetric_difference(&now)
            .flat_map(|(by, which)| gives(&self.landings[*by][*which]))
            .collect();
        let (before, now) = (&last.3, &rests.3);
        otherwise.extend(before.names.symmetric_difference(&now.names).cloned());
        otherwise.extend(before.own.symmetric_difference(&now.own).cloned());
        // Those refused, and whether it was for names not given yet alone.
        let mut waiting: BTreeMap<usize, bool> = BTreeMap::new();
        for said in made.refusals() {
            let Some(Segment::Item(form)) = said.path.first() else {
                return None;
            };
            let waits = matches!(&said.refusal, Some(Error::Undeclared(name))
                if !given.giving.contains_key(bare(name)));
            *waiting.entry(*form).or_insert(true) &= waits;
        }
        let same = |(form, names): (usize, &BTreeSet<String>)| {
            rests.1.contains(&form)
                || waiting.get(&form) == Some(&true)
                || !self.reaches(names, &otherwise, &given.giving)
        };
        let mut forms = self.forms[at].iter().enumerate();
        forms.all(same).then(|| made.clone())
    }

    /// Whether one of `names` is among `otherwise`, or is given by a document
    /// that writes one that is, and so on.
    fn reaches(
        &self,
        names: &BTreeSet<String>,
        otherwise: &BTreeSet<String>,
        giving: &BTreeMap<String, BTreeSet<usize>>,
    ) -> bool {
        let mut seen = BTreeSet::new();
        let mut named = BTreeSet::new();
        let mut reading = vec![names];
        while let Some(names) = reading.pop() {
            if !names.is_disjoint(otherwise) {
                return true;
            }
            let names = names.iter().filter(|name| named.insert(*name));
            for giver in names.filter_map(|name| giving.get(name)).flatten() {
                if seen.insert(*giver) {
                    reading.push(&self.written[*giver]);
                }
            }
        }
        false
    }

    /// Which of the landings the document at `at` ever gave `landing` is.
    fn which(&mut self, at: usize, landing: &Landing) -> usize {
        let known = &mut self.landings[at];
        let place = known.iter().position(|known| known == landing);
        place.unwrap_or_else(|| {
            known.push(landing.clone());
            known.len() - 1
        })
    }

    /// What to ask the branch for the rules of, not asked for before, for the
    /// forms that write a name with several claims in `settled`. Of a concept
    /// what it concludes, and of an effect what it fires on: few rules do,
    /// where any number may read a relation. Of any other form what a rule is
    /// indexed under that reads or writes a claim of the name.
    ///
    /// Where there is one, a form not in force may wait on it, so what it is
    /// told by is asked for in the same round.
    fn doubted(&self, settled: &Settled, held: &BTreeMap<Entity, bool>) -> BTreeSet<Under> {
        let mut doubted = BTreeSet::new();
        let relations = settled.analyzer.relations();
        for (name, claims) in relations.in_force() {
            if claims.len() < 2 {
                continue;
            }
            for at in self.writing.get(bare(name)).into_iter().flatten() {
                if self.claims[*at] {
                    continue;
                }
                for (form, names) in self.forms[*at].iter().enumerate() {
                    if self.told_forms.contains(&(*at, form)) {
                        continue;
                    }
                    if !names.contains(bare(name)) || self.says[*at].contains(&form) {
                        continue;
                    }
                    doubted.extend(self.concludes(*at, form, relations));
                    if !self.whole(*at, form) {
                        let claims = claims.iter().flat_map(|claim| claim.indexed(names));
                        doubted.extend(claims.map(Under::Attribute));
                    }
                }
            }
        }
        if !doubted.is_empty() {
            for (at, document) in settled.documents.iter().enumerate() {
                for form in self.amiss(at, document, held) {
                    if self.whole(at, form) {
                        doubted.extend(self.concludes(at, form, relations));
                    }
                }
            }
        }
        doubted.retain(|attribute| !self.standing.contains_key(attribute));
        doubted
    }

    /// Whether the form `form` of the document at `at` is a concept or an
    /// effect whose rule is found by what it [concludes](Self::concludes).
    fn whole(&self, at: usize, form: usize) -> bool {
        matches!(self.heads[at].get(form), Some(Some(head)) if head.whole)
    }

    /// The rules to ask the branch about, not asked for before: those that
    /// conclude what a concept does, or fire on what an effect does, that is
    /// not in force in `settled`, and of any other rule those that stand on
    /// [each](Self::standing_on_each) of its names. Where the branch holds a rule the form was
    /// guessed to come to, that one tells of it
    /// ([`doubt_guesses`](Self::doubt_guesses)).
    fn candidates(&self, settled: &Settled, held: &BTreeMap<Entity, bool>) -> BTreeSet<Entity> {
        let relations = settled.analyzer.relations();
        let mut rules = BTreeSet::new();
        for (at, document) in settled.documents.iter().enumerate() {
            for form in self.amiss(at, document, held) {
                let mut guessed = self.guessed.get(&(at, form)).into_iter().flatten();
                if guessed.any(|rule| held.get(rule) == Some(&true)) {
                    continue;
                }
                if self.whole(at, form) {
                    let concludes = self.concludes(at, form, relations);
                    let found = concludes.iter().filter_map(|the| self.standing.get(the));
                    rules.extend(found.flatten().cloned());
                } else if let Some(tree) =
                    self.texts[at].trees.get(form).filter(|tree| is_rule(tree))
                {
                    for words in stored_apart(tree) {
                        rules.extend(self.standing_on_each(&words, relations));
                    }
                }
            }
        }
        rules.retain(|rule| !self.stated.contains_key(rule));
        rules
    }

    /// The rules that stand on a claim of each name with several among `words`,
    /// but for those no rule stands on. So a `deduce`, an `induce` and a form
    /// that writes the entries of a collection are found, which are not by what
    /// they conclude: each rule that reads the collection is under that too.
    fn standing_on_each(
        &self,
        words: &BTreeSet<String>,
        relations: &Relations,
    ) -> BTreeSet<Entity> {
        let mut each: Option<BTreeSet<Entity>> = None;
        for (name, claims) in relations.in_force() {
            if claims.len() < 2 || !words.contains(bare(name)) {
                continue;
            }
            let on = claims.iter().flat_map(|claim| claim.indexed(words));
            let rules = on.filter_map(|on| self.standing.get(&Under::Attribute(on)));
            let rules: BTreeSet<Entity> = rules.flatten().cloned().collect();
            if rules.is_empty() {
                continue;
            }
            each = Some(match each {
                Some(each) => each.intersection(&rules).cloned().collect(),
                None => rules,
            });
        }
        each.unwrap_or_default()
    }

    /// What the rule is under that the form `form` of the document at `at`, a
    /// concept or an effect, comes to: the attributes of the claims of the
    /// name it concludes or fires on, and the one that name has where nothing
    /// claims it, which is itself where it is written in full.
    fn concludes(&self, at: usize, form: usize, relations: &Relations) -> BTreeSet<Under> {
        let Some(Some(head)) = self.heads[at].get(form) else {
            return BTreeSet::new();
        };
        let name = &head.name;
        let words = &self.forms[at][form];
        let claims = relations.in_force();
        let claims = claims.filter(|(claimed, _)| bare(claimed) == name);
        let attributes = claims
            .flat_map(|(_, claims)| claims)
            .flat_map(|claim| claim.indexed(words))
            .chain([format!("{INFERRED}.{name}")])
            .chain(name.contains('.').then(|| name.clone()));
        if head.fires {
            return attributes.map(Under::Trigger).collect();
        }
        attributes.map(Under::Attribute).collect()
    }

    /// The ways the document at `at` is read by the claims that rules of the
    /// branch stand on, with those of its forms `amiss` that no rule tells of.
    ///
    /// Each rule the branch indexes under a claim a form may read says which
    /// claim of every name its author knew, so a form is read once for each
    /// such rule, by the claims of that rule alone, and is meant so where it
    /// comes to that very rule. A claim no rule stands on is not tried,
    /// however many a peer wrote, and the claims of several names are not
    /// multiplied.
    ///
    /// The first way reads every form by the first rule it comes to; each
    /// other reads one of them by another, and is not looked for where
    /// `only_first`.
    fn told(
        &mut self,
        at: usize,
        (known, own): (&Analyzer, &Analyzer),
        by: &Which,
        (amiss, only_first): (&BTreeSet<usize>, bool),
        held: &BTreeMap<Entity, bool>,
    ) -> (Vec<Hidden>, BTreeSet<usize>) {
        /// The claims shown of each name that is read by some of its own.
        type Shown = BTreeMap<String, BTreeSet<String>>;
        /// The claims of each name, each by what tells it apart.
        type Named = BTreeMap<String, Vec<String>>;
        let hidden = |shown: &Shown, all: &Named| -> Hidden {
            let shown = shown
                .iter()
                .filter_map(|(name, told)| Some((name, told, all.get(name)?)));
            shown
                .flat_map(|(name, shown, all)| {
                    let hidden = all.iter().filter(|told| !shown.contains(*told));
                    hidden.map(|told| (name.clone(), told.clone()))
                })
                .collect()
        };
        let with = |shown: &Shown, more: &Shown| -> Shown {
            let mut both = shown.clone();
            for (name, told) in more {
                both.entry(name.clone())
                    .or_default()
                    .extend(told.iter().cloned());
            }
            both
        };
        let trees = &self.texts[at].trees;
        let mut all = Named::new();
        let mut chosen: Vec<Vec<Shown>> = Vec::new();
        let mut first = Shown::new();
        let mut untold = BTreeSet::new();
        for form in amiss {
            let words = self.forms[at].get(*form).cloned().unwrap_or_default();
            // What the branch indexes no rule under that this form comes to,
            // it holds no rule of, and no reading finds one.
            let mut concludes = self.concludes(at, *form, known.relations());
            concludes.extend(self.concludes(at, *form, own.relations()));
            let asked = concludes.iter().map(|the| self.standing.get(the));
            let concluded: Option<Vec<_>> = asked.collect();
            let concluded: Option<BTreeSet<&Entity>> =
                concluded.map(|rules| rules.into_iter().flatten().collect());
            let concluded = concluded.filter(|_| self.whole(at, *form));
            // One not asked about is of a form a guess tells of.
            let known_of = |rule: &Entity| concluded.is_none() || self.stated.contains_key(rule);
            let standing = |rule: &Entity| held.get(rule) != Some(&false) && known_of(rule);
            if concluded
                .as_ref()
                .is_some_and(|rules| !rules.iter().any(|rule| standing(rule)))
            {
                continue;
            }
            // The rules by what they are indexed under: of a concept, those
            // that conclude what it does.
            let mut under: BTreeMap<&str, BTreeSet<&Entity>> = BTreeMap::new();
            match &concluded {
                Some(rules) => {
                    for rule in rules {
                        for the in self.stated.get(*rule).into_iter().flatten() {
                            under.entry(the).or_default().insert(rule);
                        }
                    }
                }
                None => {
                    under.extend(self.standing.iter().filter_map(|(the, rules)| match the {
                        Under::Attribute(the) => Some((the.as_str(), rules.iter().collect())),
                        Under::Trigger(_) => None,
                    }));
                }
            }
            // The claims shown to each rule that stands on one of a name the
            // form writes, and how many names the document claims itself of
            // those: it reads them as its own claims say.
            let mut rules: BTreeMap<&Entity, (usize, Shown)> = BTreeMap::new();
            for rule in concluded.iter().flatten().filter(|rule| standing(rule)) {
                rules.entry(rule).or_default();
            }
            for (name, claims) in own.relations().in_force() {
                if words.contains(bare(name)) {
                    let indexed = claims.iter().filter(|claim| !claim.concept);
                    let indexed = indexed.flat_map(|claim| claim.indexed(&words));
                    let found = indexed.filter_map(|the| under.get(the.as_str())).flatten();
                    let found = found.copied();
                    let found: BTreeSet<&Entity> = found.filter(|rule| standing(rule)).collect();
                    for rule in found {
                        rules.entry(rule).or_default().0 += 1;
                    }
                }
            }
            let uses: BTreeMap<String, Vec<Use>> = uses(trees.get(*form));
            let names: Vec<OfName<'_>> = (known.relations().in_force())
                .filter(|(name, _)| words.contains(bare(name)))
                .map(|(name, claims)| OfName {
                    name,
                    claims: (claims.into_iter())
                        .map(|claim| (claim, claim.told_by()))
                        .collect(),
                })
                .collect();
            // Its names with several claims, and those with one.
            let (mut of_form, mut single) = (Vec::new(), Vec::new());
            for (name, claims) in known.relations().in_force() {
                if !words.contains(bare(name)) {
                    continue;
                }
                let told: Vec<String> = claims.iter().map(|claim| claim.told_by()).collect();
                if let [only] = &told[..] {
                    single.push((name.clone(), only.clone()));
                    continue;
                }
                for (claim, told) in claims.iter().zip(&told) {
                    let indexed = claim.indexed(&words);
                    let found = indexed.iter().filter_map(|the| under.get(the.as_str()));
                    for rule in found.flatten().copied().filter(|rule| standing(rule)) {
                        let (_, shown) = rules.entry(rule).or_default();
                        shown.entry(name.clone()).or_default().insert(told.clone());
                    }
                }
                of_form.push(name.clone());
                all.insert(name.clone(), told);
            }
            for (name, only) in &single {
                all.insert(name.clone(), vec![only.clone()]);
            }
            let view = trees.get(*form).filter(|tree| !is_rule(tree));
            let head = view.and_then(|tree| tree.bare().operand()?.items.first());
            let headed = head
                .map(|head| written(&head.to_string()))
                .unwrap_or_default();
            // Of a concept, those that conclude what it does. First those that
            // stand on the document's own claims, and then those that stand
            // on claims of the most names: the others may be of other forms.
            // Rules that stand on the same claims read a form the same.
            let mut tiers: BTreeMap<_, BTreeMap<Shown, BTreeSet<Entity>>> = BTreeMap::new();
            for (rule, (own, shown)) in rules {
                let tier = Reverse((own, shown.len()));
                let same = tiers.entry(tier).or_default().entry(shown);
                same.or_default().insert(rule.clone());
            }
            let mut meant: Vec<Shown> = Vec::new();
            // How often one name more is tried by another claim than is likely.
            let mut varied = READINGS;
            'tiers: for tier in tiers.into_values() {
                for (shown, rules) in tier {
                    if only_first && !meant.is_empty() {
                        break 'tiers;
                    }
                    // A name the rules stand on no claim of was not claimed
                    // when the form was written, or is no relation in it. Of
                    // one with a single claim nothing was asked, and only a
                    // view defines a name that nothing claims.
                    let mut alone = shown.clone();
                    for name in &of_form {
                        alone.entry(name.clone()).or_default();
                    }
                    let mut unclaimed = alone.clone();
                    let headed = single
                        .iter()
                        .filter(|(name, _)| headed.contains(bare(name)));
                    for (name, _) in headed {
                        unclaimed.entry(name.clone()).or_default();
                    }
                    let several = alone.values().any(|told| told.len() > 1);
                    let each = one_of_each(&alone);
                    let known_by = alone.clone();
                    let mut left = rules;
                    let comes_to =
                        |of: &mut Self, shown: &Shown, left: &mut BTreeSet<Entity>| -> bool {
                            let read = hidden(&with(&first, shown), &all);
                            let read = of.without(at, known, by, read);
                            let mut found = false;
                            for (_, rule) in read.landing.kept().filter(|(of, _)| of == form) {
                                found |= left.remove(rule);
                            }
                            found
                        };
                    for shown in [alone, unclaimed, shown] {
                        if meant.contains(&shown) {
                            break;
                        }
                        if comes_to(self, &shown, &mut left) {
                            meant.push(shown);
                            break;
                        }
                    }
                    if !several {
                        continue;
                    }
                    // An index says which attribute was meant, and not of what
                    // type: of several claims of one attribute, its author
                    // knew one. The body of the rule says which, name by name.
                    let by = |way: &Way<'_>| -> Shown {
                        let mut shown = known_by.clone();
                        for (name, told) in way {
                            if let Some(claims) = shown.get_mut(*name)
                                && claims.contains(*told)
                            {
                                *claims = BTreeSet::from([told.to_string()]);
                            }
                        }
                        shown
                    };
                    let mut of_rules = Vec::new();
                    for rule in &left {
                        let bodies = self.bodies.get(rule).map_or(&[][..], Vec::as_slice);
                        if let Some(slots) = Slots::of(rule, bodies) {
                            let ways = matched(&names, &uses, &words, &slots);
                            of_rules.push((rule.clone(), ways));
                        }
                    }
                    // The rule that fits the form best first, as a peer may
                    // have stored many more over the same attributes.
                    of_rules.sort_by_key(|(_, ways)| ways.far);
                    // A `deduce` of several conclusions is stored as a rule for
                    // each, and each says nothing of the names the others
                    // conclude alone.
                    let mut beside = Way::new();
                    for (_, ways) in &of_rules {
                        for (name, told) in ways.likeliest.first().into_iter().flatten() {
                            beside.entry(name).or_insert(told);
                        }
                    }
                    let by = |way: &Way<'_>| {
                        let mut both = beside.clone();
                        both.extend(way.iter().map(|(name, told)| (*name, *told)));
                        by(&both)
                    };
                    for (rule, ways) in &of_rules {
                        if only_first && !meant.is_empty() {
                            break;
                        }
                        for way in &ways.likeliest {
                            if !left.contains(rule) {
                                break;
                            }
                            let shown = by(way);
                            if comes_to(self, &shown, &mut left) {
                                meant.push(shown);
                            }
                        }
                    }
                    for (rule, ways) in &of_rules {
                        for way in &ways.varied {
                            if varied == 0
                                || !left.contains(rule)
                                || only_first && !meant.is_empty()
                            {
                                break;
                            }
                            varied -= 1;
                            let shown = by(way);
                            if comes_to(self, &shown, &mut left) {
                                meant.push(shown);
                            }
                        }
                    }
                    // Of a rule whose body is not known, by any of them.
                    for shown in each {
                        if left.is_empty() || only_first && !meant.is_empty() {
                            break;
                        }
                        if comes_to(self, &shown, &mut left) {
                            meant.push(shown);
                        }
                    }
                }
                if !meant.is_empty() {
                    break;
                }
            }
            match meant.first() {
                Some(shown) => {
                    first = with(&first, shown);
                    chosen.push(meant);
                }
                None => {
                    untold.insert(*form);
                }
            }
        }
        if chosen.is_empty() {
            return (Vec::new(), untold);
        }
        let mut ways = vec![hidden(&first, &all)];
        for (at, meant) in chosen.iter().enumerate() {
            for other in &meant[1..] {
                let others = chosen.iter().enumerate().filter(|(form, _)| *form != at);
                let others = others.fold(Shown::new(), |shown, (_, meant)| with(&shown, &meant[0]));
                ways.push(hidden(&with(&others, other), &all));
            }
        }
        (ways, untold)
    }

    /// The names the form `form` of the document at `at` writes, and those that
    /// the forms of the document write which may define one of them, and so on.
    fn reached(&self, at: usize, form: usize) -> BTreeSet<&str> {
        let forms = &self.forms[at];
        let mut reached = BTreeSet::new();
        let mut followed = BTreeSet::from([form]);
        let mut reading: Vec<&str> = forms[form].iter().map(String::as_str).collect();
        while let Some(name) = reading.pop() {
            if !reached.insert(name) {
                continue;
            }
            for (other, names) in forms.iter().enumerate() {
                let defines = match self.heads[at].get(other) {
                    Some(Some(head)) => head.name == name,
                    _ => names.contains(name) && !self.says[at].contains(&other),
                };
                if defines && followed.insert(other) {
                    reading.extend(names.iter().map(String::as_str));
                }
            }
        }
        reached
    }

    /// The document at `at` read by what `known`, of the landings `by`, has
    /// in force without the claims `hidden`, none of its forms set aside.
    fn without(&mut self, at: usize, known: &Analyzer, by: &Which, hidden: Hidden) -> Checked {
        let rests = (by.0.clone(), BTreeSet::new(), hidden, by.1.clone());
        if let Some(made) = self.made[at].get(&rests) {
            return made.clone();
        }
        #[cfg(test)]
        {
            self.tried += 1;
        }
        let mut known = known.clone();
        known.hide(&rests.2);
        count(1, 0);
        let made = check_landed(&known.landed(Aside::new()), self.texts[at].read());
        self.made[at].insert(rests, made.clone());
        made
    }

    /// Keep what the branch says of rules asked about, `held` whether it holds
    /// each, and in `names` what those not known of yet are called.
    fn state(
        &mut self,
        found: Vec<Stated>,
        held: &mut BTreeMap<Entity, bool>,
        names: &mut Vec<Meta>,
    ) {
        for stated in found {
            if held.insert(stated.rule.clone(), stated.held).is_none() {
                names.extend(stated.names);
            }
            self.bodies.insert(stated.rule.clone(), stated.bodies);
            self.stated.insert(stated.rule, stated.on);
        }
    }

    /// The rules that the forms which write a name with several claims in
    /// `settled`, or of a relation with any in the primitive form, may have come
    /// to, and those that read what such a form defines: what they come to by
    /// each claim of the name, before anything is asked of the branch. Its facts
    /// are asked for beside the index that tells which there are, and where it
    /// holds one no round is waited for.
    ///
    /// Not of a form that writes a name with more claims than [`GUESSED`].
    fn guessed(&mut self, settled: &Settled) -> BTreeSet<Entity> {
        let (mut several, mut crowded) = (BTreeSet::new(), BTreeSet::new());
        for (name, claims) in settled.analyzer.relations().in_force() {
            if claims.len() > 1 {
                several.insert(bare(name).to_string());
            }
            if claims.len() > GUESSED {
                crowded.insert(bare(name).to_string());
            }
        }
        // Of a relation written of in the primitive form one claim is enough to
        // doubt, as its author may have known none.
        let trees = self.texts.iter().flat_map(|text| &text.trees);
        let primitive: BTreeSet<String> = trees.flat_map(relations).collect();
        let mut of: BTreeMap<&String, usize> = BTreeMap::new();
        for (_, claims) in settled.analyzer.relations().in_force() {
            for claim in claims {
                if let Some(relation) = primitive.get(&claim.the) {
                    *of.entry(relation).or_default() += 1;
                }
            }
        }
        for (relation, claims) in of {
            several.insert(relation.clone());
            if claims > GUESSED {
                crowded.insert(relation.clone());
            }
        }
        if several.is_empty() {
            return BTreeSet::new();
        }
        let unknown = BTreeMap::new();
        let mut doubted = false;
        let mut amiss = Vec::new();
        for (at, document) in settled.documents.iter().enumerate() {
            let mut of = self.amiss(at, document, &unknown);
            for (form, names) in self.forms[at].iter().enumerate() {
                let writes = !self.claims[at] && !self.says[at].contains(&form);
                if writes && !names.is_disjoint(&several) {
                    of.insert(form);
                }
            }
            of.retain(|form| !self.writes(at, *form, &crowded));
            doubted |= of.iter().any(|form| self.writes(at, *form, &several));
            amiss.push(of);
        }
        if !doubted {
            return BTreeSet::new();
        }
        self.guessing = true;
        let others = self.others(settled, amiss.clone(), &unknown, crowded);
        self.guessing = false;
        for (at, ways) in others {
            for (_, read) in &ways.read {
                for (form, rule) in read.landing.kept() {
                    if amiss[at].contains(&form) {
                        let guessed = self.guessed.entry((at, form)).or_default();
                        guessed.insert(rule.clone());
                    }
                }
            }
        }
        self.guessed.values().flatten().cloned().collect()
    }

    /// Take each form guessed to come to one of `rules`, which are stored as
    /// come of it, as told of by that: nothing else is asked about it.
    fn tell_forms(&mut self, rules: &BTreeSet<Entity>) {
        let told = self.guessed.iter();
        let told = told.filter(|(_, guessed)| !guessed.is_disjoint(rules));
        self.told_forms.extend(told.map(|(form, _)| *form));
    }

    /// The rules guessed of the forms told of by what is stored as come of them,
    /// and those guessed of the others.
    fn guesses_apart(&self) -> (BTreeSet<Entity>, BTreeSet<Entity>) {
        let (mut told, mut others) = (BTreeSet::new(), BTreeSet::new());
        for (form, guessed) in &self.guessed {
            match self.told_forms.contains(form) {
                true => told.extend(guessed.iter().cloned()),
                false => others.extend(guessed.iter().cloned()),
            }
        }
        (told, others)
    }

    /// Take no rule guessed to tell of a form that is still not in force in
    /// `settled`, and say whether that leaves rules to ask the branch about.
    fn doubt_guesses(&mut self, settled: &Settled, held: &BTreeMap<Entity, bool>) -> bool {
        for (at, document) in settled.documents.iter().enumerate() {
            for form in self.amiss(at, document, held) {
                self.guessed.remove(&(at, form));
                self.told_forms.remove(&(at, form));
            }
        }
        !self.candidates(settled, held).is_empty()
    }

    /// Whether the form `form` of the document at `at` writes one of `names`.
    fn writes(&self, at: usize, form: usize, names: &BTreeSet<String>) -> bool {
        let written = self.forms[at].get(form);
        written.is_some_and(|written| !written.is_disjoint(names))
    }

    /// The forms of each document of `settled` that are not in force, but of
    /// those read anew too often already.
    fn waiting(
        &self,
        settled: &Settled,
        anew: &[usize],
        held: &BTreeMap<Entity, bool>,
    ) -> Vec<BTreeSet<usize>> {
        let documents = settled.documents.iter().zip(anew).enumerate();
        documents
            .map(|(at, (document, anew))| match *anew < ANEW {
                true => self.amiss(at, document, held),
                false => BTreeSet::new(),
            })
            .collect()
    }

    /// The documents with a form `amiss`, each with the
    /// [`ways`](Self::ways) to read it otherwise than in `settled`.
    ///
    /// They are read by what the documents give when every form not in force
    /// is read in the first way it is taken ([`guess`](Self::guess)), but one
    /// that writes one of the names `crowded`. Which way that is makes no
    /// difference to what reads it: a rule is of its own text and of written
    /// claims, and the claims are the same in all.
    fn others(
        &mut self,
        settled: &Settled,
        amiss: Vec<BTreeSet<usize>>,
        held: &BTreeMap<Entity, bool>,
        crowded: BTreeSet<String>,
    ) -> Vec<(usize, Ways)> {
        if amiss.iter().all(BTreeSet::is_empty) {
            return Vec::new();
        }
        let hidden = self.hidden.clone();
        self.guesses = Some((vec![0; self.texts.len()], held.clone(), crowded));
        let mut aside = vec![Aside::new(); self.texts.len()];
        let from = Some(settled.landings.clone());
        let guessed = settle(self, &mut aside, &absent(held), from);
        self.guesses = None;
        self.hidden = hidden;
        let given = self.given(guessed.landings);
        let mut ways = Vec::new();
        for (at, mut amiss) in amiss.into_iter().enumerate() {
            // One that reads what nothing gives in any reading is not told
            // more by reading it otherwise.
            let missing = undeclared(&guessed.documents[at]);
            amiss.retain(|form| !missing.contains(form));
            if !amiss.is_empty() {
                ways.push((at, self.ways(at, &given, &amiss, held, false)));
            }
        }
        ways
    }

    /// The document at `at`, read as `made` by what the others gave, read in
    /// the first way that puts the most of its forms in force, where one is
    /// not for another reason than a name nothing gives yet.
    fn guess(&mut self, at: usize, given: &Given, made: Checked) -> Checked {
        let Some((guesses, held, crowded)) = &self.guesses else {
            return made;
        };
        if guesses[at] >= ANEW {
            return made;
        }
        let missing = undeclared(&made);
        let mut amiss = self.amiss(at, &made, held);
        amiss.retain(|form| !missing.contains(form) && !self.writes(at, *form, crowded));
        if amiss.is_empty() {
            return made;
        }
        let held = held.clone();
        // The first way puts every form in force most often, and then none is
        // better.
        let mut ways = self.ways(at, given, &amiss, &held, !apart());
        let every = ways.read.first().is_some_and(|(_, read)| {
            let taken = self.in_force(at, read, &held);
            amiss.is_subset(&taken) && self.in_force(at, &made, &held).is_subset(&taken)
        });
        if !every {
            ways = self.ways(at, given, &amiss, &held, false);
        }
        if let Some((guesses, ..)) = &mut self.guesses {
            guesses[at] += 1;
        }
        let now = self.in_force(at, &made, &held).len();
        let mut best = (now, None);
        for (hidden, read) in ways.read {
            let taken = self.in_force(at, &read, &held).len();
            if taken > best.0 {
                best = (taken, Some((hidden, read)));
            }
        }
        match best.1 {
            Some((hidden, read)) => {
                self.hidden[at] = Some(hidden);
                read
            }
            None => made,
        }
    }

    /// What is in force with what the documents `by` give in `landings`.
    fn knowing(
        &self,
        by: &BTreeSet<usize>,
        read: Option<&Wanted>,
        landings: &[Landing],
    ) -> Analyzer {
        let given: Vec<_> = by
            .iter()
            .map(|by| (&*self.texts[*by].text, &landings[*by]))
            .collect();
        knowing(&self.reading, &given, read)
    }

    /// The documents the one at `at` is read by, of what each has `given`.
    /// Not by itself: it gives what it gave again, and a concept that reads
    /// itself would be typed from its own type, a level deeper every round.
    ///
    /// Where it is read `first`, a name it claims itself is read by that claim
    /// alone, whatever others give it: it is what the author wrote it by, but
    /// where the branch says otherwise, and then a way to read it was found. A
    /// name every document of a peer claims would else have each of them read
    /// by all.
    fn reads_by(&self, at: usize, given: &Given, first: bool) -> ReadBy {
        if self.claims[at] {
            return ReadBy::default();
        }
        let mut own = match first && self.hidden[at].is_none() {
            true => self.owned[at].clone(),
            false => BTreeSet::new(),
        };
        let (mut by, mut names) = self.given_to(at, &given.giving, &own);
        #[cfg(test)]
        if self.whole {
            by = (0..self.texts.len()).collect();
            names = given.giving.keys().cloned().collect();
        }
        by.remove(&at);
        let given = |name: &String| {
            let givers = given.giving.get(name);
            givers.is_some_and(|givers| givers.iter().any(|giver| *giver != at))
        };
        names.retain(given);
        own.retain(given);
        (by, Wanted { names, own })
    }

    /// The forms of the document at `at`, read as `document`, that are in
    /// force: not refused, and where one comes to rules, the branch holds one.
    fn in_force(
        &self,
        at: usize,
        document: &Checked,
        held: &BTreeMap<Entity, bool>,
    ) -> BTreeSet<usize> {
        let mut rules: BTreeMap<usize, bool> = BTreeMap::new();
        for (form, rule) in document.landing.kept() {
            *rules.entry(form).or_default() |= held.get(rule) != Some(&false);
        }
        (0..document.landing.forms)
            .filter(|form| !self.says[at].contains(form))
            .filter(|form| !document.landing.refused.contains(form))
            .filter(|form| rules.get(form) != Some(&false))
            .collect()
    }

    /// The other forms of it, but those that only write facts or ask.
    fn amiss(
        &self,
        at: usize,
        document: &Checked,
        held: &BTreeMap<Entity, bool>,
    ) -> BTreeSet<usize> {
        let taken = self.in_force(at, document, held);
        (0..document.landing.forms)
            .filter(|form| !self.says[at].contains(form) && !taken.contains(form))
            .collect()
    }

    /// The document at `at` read by what the others have `given`, none of its
    /// forms set aside, without some of the claims of the names its forms
    /// `amiss` write: its author may have known any of them. First as the
    /// rules `held` by the branch [say](Self::told). Where they do not say it
    /// of a form, by all the claims, then by one claim of a name, or none, and
    /// then without one alone. Where only the `first` is asked for, of a form
    /// the rules tell of no other is looked for.
    fn ways(
        &mut self,
        at: usize,
        given: &Given,
        amiss: &BTreeSet<usize>,
        held: &BTreeMap<Entity, bool>,
        first: bool,
    ) -> Ways {
        let by = self.reads_by(at, given, false);
        let known = self.knowing(&by.0, Some(&by.1), &given.landings);
        let which = by.0.iter().map(|by| (*by, given.which[*by]));
        let by: Which = (which.collect(), by.1);
        let amiss_names: BTreeSet<String> = amiss
            .iter()
            .filter_map(|form| self.forms[at].get(*form))
            .flatten()
            .cloned()
            .collect();
        // What another form of it was found to be read without stays.
        let kept: Hidden = self.hidden[at]
            .iter()
            .flatten()
            .filter(|(name, _)| !amiss_names.contains(bare(name)))
            .cloned()
            .collect();
        let own = self.knowing(&BTreeSet::from([at]), None, &given.landings);
        let (mut told, untold) = self.told(at, (&known, &own), &by, (amiss, first), held);
        for way in &mut told {
            way.extend(kept.iter().cloned());
        }
        // Of forms the branch holds no rule of, none is meant.
        let mut ways = told;
        let mut more = BTreeSet::new();
        if !untold.is_empty() {
            let base = ways.first().cloned().unwrap_or(kept);
            let (untold, left) = self.untold(at, &known, base, &untold);
            ways.extend(untold);
            more = left;
        }
        let mut each: Vec<(Hidden, Checked)> = Vec::new();
        for hidden in ways {
            if !each.iter().any(|(known, _)| *known == hidden) {
                let read = self.without(at, &known, &by, hidden.clone());
                each.push((hidden, read));
            }
        }
        Ways { read: each, more }
    }

    /// The names that the heads of the views among the forms `amiss` of the
    /// document at `at` write, which one of them may have been the first to
    /// define, and those the document claims itself: its author may have known
    /// no other claim of either. A rule concludes no name that nothing claims.
    fn first_here(&self, at: usize, amiss: &BTreeSet<usize>) -> BTreeSet<String> {
        let trees = &self.texts[at].trees;
        let headed = amiss.iter().filter_map(|form| trees.get(*form));
        let headed = headed.filter(|tree| !is_rule(tree));
        let claimed = trees
            .iter()
            .filter(|tree| tree.bare().applies() == Some("concept"));
        headed
            .chain(claimed)
            .filter_map(|form| form.bare().operand()?.items.first())
            .flat_map(|head| written(&head.to_string()))
            .collect()
    }

    /// The claims to leave out, of those `known`, where no rule tells which
    /// claims of the names its forms `amiss` write the author of the document
    /// at `at` knew, beside those `base` leaves out of other names. And of
    /// those forms, the ones that may be read in more ways than these, as the
    /// combinations of the claims of several names are more than [`READINGS`].
    ///
    /// While rules are only guessed, what each form comes to is asked for and
    /// not what they come to together. So the names one form alone reads are
    /// then read otherwise beside those of the others, and not in every
    /// combination with them.
    fn untold(
        &self,
        at: usize,
        known: &Analyzer,
        base: Hidden,
        amiss: &BTreeSet<usize>,
    ) -> (Vec<Hidden>, BTreeSet<usize>) {
        let trees = &self.texts[at].trees;
        let headed = self.first_here(at, amiss);
        let named: BTreeSet<String> = amiss
            .iter()
            .filter_map(|form| trees.get(*form))
            .flat_map(|form| written(&form.to_string()))
            .collect();
        // Those it writes of in the primitive form, where its author may have
        // known no claim: the form is accepted all the same.
        let primitive: BTreeSet<String> = amiss
            .iter()
            .filter_map(|form| trees.get(*form))
            .flat_map(relations)
            .collect();
        let base: Hidden = base
            .into_iter()
            .filter(|(name, _)| !named.contains(bare(name)))
            .collect();
        // The ways each name is read, by what each leaves out, and those that
        // read one name otherwise.
        let mut ways: Vec<Hidden> = vec![base.clone()];
        let mut single: Vec<Hidden> = Vec::new();
        let mut several: BTreeSet<&str> = BTreeSet::new();
        let mut all = true;
        let reached = amiss.iter().filter(|_| self.guessing);
        let reached: Vec<_> = reached.map(|form| self.reached(at, *form)).collect();
        let of_one = |name: &str| -> Option<usize> {
            let mut reading = (0..reached.len()).filter(|form| reached[*form].contains(name));
            let form = reading.next()?;
            reading.next().is_none().then_some(form)
        };
        // The ways each form reads the names no other does.
        let mut beside: BTreeMap<usize, Vec<Hidden>> = BTreeMap::new();
        // The claims of each relation it writes of by none of their names.
        let mut unnamed: BTreeMap<&String, Hidden> = BTreeMap::new();
        for (name, claims) in known.relations().in_force() {
            if !named.contains(bare(name)) {
                for claim in claims {
                    if let Some(relation) = primitive.get(&claim.the) {
                        let of = unnamed.entry(relation).or_default();
                        of.insert((name.clone(), claim.told_by()));
                    }
                }
                continue;
            }
            if claims.len() > 1 {
                several.insert(bare(name));
            }
            let claims: Vec<String> = claims.iter().map(|claim| claim.told_by()).collect();
            let without = |hide: &dyn Fn(&String) -> bool| -> Hidden {
                let hidden = claims.iter().filter(|claim| hide(claim));
                hidden.map(|claim| (name.clone(), claim.clone())).collect()
            };
            let mut of_name = vec![without(&|_| false)];
            for shown in &claims {
                of_name.push(without(&|claim| claim != shown));
            }
            // Of a name the forms only read, some claim was known.
            if headed.contains(bare(name)) {
                of_name.push(without(&|_| true));
            }
            single.extend(
                of_name
                    .iter()
                    .map(|way| way.union(&base).cloned().collect()),
            );
            if claims.len() > 2 {
                for hidden in &claims {
                    of_name.push(without(&|claim| claim == hidden));
                }
            }
            let of_form = of_one(bare(name)).map(|form| {
                let ways = beside.entry(form);
                ways.or_insert_with(|| vec![Hidden::new()])
            });
            let ways = of_form.unwrap_or(&mut ways);
            all &= multiply(ways, &of_name);
        }
        // All of them were known, or none, or one alone; and none of any
        // relation, however many it writes of.
        if !unnamed.is_empty() {
            let every = unnamed.values().flatten().chain(&base);
            single.push(every.cloned().collect());
        }
        for of in unnamed.into_values() {
            let mut of_relation = vec![Hidden::new(), of.clone()];
            if of.len() > 1 {
                of_relation.extend(of.iter().map(|shown| {
                    let hidden = of.iter().filter(|claim| *claim != shown);
                    hidden.cloned().collect()
                }));
            }
            let alone = of_relation.iter();
            single.extend(alone.map(|way| way.union(&base).cloned().collect()));
            all &= multiply(&mut ways, &of_relation);
        }
        let most = beside.values().map(Vec::len).max().unwrap_or_default();
        let side_by_side: Vec<Hidden> = (0..most)
            .map(|nth| {
                let ways = beside
                    .values()
                    .filter_map(|ways| ways.get(nth).or(ways.first()));
                ways.flatten().cloned().collect()
            })
            .collect();
        if !side_by_side.is_empty() {
            all &= multiply(&mut ways, &side_by_side);
        }
        // Each claim of one name alone is always among them.
        if !all {
            ways.extend(single);
        }
        let combined = |form: &&usize| {
            let names = self.forms[at].get(**form).into_iter().flatten();
            !all && names.filter(|name| several.contains(name.as_str())).count() > 1
        };
        let more = amiss.iter().filter(combined).copied().collect();
        (ways, more)
    }

    /// The rules the branch `held` that forms in force come to, as
    /// `documents` were read, but those of the one at `but`.
    fn accounted(
        &self,
        documents: &[Checked],
        but: Option<usize>,
        held: &BTreeMap<Entity, bool>,
    ) -> BTreeSet<Entity> {
        let documents = documents.iter().enumerate();
        documents
            .filter(|(at, _)| Some(*at) != but)
            .flat_map(|(at, document)| {
                let taken = self.in_force(at, document, held);
                accounted_by(&document.landing, &taken, held)
            })
            .collect()
    }

    /// Of `ways` to read the document at `at`, those its author may have
    /// meant, each with its forms in force: the ones with the most, more than
    /// `now`, one for each set of rules the branch `held` that they come to.
    ///
    /// A form that keeps no rule is told by nothing on the branch.
    /// So it is meant as the ways say only where all of them say the same.
    fn meant(
        &self,
        at: usize,
        ways: Ways,
        held: &BTreeMap<Entity, bool>,
        now: &BTreeSet<usize>,
        relations: &Relations,
    ) -> Vec<Meant> {
        let mut best: Vec<Meant> = Vec::new();
        let mut rules: Vec<Vec<(usize, Entity)>> = Vec::new();
        for (hidden, read) in ways.read {
            let taken = self.in_force(at, &read, held);
            let most = best.first().map_or(now.len() + 1, |best| best.taken.len());
            if taken.len() < most {
                continue;
            }
            if taken.len() > most {
                best.clear();
                rules.clear();
            }
            let kept = read.landing.kept();
            let kept: Vec<_> = kept
                .filter(|(_, rule)| held.get(rule) == Some(&true))
                .map(|(form, rule)| (form, rule.clone()))
                .collect();
            // Those of its forms not in force yet that keep no rule.
            let silent = |landing: &Landing| -> BTreeSet<usize> {
                let kept: BTreeSet<usize> = landing.kept().map(|(form, _)| form).collect();
                let silent = taken.iter().filter(|form| !kept.contains(form));
                silent.filter(|form| !now.contains(form)).copied().collect()
            };
            let mut unsure = silent(&read.landing);
            unsure.retain(|form| ways.more.contains(form));
            match rules.iter().position(|rules| *rules == kept) {
                Some(same) => {
                    let meant = &mut best[same];
                    let mut differing = read.landing.unlike(&meant.landing);
                    // A shape is named by its attribute, and a form by what
                    // its author wrote.
                    let named = relations.in_force().filter(|(_, claims)| {
                        let mut claims = claims.iter();
                        claims.any(|claim| differing.contains(&claim.the))
                    });
                    let named: Vec<String> = named.map(|(name, _)| bare(name).into()).collect();
                    differing.extend(named);
                    let forms = silent(&read.landing).into_iter().filter(|form| {
                        let names = self.forms[at].get(*form);
                        names.is_some_and(|names| !names.is_disjoint(&differing))
                    });
                    meant.unsure.extend(forms);
                    // Of two that come to the same, the one that rests on
                    // fewer claims of others. Two documents that write one
                    // concept would else each be read by what the other's
                    // gives, and neither come into force first.
                    if meant.hidden.is_subset(&hidden) {
                        meant.hidden = hidden;
                        meant.landing = read.landing;
                    }
                }
                None => {
                    let meant = Meant {
                        hidden,
                        taken,
                        unsure,
                        landing: read.landing,
                    };
                    best.push(meant);
                    rules.push(kept);
                }
            }
        }
        let meant = best.into_iter().filter_map(|mut meant| {
            meant.taken.retain(|form| !meant.unsure.contains(form));
            (meant.taken.len() > now.len()).then_some(meant)
        });
        meant.collect()
    }

    /// The documents that give a name the one at `at` writes, or that a form
    /// of those writes that gives one, with all those names.
    ///
    /// Not of the names `own`.
    fn given_to(
        &self,
        at: usize,
        giving: &BTreeMap<String, BTreeSet<usize>>,
        own: &BTreeSet<String>,
    ) -> (BTreeSet<usize>, BTreeSet<String>) {
        let mut by = BTreeSet::new();
        let mut names: BTreeSet<String> = BTreeSet::new();
        let mut followed: BTreeSet<(usize, usize)> = BTreeSet::new();
        let mut reading: Vec<&String> = self.written[at].iter().collect();
        while let Some(name) = reading.pop() {
            // Many documents may write a name that many give.
            if own.contains(name) || !names.insert(name.clone()) {
                continue;
            }
            for giver in giving.get(name).into_iter().flatten() {
                by.insert(*giver);
                for form in self.gives(*giver, name) {
                    if followed.insert((*giver, form)) {
                        reading.extend(&self.forms[*giver][form]);
                    }
                }
            }
        }
        (by, names)
    }

    /// The forms of the document at `at` that may give `name`, which it
    /// gives: a concept gives the name it defines, and no form it does not
    /// write.
    fn gives(&self, at: usize, name: &str) -> Vec<usize> {
        let forms = &self.forms[at];
        let inferred = name.strip_prefix(INFERRED);
        let inferred = inferred.and_then(|name| name.strip_prefix('.'));
        let may = |form: &usize| match self.heads[at].get(*form) {
            Some(Some(head)) => !head.fires && (head.name == name || Some(&*head.name) == inferred),
            _ => forms[*form].contains(name),
        };
        let given: Vec<usize> = (0..forms.len()).filter(may).collect();
        match given.is_empty() {
            true => (0..forms.len()).collect(),
            false => given,
        }
    }
}

/// The ways to show one claim of each name that `shown` shows several of, the
/// first [`READINGS`] of them; none where it shows several of no name.
fn one_of_each(
    shown: &BTreeMap<String, BTreeSet<String>>,
) -> Vec<BTreeMap<String, BTreeSet<String>>> {
    let several = shown.iter().filter(|(_, told)| told.len() > 1);
    let mut ways = Vec::new();
    for (name, told) in several {
        if ways.is_empty() {
            ways.push(shown.clone());
        }
        let each = ways.iter().flat_map(|way| {
            told.iter().map(move |only| {
                let mut way = way.clone();
                way.insert(name.clone(), BTreeSet::from([only.clone()]));
                way
            })
        });
        ways = each.take(READINGS).collect();
    }
    ways
}

/// Have `ways` be each of them with each of `more`, but no more than
/// [`READINGS`], and say whether that is all.
fn multiply(ways: &mut Vec<Hidden>, more: &[Hidden]) -> bool {
    let mut each = Vec::new();
    for hidden in more {
        for way in &*ways {
            let way: Hidden = way.union(hidden).cloned().collect();
            if each.contains(&way) {
                continue;
            }
            if each.len() == READINGS {
                *ways = each;
                return false;
            }
            each.push(way);
        }
    }
    *ways = each;
    true
}

/// The rules the branch `held` that the forms `taken` come to by `landing`.
fn accounted_by(
    landing: &Landing,
    taken: &BTreeSet<usize>,
    held: &BTreeMap<Entity, bool>,
) -> Vec<Entity> {
    let kept = landing.kept();
    kept.filter(|(form, rule)| taken.contains(form) && held.get(*rule) == Some(&true))
        .map(|(_, rule)| rule.clone())
        .collect()
}

/// The forms of `document` refused for a name nothing declares, and for no
/// other reason.
fn undeclared(document: &Checked) -> BTreeSet<usize> {
    let mut missing = BTreeSet::new();
    let mut other = BTreeSet::new();
    for said in document.refusals() {
        if let Some(Segment::Item(form)) = said.path.first() {
            match &said.refusal {
                Some(Error::Undeclared(_) | Error::Unfounded(..)) => missing.insert(*form),
                _ => other.insert(*form),
            };
        }
    }
    missing.difference(&other).copied().collect()
}

/// A document told, by its text.
struct Text<'a> {
    text: Cow<'a, str>,
    /// What its forms come to by the rules about syntax of the branch.
    document: Document,
    /// Those, without what is said of each: that is facts, and on the branch.
    trees: Vec<Syntax>,
}

impl<'a> Text<'a> {
    fn of(text: impl Into<Cow<'a, str>>, document: Document) -> Self {
        let mut trees = document.read.trees.clone();
        crate::relate::take(&mut trees);
        Text {
            text: text.into(),
            document,
            trees,
        }
    }

    /// The forms as they are read.
    fn read(&self) -> &Parsed {
        &self.document.read
    }

    /// The forms that only write facts, take them back or ask.
    fn says(&self) -> BTreeSet<usize> {
        let says =
            |tree: &Syntax| matches!(tree.bare().applies(), Some("assert" | "retract" | "select"));
        let trees = self.trees.iter().enumerate();
        let says = trees.filter(|(_, tree)| says(tree));
        says.map(|(at, _)| at).collect()
    }

    /// Whether it has no form but claims.
    fn claims(&self) -> bool {
        let mut trees = self.trees.iter();
        trees.all(|tree| tree.bare().applies() == Some("concept"))
    }

    /// The names it claims.
    fn owned(&self) -> BTreeSet<String> {
        let name = |tree: &Syntax| {
            let head = tree.bare().operand()?.items.first()?;
            let name = match head {
                Syntax::Application(name, _) => name.as_label()?,
                name => name.as_label()?,
            };
            (tree.bare().applies() == Some("concept")).then(|| bare(name).to_string())
        };
        self.trees.iter().filter_map(name).collect()
    }

    /// The names each form writes, with the collection an entry in the primitive
    /// form may be of, and those a macro of the host writes in
    /// what it makes of the form by `words`, a form refused too as far as it
    /// was expanded. What a macro makes is told by the form alone, so a
    /// reading says it whatever else it was by.
    fn forms(&self, words: &Words) -> Vec<BTreeSet<String>> {
        let builtins: BTreeSet<&str> = words.builtins().map(bare).collect();
        let names = |tree: &Syntax| {
            let of = |tree: &Syntax| {
                let mut names = written(&tree.to_string());
                names.extend(relations(tree));
                names
            };
            let mut names = of(tree);
            if names.iter().any(|name| builtins.contains(name.as_str())) {
                let (steps, _) = words.walk(tree);
                names.extend(steps.iter().flat_map(|step| of(&step.form)));
            }
            names
        };
        self.trees.iter().map(names).collect()
    }

    /// What each form is told by, where it is a concept or an effect.
    fn heads(&self) -> Vec<Option<Head>> {
        self.trees.iter().map(head).collect()
    }
}

/// `name` as names that are taken for each other are the same: without the
/// colon it is written with, or the `!` or `*` it ends in.
fn bare(name: &str) -> &str {
    name.trim_start_matches(':').trim_end_matches(['!', '*'])
}

/// Every word `text` writes, the names among them.
fn written(text: &str) -> BTreeSet<String> {
    text.split(|at: char| at.is_whitespace() || "()[]{}\",".contains(at))
        .map(bare)
        .filter(|word| !word.is_empty())
        .map(str::to_string)
        .collect()
}

/// Whether `tree` is a rule, which concludes a name only where it is claimed.
fn is_rule(tree: &Syntax) -> bool {
    let word = tree.bare().applies();
    matches!(word, Some(WHILE | "deduce" | "induce" | rule::RULE))
}

/// What the rule `tree` writes: of a `deduce` that concludes several facts,
/// which is stored as a rule for each, what each of those writes too.
fn stored_apart(tree: &Syntax) -> Vec<BTreeSet<String>> {
    let every = written(&tree.to_string());
    let members = |tree: &Syntax, key: &str| -> Option<Vec<Syntax>> {
        let Some(Syntax::Map(entries)) = tree.bare().operand()?.items.first() else {
            return None;
        };
        let (_, set) = entries.iter().find(|(at, _)| member(at) == Some(key))?;
        Some(set.operand()?.items.clone())
    };
    let heads = members(tree, "assert").unwrap_or_default();
    let mut each = vec![every];
    if heads.len() > 1 {
        let when = members(tree, "when").unwrap_or_default();
        let when = when
            .iter()
            .flat_map(|premise| written(&premise.to_string()));
        let when: BTreeSet<String> = when.collect();
        each.extend(heads.iter().map(|head| &when | &written(&head.to_string())));
    }
    each
}

/// What the form `tree` is told by, where it is a concept or an effect.
fn head(tree: &Syntax) -> Option<Head> {
    let tree = tree.bare();
    let fires = match tree.applies() {
        Some(WHILE) => false,
        Some(rule::RULE) => true,
        _ => return None,
    };
    let operand = tree.operand()?;
    // Of a rule that writes, the command it reads, or else the first fact:
    // its parts stand in any order.
    let read = || {
        let facts = operand.items.iter().filter(|part| part.applies().is_none());
        let facts = facts.filter_map(|part| Some((part, part.operand()?.items.first()?)));
        let facts = facts.filter_map(|(part, name)| Some((part, name.as_label()?)));
        let mut facts = facts.collect::<Vec<_>>().into_iter();
        let first = facts.clone().next();
        facts.find(|(_, name)| name.ends_with('!')).or(first)
    };
    let head = match fires {
        true => read()?.0,
        false => operand.items.first()?,
    };
    let parts = head.operand()?;
    let whole = parts.items.iter().all(|value| match value {
        // A record is a map of keywords.
        Syntax::Map(entries) => entries
            .iter()
            .all(|(key, _)| matches!(key, Syntax::Reference(_))),
        _ => true,
    });
    Some(Head {
        name: bare(parts.items.first()?.as_label()?).to_string(),
        fires,
        whole,
    })
}

/// Set aside the forms `restless`, each by its document of `texts` and its
/// place there, that still give other than they did a round earlier, and
/// say whether there was one. One that only reads such a form, and that no
/// other of them reads, changes for what it reads and is left.
fn unsettled(restless: &BTreeSet<(usize, usize)>, texts: &[Text<'_>], aside: &mut [Aside]) -> bool {
    let mut forms: BTreeMap<(usize, usize), (Option<Syntax>, String)> = restless
        .iter()
        .filter(|(document, form)| !aside[*document].contains_key(form))
        .map(|(document, form)| {
            let tree = texts[*document].trees.get(*form).cloned();
            let said = tree.as_ref().map(ToString::to_string).unwrap_or_default();
            ((*document, *form), (tree, said))
        })
        .collect();
    loop {
        let read: BTreeMap<(usize, usize), BTreeSet<String>> = forms
            .iter()
            .map(|(at, (_, said))| (*at, written(said)))
            .collect();
        let causes: BTreeSet<(usize, usize)> = forms
            .iter()
            .filter(|(at, (tree, _))| {
                tree.as_ref().and_then(declares).is_some_and(|name| {
                    let mut others = read.iter().filter(|(other, _)| other != at);
                    others.any(|(_, read)| read.contains(bare(name)))
                })
            })
            .map(|(at, _)| *at)
            .collect();
        if causes.is_empty() || causes.len() == forms.len() {
            break;
        }
        forms.retain(|at, _| causes.contains(at));
    }
    for ((document, at), (tree, said)) in &forms {
        let error = Error::Unsupported(format!(
            "{said}, read with the other documents of the branch, does not come to one meaning"
        ));
        let mut diagnostic = Diagnostic::refused(tree.clone(), vec![Segment::Item(*at)], error);
        diagnostic.span = diagnostic.place(&texts[*document].read().written);
        aside[*document].insert(*at, vec![diagnostic]);
    }
    !forms.is_empty()
}

/// Say of each form of `documents` refused for a relation nothing
/// declares, where a form set aside defines it, which form it began with
/// and why ([`Error::Unfounded`]): the first in the chain refused for
/// another reason. Of several, the least by its form, whatever the order
/// of the documents.
fn founded(documents: &mut [Checked], texts: &[Text<'_>]) {
    /// The form each name is defined by, and what it was refused for.
    type Refused = BTreeMap<String, BTreeSet<(String, String, Option<String>)>>;
    let undeclared = |said: &Diagnostic| match &said.refusal {
        Some(Error::Undeclared(name)) => Some(name.clone()),
        _ => None,
    };
    let any = |document: &Checked| {
        let mut refused = document.refusals();
        refused.any(|said| undeclared(said).is_some())
    };
    if !documents.iter().any(any) {
        return;
    }
    let mut refused = Refused::new();
    for (document, text) in documents.iter().zip(texts) {
        let trees = &text.trees;
        for said in document.refusals() {
            let Some(Segment::Item(at)) = said.path.first() else {
                continue;
            };
            if let Some(tree) = trees.get(*at)
                && let Some(name) = declares(tree)
            {
                refused.entry(bare(name).to_string()).or_default().insert((
                    tree.to_string(),
                    said.message.clone(),
                    undeclared(said),
                ));
            }
        }
    }
    let cause = |name: &str| {
        let mut seen = BTreeSet::new();
        let mut reading = BTreeSet::from([bare(name).to_string()]);
        let mut causes = BTreeSet::new();
        while let Some(name) = reading.pop_first() {
            if !seen.insert(name.clone()) {
                continue;
            }
            for (form, why, through) in refused.get(&name).into_iter().flatten() {
                match through {
                    Some(name) if refused.contains_key(bare(name)) => {
                        reading.insert(bare(name).to_string());
                    }
                    _ => {
                        causes.insert((form.clone(), why.clone()));
                    }
                }
            }
        }
        causes.pop_first()
    };
    for document in documents {
        for said in &mut document.diagnostics {
            if let Some(name) = undeclared(said)
                && let Some((form, why)) = cause(&name)
            {
                let error = Error::Unfounded(name, form, why);
                said.message = error.to_string();
                said.refusal = Some(error);
            }
        }
    }
}

/// The name that `tree`, a claim, a view or a rule, would have others read.
fn declares(tree: &Syntax) -> Option<&str> {
    let tree = tree.bare();
    let head = tree.operand()?.items.first()?;
    match tree.applies()? {
        "concept" => match head {
            Syntax::Application(name, _) => name.as_label(),
            name => name.as_label(),
        },
        WHILE => head.operand()?.items.first()?.as_label(),
        HTML => head.operand()?.items.first()?.as_label(),
        _ => None,
    }
}

/// Set aside each form of `document` refused now that was in force by
/// `landing`, what the document gave the round before, or that the compiler
/// refused, and say whether there was one.
fn clashing(document: &Checked, landing: &Landing, aside: &mut Aside) -> bool {
    let now = &document.landing;
    let clashing: Vec<usize> = now
        .refused
        .iter()
        .filter(|at| !aside.contains_key(at))
        .filter(|at| {
            now.uncompiled.contains(at) || (landing.forms > 0 && !landing.refused.contains(at))
        })
        .copied()
        .collect();
    for at in &clashing {
        let said = document
            .refusals()
            .filter(|refused| refused.path.first() == Some(&Segment::Item(*at)))
            .cloned()
            .collect();
        aside.insert(*at, said);
    }
    !clashing.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;
    use dialog_peer::helpers::test_session_with_peer;

    /// `texts` where no rule about syntax takes a form of them.
    fn plain<'a>(texts: &[&'a str]) -> Vec<Text<'a>> {
        let plain = |text: &&'a str| Text::of(*text, Document::plain(read(text).0));
        texts.iter().map(plain).collect()
    }

    /// The rounds `texts` take to come to rest, and how many forms are set
    /// aside or refused.
    fn rounds(texts: &[String]) -> Result<(usize, usize), Error> {
        let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
        let texts = plain(&texts);
        let mut aside = vec![Aside::new(); texts.len()];
        let before = Analyzer::new()?;
        let mut readings = Readings::new(&before, Vec::new(), &texts);
        let settled = settle(&mut readings, &mut aside, &BTreeSet::new(), None);
        let refused = settled
            .documents
            .iter()
            .map(|document| document.landing.refused.len())
            .sum();
        Ok((settled.rounds, refused))
    }

    /// The claims of `names`, each under an attribute of its own.
    fn claimed(names: impl IntoIterator<Item = String>) -> String {
        let claims = names
            .into_iter()
            .map(|name| format!("(concept :{name} :the app.{name} :as any)"));
        claims.collect::<Vec<_>>().join("\n")
    }

    /// A rule is read by the claims of the names it writes, and not by the
    /// rules that conclude them. So a chain of documents each reading the one
    /// before takes the same few rounds however long it is, told backwards
    /// too.
    #[dialog_common::test]
    fn it_takes_no_more_rounds_for_a_longer_chain() -> Result<(), Error> {
        for length in [2, 10, 30] {
            let mut chain = vec![claimed((0..length).map(|at| format!("x/c{at}")))];
            for at in 1..length {
                chain.push(format!(
                    "(rule (deduce (?t :x/c{at} ?n)) (?t :x/c{} ?n))",
                    at - 1
                ));
            }
            chain.reverse();
            assert_eq!(rounds(&chain)?, (2, 0), "{length} documents");
        }
        Ok(())
    }

    /// A rule about syntax changes nothing of how often a chain is read,
    /// whether or not a link uses its word: each link when it is told, when
    /// what it reads comes to be in force, and no more.
    #[dialog_common::test]
    async fn it_reads_a_document_again_only_for_what_it_reads() -> anyhow::Result<()> {
        let mut texts = vec![
            claimed((0..30).map(|at| format!("x/c{at}"))),
            "(concept :x/said :the app.x/said :as text)".to_string(),
            r#"(rule (deduce (?form :syntax-expansion* `(assert (?t :x/said "it"))))
                (?form :syntax-form `(app/say ?t)))"#
                .to_string(),
        ];
        for at in 1..30 {
            let said = if at % 2 == 0 { "(app/say :me/it)" } else { "" };
            texts.push(format!(
                "(rule (deduce (?t :x/c{at} ?n)) (?t :x/c{} ?n)) {said}",
                at - 1
            ));
        }
        let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
        let before = Analyzer::new()?;
        let (env, _) = test_session_with_peer().await;
        let parsed = texts.iter().map(|text| read(text).0).collect();
        let (made, marked) = documents(&before, parsed, StoredRules::None, &env).await?;
        let made = texts.iter().zip(made);
        let read: Vec<_> = made.map(|(text, made)| Text::of(*text, made)).collect();
        let mut readings = Readings::new(&before, marked, &read);
        let mut aside = vec![Aside::new(); texts.len()];
        let settled = settle(&mut readings, &mut aside, &BTreeSet::new(), None);
        for (text, document) in texts.iter().zip(&settled.documents) {
            assert!(document.refusals().next().is_none(), "{text}");
        }
        assert!(
            read[4]
                .trees
                .iter()
                .any(|tree| tree.applies() == Some("assert"))
        );
        for (text, times) in texts.iter().zip(&readings.times).skip(3) {
            assert!(*times <= 3, "{text}: read {times} times");
        }
        Ok(())
    }

    /// A concept that one document defines by reading it within a record and
    /// another by a plain value comes to rest, and every form is in force.
    #[dialog_common::test]
    fn it_comes_to_rest_where_a_concept_reads_itself_in_a_record() -> Result<(), Error> {
        let nested = "(rule (deduce (?t :x/a {:left ?n})) (?t :x/a ?n))";
        let texts = [
            nested,
            "(rule (deduce (?t :x/b ?n)) (?t :x/a ?n))\n(rule (deduce (?t :x/a {:left ?n})) (?t :x/b ?n))",
            "(rule (deduce (?t :x/a ?n)) (?t :x/z ?n))",
            "(concept :x/z :the app.x/z :as integer) (concept :x/a :the app.x/a :as any)
             (concept :x/b :the app.x/b :as any)",
        ];
        let (rounds, refused) = rounds(&texts.map(String::from))?;
        assert_eq!(refused, 0);
        assert!(rounds < 6, "{rounds}");
        Ok(())
    }

    /// Of the forms that go on changing, those that the others read are set
    /// aside and said, and one that only reads them is left.
    #[dialog_common::test]
    fn it_sets_aside_what_does_not_come_to_rest() -> Result<(), Error> {
        let one = "(view/html (?t :x/a [:p ?n]) (?t :x/b ?n))";
        let other = "(view/html (?t :x/b [:p ?n]) (?t :x/a ?n))";
        let texts = [one, other, "(view/html (?t :x/c [:p ?n]) (?t :x/a ?n))"];
        let mut aside = vec![Aside::new(); texts.len()];
        let restless = (0..texts.len()).map(|at| (at, 0)).collect();
        let read = plain(&texts);
        assert!(unsettled(&restless, &read, &mut aside));
        for (text, aside) in [one, other].iter().zip(&aside) {
            assert!(
                matches!(&aside[&0][0].refusal, Some(Error::Unsupported(why)) if why.starts_with(text)),
                "{aside:?}"
            );
        }
        assert!(aside[2].is_empty(), "{:?}", aside[2]);
        assert!(!unsettled(&restless, &read, &mut {
            let mut every = aside.clone();
            every[2].insert(0, Vec::new());
            every
        }));
        Ok(())
    }

    /// A form that reads what a view set aside defines says where that began
    /// and why, and never that its author should declare the name again. What
    /// reads a claimed name is in force, though the rule that concludes it is
    /// set aside.
    #[dialog_common::test]
    fn it_names_the_clash_that_a_form_set_aside_begins_with() -> Result<(), Error> {
        let mut texts = vec![
            "(concept :both/n :the app.one/n :as text)".to_string(),
            "(concept :both/n :the app.two/n :as text)".to_string(),
            claimed(
                (1..10)
                    .map(|at| format!("x/c{at}"))
                    .chain(["x/other".into()]),
            ),
            "(view/html (?t :x/c0 [:p ?n]) (?t :both/n ?n))".to_string(),
        ];
        for at in 1..10 {
            texts.push(format!(
                "(rule (deduce (?t :x/c{at} ?n)) (?t :x/c{} ?n))",
                at - 1
            ));
        }
        texts.push("(rule (deduce (?t :x/other ?n)) (?t :x/nowhere ?n))".to_string());
        for _ in 0..2 {
            let borrowed: Vec<&str> = texts.iter().map(String::as_str).collect();
            let before = Analyzer::new()?;
            let mut aside = vec![Aside::new(); texts.len()];
            let settled = settle(
                &mut Readings::new(&before, Vec::new(), &plain(&borrowed)),
                &mut aside,
                &BTreeSet::new(),
                None,
            );
            for (text, document) in texts.iter().zip(&settled.documents) {
                let said: Vec<&Error> = document
                    .refusals()
                    .filter_map(|said| said.refusal.as_ref())
                    .collect();
                let expected = match text {
                    text if text.contains(" :the ") => said.is_empty(),
                    text if text.contains(":both/n") => {
                        matches!(said[..], [Error::Several(..)])
                    }
                    text if text.contains("nowhere") => {
                        matches!(said[..], [Error::Undeclared(name)] if name == ":x/nowhere")
                    }
                    text if !text.contains(":x/c0") => said.is_empty(),
                    _ => matches!(said[..], [Error::Unfounded(name, form, why)]
                        if name == ":x/c0"
                            && form == "(view/html (?t :x/c0 [:p ?n]) (?t :both/n ?n))"
                            && why.contains("(?t :both/n ?n) fits more than one definition")),
                };
                assert!(expected, "{text}: {said:?}");
            }
            texts.reverse();
        }
        Ok(())
    }

    /// A concept that another replica defines for a name one claims derives
    /// into that claim, whoever wrote either, and the forms beside the claim
    /// that read it are in force: none is refused for what the concept would
    /// have declared had the claim not been there.
    #[dialog_common::test]
    async fn it_reads_a_concept_beside_the_claim_written_for_it() -> anyhow::Result<()> {
        let texts = [
            "(concept :x/n :the app.x/n :as text)
             (concept :x/z :the app.x/z :as text)
             (concept :x/out :the app.x/out :as text)
             (concept :x/c :the app.x/c :as text)
             (rule (deduce (?t :x/out ?v)) (?t :x/n ?v))",
            "(rule (deduce (?t :x/c ?v)) (?t :x/n ?v))",
            "(rule (deduce (?t :x/n ?v)) (?t :x/z ?v))",
            "(rule (deduce (?t :x/n ?v)) (?t :x/c ?v))",
        ];
        for order in [[0, 1, 2, 3], [3, 2, 1, 0], [2, 0, 3, 1]] {
            let texts = order.map(|at| texts[at]);
            let (analyzer, said) = told(&texts, false).await?;
            assert!(said.iter().all(|(_, said)| said.is_empty()), "{said:?}");
            assert_eq!(analyzer.relations().claims("x/n").len(), 1);
        }
        Ok(())
    }

    /// A document of a few forms over a few names, so that several claim,
    /// define and read the same ones.
    fn document(rng: &mut impl FnMut(usize) -> usize, macros: bool) -> String {
        const NAMES: [&str; 5] = ["a/x", "a/y", "b/x", "b/y*", "b/z"];
        const TYPES: [&str; 3] = ["text", "integer", "any"];
        let mut text = String::new();
        for _ in 0..1 + rng(4) {
            let (name, other) = (NAMES[rng(5)], NAMES[rng(5)]);
            let (one, two) = (TYPES[rng(3)], ["one", "two"][rng(2)]);
            text += &match rng(if macros { 14 } else { 11 }) {
                0..=2 => format!(
                    "(concept :{name} :the app.{two}/{} :as {one})",
                    name.replace(['/', '*'], "")
                ),
                3 | 4 => format!("(rule (deduce (?t :{name} ?n)) (?t :{other} ?n))"),
                5 => format!("(rule (deduce (?t :{name} {{:left ?n}})) (?t :{other} ?n))"),
                6 => format!("(rule (deduce (?t :{name} ?n)) (?t :{other} ({one} ?n)))"),
                7 => format!("(select (?t :{name} ?n))"),
                8 => format!(
                    "(deduce {{:when #{{(?t :{other} ?n)}} :assert #{{(:memory claim-one {{:the :app.{two}/{} :of ?t :is {}}})}}}})",
                    name.replace(['/', '*'], ""),
                    ["7", "?n", "\"s\""][rng(3)]
                ),
                9 => format!("(concept :k/{two} :the app.{two} :as {{text {one}}})"),
                10 => format!(
                    "(deduce {{:when #{{(:memory claim-one {{:the :app.{two}/{} :of ?t :is ?n}})}} :assert #{{(?t :{other} ?n)}}}})",
                    name.replace(['/', '*'], "")
                ),
                11 => format!(
                    "(rule (deduce (?form :syntax-expansion* `(rule (deduce (?t :{name} ?n)) (?t :{other} ?n)))) (?form :syntax-form `(app/both ?t ?n)))"
                ),
                12 => format!(
                    "(concept :app/v :the app.app/v :as {{:html any}})\n(view/html (?t :app/v [:p ?n]) (?t :{name} ?n))"
                ),
                _ => "(app/both ?t ?n)".to_string(),
            };
            text.push('\n');
        }
        text
    }

    /// What is said of each document, by its text.
    type Said = Vec<(String, Vec<String>)>;

    /// What reading `texts` comes to: what is in force, and what is said.
    async fn told(texts: &[&str], whole: bool) -> anyhow::Result<(Analyzer, Said)> {
        let before = Analyzer::new()?;
        let (env, _) = test_session_with_peer().await;
        let parsed: Vec<Parsed> = texts.iter().map(|text| read(text).0).collect();
        let (made, marked) = documents(&before, parsed.clone(), StoredRules::None, &env).await?;
        let made = texts.iter().zip(made);
        let read: Vec<_> = made.map(|(text, made)| Text::of(*text, made)).collect();
        let mut readings = Readings::new(&before, marked, &read);
        readings.whole = whole;
        let mut aside = vec![Aside::new(); texts.len()];
        // As `landed` does, go on from the forms of no author's word.
        let ahead = Ahead::wordless(&before, texts, &parsed).filter(|_| !whole);
        if let Some((ahead, same)) = ahead {
            let mut ahead = Readings::new(&before, Vec::new(), &ahead);
            settle(&mut ahead, &mut aside.clone(), &BTreeSet::new(), None);
            readings.after(Some(ahead.earlier(same)));
        }
        let settled = settle(&mut readings, &mut aside, &BTreeSet::new(), None);
        let mut said: Said = texts
            .iter()
            .zip(settled.documents.iter().zip(&read))
            .map(|(text, (document, read))| {
                let document = read.document.told(document.clone());
                let said = document.diagnostics.iter().map(|said| said.message.clone());
                (text.to_string(), said.collect())
            })
            .collect();
        said.sort();
        Ok((settled.analyzer, said))
    }

    /// Documents of random forms over a few names come to one state in
    /// whatever order they are told, and reading each by the documents that
    /// give what it names comes to what reading it by all of them does.
    #[dialog_common::test]
    async fn it_reads_by_what_is_named_as_by_all_in_any_order() -> anyhow::Result<()> {
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut rng = |below: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            ((state >> 11) % below as u64) as usize
        };
        let plain = Analyzer::new()?;
        let (mut refused, mut taken, mut expanded, mut reordered) = (0, 0, 0, 0);
        for round in 0..160 {
            let macros = round % 3 == 0;
            let texts: Vec<String> = (0..2 + rng(4))
                .map(|_| document(&mut rng, macros))
                .collect();
            let mut texts: Vec<&str> = texts.iter().map(String::as_str).collect();
            let told_first = texts.clone();
            let (known, said) = told(&texts, false).await?;
            let (all, all_said) = told(&texts, true).await?;
            assert_eq!(said, all_said, "{texts:#?}");
            assert_eq!(known.relations(), all.relations(), "{texts:#?}");
            expanded += usize::from(
                texts.iter().any(|text| text.contains(":syntax-form"))
                    && known.relations() != plain.relations(),
            );
            refused += said.iter().filter(|(_, said)| !said.is_empty()).count();
            taken += said.iter().filter(|(_, said)| said.is_empty()).count();
            // The order decides one thing: of two views the later stands. So
            // those keep their order, and all else is told the other way
            // around.
            let words = |text: &&str| text.contains("view/html");
            let mut kept: Vec<&str> = texts.iter().filter(|text| words(text)).copied().collect();
            texts.reverse();
            for text in texts.iter_mut().rev().filter(|text| words(text)) {
                *text = kept.pop().unwrap_or(*text);
            }
            reordered += usize::from(macros && texts != told_first);
            let (other, other_said) = told(&texts, false).await?;
            assert_eq!(said, other_said, "{texts:#?}");
            assert_eq!(known.relations(), other.relations(), "{texts:#?}");
        }
        assert!(
            refused > 10 && taken > 10 && expanded > 2 && reordered > 5,
            "{refused} {taken} {expanded} {reordered}"
        );
        Ok(())
    }
}
