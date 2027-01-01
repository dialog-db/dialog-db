//! Works a recursion out again from the values its reads elect.
//!
//! The rounds of a recursion hand every candidate of a relation on: which one
//! a read of one value elects is not known before all of them are there. So a
//! rule may have concluded something from a candidate that lost, and what it
//! concluded stands beside what the winner gives, as new or newer. Once the
//! rounds are over, the cells (a relation of one thing) are therefore settled
//! in the order they read each other: a cell once all it reads is settled, by
//! the one of its candidates that an election chooses, and only from that one
//! what others read of it is concluded.
//!
//! Cells may read each other round in a ring, and there none comes first. The
//! newest candidate that rests on settled cells alone is then settled before
//! the others, and the rest follows from it. That order is one of the rules and
//! the facts, and not of how they arrived, so every replica comes to the same.
//!
//! What follows may bring a cell of the ring a newer candidate than the one it
//! was settled by: a rule that reads its own relation by way of another
//! concept concludes one from facts that are newer. So the ring is worked out
//! again with that one chosen, and comes to it where every cell then stands by
//! what an election chooses among all its candidates. Where no such choice is
//! found, the first one stands. What is concluded outside a ring waits for it
//! ([`Trial`]).
//!
//! A rule that rewrites the value it reads concludes another candidate of the
//! cell it read, and reads each of them; which one stands is for the election
//! ([`rank_successions`]).
//!
//! Where no cell that another reads has several candidates, nothing is done.

use super::*;
use crate::concept::query::exit::Exiting;
use crate::session::dependencies::components;

/// The cell a row is of: its concept, and what names the cell in it
/// ([`cell_of`]).
type Cell = (Entity, Vec<u8>);

/// Whether a rule of `members` reads one value of what they conclude.
pub(super) fn elects(members: &BTreeMap<Entity, Member>) -> bool {
    let mut rules = members.values().flat_map(|member| &member.rules);
    rules.any(|split| (0..split.occurrences.len()).any(|index| reads_one(split, index)))
}

/// Whether `split` elects one value of the cell it reads at `index`.
fn reads_one(split: &SplitRule, index: usize) -> bool {
    let read = split.occurrences[index].predicate.attribute_field();
    read.is_some_and(|(_, field)| Election::of(field).elects())
}

/// What names the cell of `row`, one of `descriptor`: all but the value of a
/// relation. Of any other concept each row is one, but where a type reads
/// several numbers as one and so tells no rows apart.
fn cell_of(descriptor: &ConceptDescriptor, row: &Row) -> Vec<u8> {
    match descriptor.attribute_field() {
        Some((value, _)) => key_of(row.iter().filter(|(operand, _)| *operand != value)),
        None if reads_several(descriptor) => {
            key_of(row.iter().filter(|(operand, _)| *operand == THIS))
        }
        None => row_key(row),
    }
}

/// Drops the candidates among `rows`, whose value is the operand `value`, that
/// a ring of cells passed over, of each cell that has another. One that has
/// none is read through a type that the values the ring handed on are not of.
pub(crate) fn keep_handed_on(rows: &mut Vec<Answer>, value: &str) {
    if !rows.iter().any(|answer| answer.passed_over) {
        return;
    }
    let cell = |row: &Row| key_of(row.iter().filter(|(operand, _)| *operand != value));
    let handed_on = rows.iter().filter(|answer| !answer.passed_over);
    let handed_on: HashSet<Vec<u8>> = handed_on.map(|answer| cell(&answer.row)).collect();
    rows.retain(|answer| !answer.passed_over || !handed_on.contains(&cell(&answer.row)));
}

/// The rows of each relation a value of which a recursion elects, by their
/// cell.
#[derive(Clone, Debug, Default)]
pub(super) struct Cells {
    /// The operand that holds the value of each such relation.
    values: BTreeMap<Entity, String>,
    rows: HashMap<Cell, BTreeSet<Key>>,
    /// The cells with several rows.
    several: BTreeSet<Cell>,
}

impl Cells {
    /// Those `members` elect a value of, with no rows yet.
    pub(super) fn of(members: &BTreeMap<Entity, Member>) -> Self {
        let mut cells = Self::default();
        for split in members.values().flat_map(|member| &member.rules) {
            for (index, concept) in split.reads.iter().enumerate() {
                let read = split.occurrences[index].predicate.attribute_field();
                if let Some((value, _)) = read.filter(|_| reads_one(split, index)) {
                    cells.values.insert(concept.clone(), value.to_string());
                }
            }
        }
        cells
    }

    fn cell(&self, concept: &Entity, row: &Row) -> Option<Cell> {
        let value = self.values.get(concept)?;
        let named = row.iter().filter(|(operand, _)| *operand != value);
        Some((concept.clone(), key_of(named)))
    }

    pub(super) fn add(&mut self, concept: &Entity, key: &Key, row: &Row) {
        if let Some(cell) = self.cell(concept, row) {
            let rows = self.rows.entry(cell.clone()).or_default();
            rows.insert(key.clone());
            if rows.len() > 1 {
                self.several.insert(cell);
            }
        }
    }

    pub(super) fn remove(&mut self, concept: &Entity, key: &Key, row: &Row) {
        if let Some(cell) = self.cell(concept, row)
            && let Some(rows) = self.rows.get_mut(&cell)
        {
            rows.remove(key);
            if rows.len() < 2 {
                self.several.remove(&cell);
            }
            if rows.is_empty() {
                self.rows.remove(&cell);
            }
        }
    }
}

/// One way the cycle elects a value of a relation.
struct View {
    concept: Entity,
    predicate: ConceptDescriptor,
    layers: LayersRead,
}

impl View {
    /// The candidates among `held` it finds.
    fn finds<'t>(&self, held: impl Iterator<Item = &'t Held>) -> Vec<Answer> {
        let finding = Finding {
            layers: self.layers.clone(),
            binds: layer_slot(&self.predicate).is_some(),
        };
        held.flat_map(|held| finding.each(held))
            .map(|(_, answer)| answer)
            .collect()
    }

    /// The one it elects of `candidates`, in each layer where it binds that.
    fn elect(&self, candidates: Vec<Answer>) -> Result<Vec<Answer>, EvaluationError> {
        let exiting = Exiting::Elected {
            stored: true,
            lens: self.layers.lens().cloned(),
        };
        exiting.take(candidates, &self.predicate)
    }
}

/// How a candidate ranks among those of other cells: as an election would
/// rank it among those of its own.
type Rank = (Option<Standing>, bool, Option<RuleSource>, [u8; 32]);

/// The cells whose candidates may rest on one that lost.
#[derive(Default)]
struct Suspects {
    ids: HashMap<Cell, usize>,
    cells: Vec<Cell>,
    /// The cells that read each, and whether they elect its value.
    readers: Vec<BTreeMap<usize, bool>>,
    /// The cells of which a rule reads one candidate to conclude another.
    rewritten: BTreeSet<Cell>,
}

impl Suspects {
    fn add(&mut self, cell: &Cell) -> (usize, bool) {
        if let Some(id) = self.ids.get(cell) {
            return (*id, false);
        }
        let id = self.cells.len();
        self.ids.insert(cell.clone(), id);
        self.cells.push(cell.clone());
        self.readers.push(BTreeMap::new());
        (id, true)
    }

    /// These, numbered in the order of their names, which is the same however
    /// they were come by.
    fn in_order(self) -> Self {
        let mut named: Vec<usize> = (0..self.cells.len()).collect();
        named.sort_by(|one, other| self.cells[*one].cmp(&self.cells[*other]));
        let mut place = vec![0; named.len()];
        for (at, id) in named.iter().enumerate() {
            place[*id] = at;
        }
        let cells: Vec<Cell> = named.iter().map(|id| self.cells[*id].clone()).collect();
        let readers = |id: &usize| {
            let readers = self.readers[*id].iter();
            readers
                .map(|(reader, one)| (place[*reader], *one))
                .collect()
        };
        Suspects {
            ids: cells.iter().cloned().zip(0..).collect(),
            readers: named.iter().map(readers).collect(),
            cells,
            rewritten: self.rewritten,
        }
    }
}

/// The cells of `suspects` in the order they are settled.
struct Order {
    /// The ring each cell is in: one of its own for nearly all.
    ring: Vec<usize>,
    members: Vec<BTreeSet<usize>>,
    /// Whether a cell of the ring elects the value of another.
    elects: Vec<bool>,
    /// The rings that read cells of each.
    readers: Vec<BTreeSet<usize>>,
    /// How many others, not settled yet, a ring reads cells of. One is once
    /// all its cells are: until then what a cell settled in it says may still
    /// come to stand newer.
    outside: Vec<usize>,
    /// How many cells of its own ring, not settled yet, a cell reads, and the
    /// cells of each ring, not settled either, that read none.
    inside: Vec<usize>,
    ready: Vec<BTreeSet<usize>>,
    /// The rings that rest on settled cells alone and are not settled.
    open: BTreeSet<usize>,
    /// The rings in which cells elect that are settled, and what they came to
    /// is not looked at yet.
    done: BTreeSet<usize>,
    /// Whether others may read what a ring came to.
    released: Vec<bool>,
    /// The candidates to choose among in each ring in which cells elect.
    ranked: Vec<BTreeSet<(Rank, usize)>>,
    rank: Vec<Option<Rank>>,
    settled: Vec<bool>,
}

impl Order {
    fn of(suspects: &Suspects) -> Self {
        let cells = suspects.cells.len();
        let next: Vec<Vec<usize>> = suspects
            .readers
            .iter()
            .map(|readers| readers.keys().copied().collect())
            .collect();
        let ring = components(&next);
        let rings = ring.iter().max().map_or(0, |last| last + 1);
        let mut order = Order {
            members: vec![BTreeSet::new(); rings],
            elects: vec![false; rings],
            readers: vec![BTreeSet::new(); rings],
            outside: vec![0; rings],
            inside: vec![0; cells],
            ready: vec![BTreeSet::new(); rings],
            open: BTreeSet::new(),
            done: BTreeSet::new(),
            released: vec![false; rings],
            ranked: vec![BTreeSet::new(); rings],
            rank: vec![None; cells],
            settled: vec![false; cells],
            ring,
        };
        for (cell, readers) in suspects.readers.iter().enumerate() {
            let ring = order.ring[cell];
            order.members[ring].insert(cell);
            for (reader, one) in readers {
                match order.ring[*reader] == ring {
                    true => {
                        order.inside[*reader] += 1;
                        order.elects[ring] |= one;
                    }
                    false => {
                        order.readers[ring].insert(order.ring[*reader]);
                    }
                }
            }
        }
        for reader in order.readers.iter().flatten() {
            order.outside[*reader] += 1;
        }
        for (cell, reads) in order.inside.iter().enumerate() {
            if *reads == 0 {
                order.ready[order.ring[cell]].insert(cell);
            }
        }
        let open = (0..rings).filter(|ring| order.outside[*ring] == 0);
        order.open = open.collect();
        order
    }

    /// Whether the candidates of `cell` are chosen among by their rank.
    fn ranks(&self, cell: usize) -> bool {
        self.elects[self.ring[cell]] && !self.settled[cell]
    }

    /// Ranks `cell` by the newest of its candidates, one of which now ranks
    /// as `rank`.
    fn rank(&mut self, cell: usize, rank: Rank) {
        let ranked = &mut self.ranked[self.ring[cell]];
        let before = self.rank[cell].take();
        let newest = match before {
            Some(before) => {
                ranked.remove(&(before.clone(), cell));
                before.max(rank)
            }
            None => rank,
        };
        ranked.insert((newest.clone(), cell));
        self.rank[cell] = Some(newest);
    }

    /// The cells to settle next, once nothing more follows from those that
    /// are.
    fn next(&mut self, suspects: &Suspects) -> Vec<usize> {
        let mut next = Vec::new();
        for ring in &self.open {
            let left = self.members[*ring].iter().copied();
            if !self.elects[*ring] {
                next.extend(left);
                continue;
            }
            let ready = &self.ready[*ring];
            if !ready.is_empty() {
                next.extend(ready);
                continue;
            }
            match self.ranked[*ring].last() {
                Some((_, cell)) => next.push(*cell),
                // Nothing is left to come to any of them.
                None => next.extend(left),
            }
        }
        for cell in &next {
            self.settle(*cell, &suspects.readers[*cell]);
        }
        next
    }

    fn settle(&mut self, cell: usize, readers: &BTreeMap<usize, bool>) {
        self.settled[cell] = true;
        let ring = self.ring[cell];
        if let Some(rank) = self.rank[cell].take() {
            self.ranked[ring].remove(&(rank, cell));
        }
        for reader in readers.keys() {
            if self.ring[*reader] == ring {
                self.inside[*reader] -= 1;
                if self.inside[*reader] == 0 && !self.settled[*reader] {
                    self.ready[ring].insert(*reader);
                }
            }
        }
        self.ready[ring].remove(&cell);
        self.members[ring].remove(&cell);
        if !self.members[ring].is_empty() {
            return;
        }
        self.open.remove(&ring);
        match self.elects[ring] {
            true => {
                self.done.insert(ring);
            }
            false => self.release(ring),
        }
    }

    /// Lets others read what `ring` came to.
    fn release(&mut self, ring: usize) {
        self.released[ring] = true;
        for reader in &self.readers[ring] {
            self.outside[*reader] -= 1;
            if self.outside[*reader] == 0 {
                self.open.insert(*reader);
            }
        }
    }

    /// Whether what `ring` comes to may still be another.
    fn holds(&self, ring: usize) -> bool {
        self.elects[ring] && !self.released[ring]
    }

    /// Takes `ring`, whose cells are `cells`, as one that nothing of is
    /// settled.
    fn reopen(&mut self, ring: usize, cells: &[usize], suspects: &Suspects) {
        self.members[ring] = cells.iter().copied().collect();
        self.ranked[ring].clear();
        self.ready[ring].clear();
        for cell in cells {
            self.settled[*cell] = false;
            self.rank[*cell] = None;
            self.inside[*cell] = 0;
        }
        let readers = cells.iter().flat_map(|cell| suspects.readers[*cell].keys());
        for reader in readers {
            if self.ring[*reader] == ring {
                self.inside[*reader] += 1;
            }
        }
        let ready = cells.iter().filter(|cell| self.inside[**cell] == 0);
        self.ready[ring].extend(ready);
        self.open.insert(ring);
    }
}

/// The rows and the cells to conclude from next.
#[derive(Default)]
struct Fresh {
    rows: BTreeMap<Entity, Vec<Key>>,
    settled: BTreeSet<Cell>,
}

/// What each way of electing a value of some cells elects.
type Choice = BTreeMap<(usize, Cell), Vec<Answer>>;

/// The names of what a [`Choice`] elects ([`named`]).
type Names = BTreeMap<(usize, Cell), BTreeSet<Vec<u8>>>;

/// How many choices a ring is worked out with before the first one stands.
/// One that fits is nearly always the second.
const TRIALS: usize = 8;

/// A ring of cells some of which elect the value of another, while it is
/// worked out.
#[derive(Default)]
struct Trial {
    /// Its cells.
    cells: Vec<usize>,
    /// The candidates that rest on nothing in the ring, and whether a rule
    /// that reads nothing of the recursion gives them.
    outside: Vec<(Entity, Answer, bool)>,
    /// The rows of its cells.
    rows: BTreeSet<(Entity, Key)>,
    /// What it came to with nothing chosen beforehand.
    first: Option<Choice>,
    /// What was chosen beforehand, now and each time before.
    chosen: Choice,
    tried: Vec<Names>,
    /// Whether it is worked out as it was the first time, and for good.
    last: bool,
}

impl Trial {
    /// Whether `held`, a row of `concept`, is there for having been chosen
    /// beforehand alone: nothing gives it.
    fn only_supposes(&self, concept: &Entity, held: &Held) -> bool {
        let row = &held.first.row;
        held.iter().all(|answer| answer.standing.is_none())
            && self.chosen.iter().any(|((_, cell), answers)| {
                cell.0 == *concept && answers.iter().any(|answer| answer.row == *row)
            })
            && !self
                .outside
                .iter()
                .any(|(of, answer, _)| of == concept && answer.row == *row)
    }
}

/// The names of what `choice` elects.
fn named(choice: &Choice) -> Names {
    let choice = choice.iter();
    choice
        .map(|(read, answers)| (read.clone(), names(answers)))
        .collect()
}

/// The names of `answers`, each with the layer it is in.
fn names(answers: &[Answer]) -> BTreeSet<Vec<u8>> {
    let name = |answer: &Answer| {
        let mut name = answer.layer().get().to_be_bytes().to_vec();
        name.extend(row_key(&answer.row));
        name
    };
    answers.iter().map(name).collect()
}

/// `answer` as it is chosen before anything gives it: older than whatever
/// does, so that what is concluded from it stands by what gives it then.
fn supposed(answer: &Answer) -> Answer {
    Answer {
        standing: None,
        newest: None,
        fields: vec![None; answer.fields.len()],
        displaced: BTreeSet::new(),
        given: false,
        ..answer.clone()
    }
}

/// What the rows of a recursion come to, worked out cell by cell.
struct Winners<'m> {
    members: &'m BTreeMap<Entity, Member>,
    /// The ways a relation is elected in, and of each rule which of them each
    /// of its reads goes by.
    views: Vec<View>,
    goes_by: HashMap<(Entity, usize), Vec<Option<usize>>>,
    /// The rows of the settled table by their cell, of each relation a value
    /// of which is elected.
    rows: HashMap<Cell, BTreeSet<Key>>,
    stages: HashMap<(Entity, usize, usize), Stages>,
    /// What the stages may keep between them.
    room: Room,
    makers: BTreeSet<Option<Entity>>,
    turn: Turn,
}

/// What `table` holds of the recursion through `members`, once nothing in it
/// rests on a value that lost. `None` where nothing did.
pub(super) async fn settle<'a, Env>(
    members: &BTreeMap<Entity, Member>,
    table: &InMemoryAnswerTable,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<Option<InMemoryAnswerTable>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let Some(cells) = &table.cells else {
        return Ok(None);
    };
    if cells.several.is_empty() {
        return Ok(None);
    }
    // The reads of a rule name all they bind, so that a row of the body says
    // which rows it came of.
    let members = &named_reads(members);
    let mut winners = Winners::of(members);
    let several = winners.several(table, cells);
    if several.is_empty() {
        return Ok(None);
    }
    let suspects = winners
        .suspects(table, cells, several, env, descent)
        .await?;
    if suspects.cells.is_empty() {
        return Ok(None);
    }
    let kept = cells
        .rows
        .iter()
        .filter(|(cell, _)| !suspects.ids.contains_key(*cell));
    winners.rows = kept
        .map(|(cell, keys)| (cell.clone(), keys.clone()))
        .collect();
    winners
        .settle(table, &suspects, env, descent)
        .await
        .map(Some)
}

/// `members`, each read of the recursion binding every operand of its concept
/// under a name.
fn named_reads(members: &BTreeMap<Entity, Member>) -> BTreeMap<Entity, Member> {
    let mut members = members.clone();
    for split in members.values_mut().flat_map(|member| &mut member.rules) {
        for (at, read) in split.occurrences.iter_mut().enumerate() {
            for operand in read.predicate.operands().collect::<Vec<_>>() {
                let kind = match read.terms.get(&operand) {
                    Some(Term::Variable {
                        name: None,
                        descriptor,
                    }) => descriptor.0.clone(),
                    None => None,
                    Some(_) => continue,
                };
                let name = format!("~read:{at}:{operand}");
                let term = match kind {
                    Some(kind) => Term::typed_var(name, kind),
                    None => Term::var(name),
                };
                read.terms.insert(operand, term);
            }
        }
    }
    members
}

impl<'m> Winners<'m> {
    fn of(members: &'m BTreeMap<Entity, Member>) -> Self {
        let mut views: Vec<View> = Vec::new();
        let mut goes_by = HashMap::new();
        for (node, member) in members {
            for (at, split) in member.rules.iter().enumerate() {
                let mut by = Vec::with_capacity(split.occurrences.len());
                for (index, read) in split.occurrences.iter().enumerate() {
                    if !reads_one(split, index) {
                        by.push(None);
                        continue;
                    }
                    let (concept, layers) = (&split.reads[index], &split.layers[index]);
                    let known = views.iter().position(|view| {
                        view.concept == *concept
                            && view.layers == *layers
                            && view.predicate == read.predicate
                    });
                    by.push(Some(known.unwrap_or_else(|| {
                        views.push(View {
                            concept: concept.clone(),
                            predicate: read.predicate.clone(),
                            layers: layers.clone(),
                        });
                        views.len() - 1
                    })));
                }
                goes_by.insert((node.clone(), at), by);
            }
        }
        Winners {
            members,
            views,
            goes_by,
            rows: HashMap::new(),
            stages: HashMap::new(),
            room: Room::default(),
            makers: makers(members),
            turn: Turn::default(),
        }
    }

    fn cell(&self, concept: &Entity, row: &Row) -> Cell {
        let descriptor = &self.members[concept].descriptor;
        (concept.clone(), cell_of(descriptor, row))
    }

    /// The cells of `table` of which a read that elects one finds several
    /// candidates.
    fn several(&self, table: &InMemoryAnswerTable, cells: &Cells) -> BTreeSet<Cell> {
        let mut several = BTreeSet::new();
        for cell in &cells.several {
            let keys = || cells.rows.get(cell).into_iter().flatten();
            let held = || keys().filter_map(|key| table.total.get(&cell.0)?.get(key));
            let mut views = self.views.iter().filter(|view| view.concept == cell.0);
            let finds = |view: &View| {
                let found = |held: &&Held| held.iter().any(|it| it.is_found(&view.layers));
                held().filter(found).count()
            };
            if views.any(|view| finds(view) > 1) {
                several.insert(cell.clone());
            }
        }
        several
    }

    /// What the read of `split` at `index` read in `matched`, a row of its
    /// body: the cell it is of.
    fn read_in(&self, split: &SplitRule, index: usize, matched: &Match) -> Cell {
        let read = &split.occurrences[index];
        let layer = layer_slot(&read.predicate);
        let operands = read.terms.iter();
        let row: Row = operands
            .filter(|(operand, _)| Some(operand.as_str()) != layer)
            .filter_map(|(operand, term)| match term.as_constant() {
                Some(value) => Some((operand.to_string(), value.clone())),
                None => match matched.lookup(term) {
                    Ok(Binding::Present(value)) => Some((operand.to_string(), value)),
                    _ => None,
                },
            })
            .collect();
        self.cell(&split.reads[index], &row)
    }

    /// Every row of the body of the rule `at` of `node` that `rows` lead to,
    /// read at `lead`, beside what `table` holds.
    #[allow(clippy::too_many_arguments)]
    async fn bodies<'a, Env>(
        &mut self,
        (node, at, lead): (&Entity, usize, usize),
        rows: &[&Answer],
        table: &InMemoryAnswerTable,
        env: &'a Env,
        descent: &Descent<'a>,
        mut each: impl FnMut(&Self, &Match) -> Result<(), EvaluationError>,
    ) -> Result<(), EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let members = self.members;
        let member = &members[node];
        let split = &member.rules[at];
        let makes = self.makers.contains(&split.rule.compiled_identity());
        let keeping = !self.makers.is_empty();
        let step = (node.clone(), at, lead);
        let mut stages = self.stages.remove(&step).unwrap_or_else(|| Stages {
            settled: Vec::new(),
            keeping,
            makes,
            room: self.room.clone(),
            ahead: Ahead::default(),
        });
        let totals = Total::each(split, table);
        let mut held = Siblings::new(&totals);
        for (at, row) in rows.iter().enumerate() {
            stages.ahead = Ahead {
                started: stages.ahead.started + 1,
                left: rows.len() - at - 1,
            };
            let mut matched = match makes {
                true => Match::bounded(),
                false => Match::eager(),
            };
            if !split.bind(&mut matched, lead, row) {
                continue;
            }
            let mut scope = Environment::new();
            add_terms(&mut scope, &split.occurrences[lead]);
            let siblings = (0..split.occurrences.len()).filter(|index| *index != lead);
            let complete = join_rest(
                member,
                split,
                unsettled(split, &stages),
                siblings.collect(),
                &mut held,
                vec![matched],
                scope,
                &mut stages,
                env,
                descent,
            )
            .await?;
            self.turn.took(complete.len() + 1).await;
            for matched in &complete {
                each(self, matched)?;
            }
        }
        self.stages.insert(step, stages);
        Ok(())
    }

    /// The cells whose candidates may rest on one that lost: those concluded
    /// from the value of a cell of `several`, and all that is concluded from
    /// theirs. Empty where only the concept a read asks for takes the value of
    /// one, by its own rule: that read elects it itself.
    async fn suspects<'a, Env>(
        &mut self,
        table: &InMemoryAnswerTable,
        cells: &Cells,
        several: BTreeSet<Cell>,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Suspects, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let members = self.members;
        let splits = || members.values().flat_map(|member| &member.rules);
        let read: BTreeSet<&Entity> = splits().flat_map(|split| &split.reads).collect();
        let mut suspects = Suspects::default();
        // The rows of a relation nothing elects are found by their cell once
        // one of it is suspected.
        let mut others: HashMap<Cell, BTreeSet<Key>> = HashMap::new();
        let mut noted: BTreeSet<Entity> = cells.values.keys().cloned().collect();
        let mut ahead: Vec<Cell> = several.into_iter().collect();
        let mut first = true;
        while !ahead.is_empty() {
            let mut leading: BTreeMap<Entity, Vec<&Answer>> = BTreeMap::new();
            for cell in &ahead {
                if noted.insert(cell.0.clone()) {
                    for (key, held) in table.total.get(&cell.0).into_iter().flatten() {
                        let cell = self.cell(&cell.0, &held.first.row);
                        others.entry(cell).or_default().insert(key.clone());
                    }
                }
                let keys = cells.rows.get(cell).or_else(|| others.get(cell));
                let keys = keys.into_iter().flatten();
                let held = keys.filter_map(|key| table.total.get(&cell.0)?.get(key));
                let leading = leading.entry(cell.0.clone()).or_default();
                leading.extend(held.flat_map(Held::iter));
            }
            let mut found: BTreeSet<Cell> = BTreeSet::new();
            for (node, member) in members {
                for (at, split) in member.rules.iter().enumerate() {
                    // What nothing of the recursion reads leads no further.
                    if split.stored && !read.contains(node) {
                        continue;
                    }
                    for lead in 0..split.occurrences.len() {
                        let one = reads_one(split, lead);
                        let Some(leads) = leading.get(&split.reads[lead]) else {
                            continue;
                        };
                        if first && !one {
                            continue;
                        }
                        let leads: Vec<&Answer> = leads
                            .iter()
                            .filter(|answer| answer.is_found(&split.layers[lead]))
                            .copied()
                            .collect();
                        let mut edges = Vec::new();
                        self.bodies(
                            (node, at, lead),
                            &leads,
                            table,
                            env,
                            descent,
                            |this, body| {
                                if let Some(answer) = answer_complete(member, split, body) {
                                    let from = this.read_in(split, lead, body);
                                    edges.push((from, this.cell(node, &answer.row)));
                                }
                                Ok(())
                            },
                        )
                        .await?;
                        for (from, to) in edges {
                            if from == to {
                                suspects.rewritten.insert(to);
                                continue;
                            }
                            let (to_id, new) = suspects.add(&to);
                            if new {
                                found.insert(to);
                            }
                            if let Some(from) = suspects.ids.get(&from).copied() {
                                *suspects.readers[from].entry(to_id).or_default() |= one;
                            }
                        }
                    }
                }
            }
            first = false;
            ahead = found.into_iter().collect();
        }
        Ok(suspects.in_order())
    }

    /// The table with the rows of `suspects` worked out anew.
    async fn settle<'a, Env>(
        &mut self,
        table: &InMemoryAnswerTable,
        suspects: &Suspects,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<InMemoryAnswerTable, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let members = self.members;
        let mut anew = InMemoryAnswerTable::default();
        let mut fresh = Fresh::default();
        let mut order = Order::of(suspects);
        let mut trials: BTreeMap<usize, Trial> = BTreeMap::new();
        for (cell, ring) in order.ring.iter().enumerate() {
            if order.elects[*ring] {
                trials.entry(*ring).or_default().cells.push(cell);
            }
        }
        for (concept, rows) in &table.total {
            let kept = anew.total.entry(concept.clone()).or_default();
            for (key, held) in rows {
                if !suspects
                    .ids
                    .contains_key(&self.cell(concept, &held.first.row))
                {
                    self.turn.took(1).await;
                    kept.insert(key.clone(), held.clone());
                    fresh
                        .rows
                        .entry(concept.clone())
                        .or_default()
                        .push(key.clone());
                }
            }
        }
        let given = table.given.as_ref().into_iter().flatten();
        for (concept, held) in given.flat_map(|(concept, rows)| {
            rows.values()
                .flat_map(move |held| held.iter().map(move |held| (concept, held)))
        }) {
            if let Some(id) = suspects.ids.get(&self.cell(concept, &held.row)) {
                anew.give(concept, held.clone());
                if let Some(trial) = trials.get_mut(&order.ring[*id]) {
                    let given = (concept.clone(), held.clone(), true);
                    trial.outside.push(given);
                }
            }
        }
        let mut elected: HashMap<(usize, Cell), Vec<Answer>> = HashMap::new();
        for cell in self.rows.keys().cloned().collect::<BTreeSet<_>>() {
            self.turn.took(1).await;
            self.elect(&anew, &cell, &mut elected)?;
            fresh.settled.insert(cell);
        }
        // The members a suspect is concluded of.
        let concerned: BTreeSet<&Entity> = suspects.cells.iter().map(|(node, _)| node).collect();
        loop {
            let more = anew.advance();
            let mut raised: BTreeMap<Cell, Vec<&Held>> = BTreeMap::new();
            for (concept, rows) in &anew.delta {
                for (key, held) in rows {
                    let cell = self.cell(concept, &held.first.row);
                    if self.views.iter().any(|view| view.concept == *concept) {
                        let rows = self.rows.entry(cell.clone()).or_default();
                        rows.insert(key.clone());
                    }
                    let id = suspects.ids.get(&cell);
                    if let Some(trial) = id.and_then(|id| trials.get_mut(&order.ring[*id])) {
                        trial.rows.insert((concept.clone(), key.clone()));
                    }
                    raised.entry(cell).or_default().push(held);
                    let rows = fresh.rows.entry(concept.clone()).or_default();
                    rows.push(key.clone());
                }
            }
            for (cell, rows) in raised {
                let Some(id) = suspects.ids.get(&cell).copied() else {
                    continue;
                };
                if order.ranks(id) {
                    if let Some(rank) = self.rank(&rows, &cell)? {
                        order.rank(id, rank);
                    }
                } else if order.settled[id] && self.raise(&rows, &cell, &mut elected)? {
                    fresh.settled.insert(cell);
                }
            }
            let quiet = !more && fresh.rows.is_empty() && fresh.settled.is_empty();
            let done = match quiet {
                true => mem::take(&mut order.done),
                false => BTreeSet::new(),
            };
            for ring in &done {
                let Some(mut trial) = trials.remove(ring) else {
                    continue;
                };
                if self.choose(&mut trial, &anew, suspects, &elected)? {
                    self.try_again(
                        *ring,
                        &mut trial,
                        &mut anew,
                        suspects,
                        &mut order,
                        &mut elected,
                        &mut fresh,
                    );
                    trials.insert(*ring, trial);
                    continue;
                }
                order.release(*ring);
                for (concept, key) in trial.rows {
                    fresh.rows.entry(concept).or_default().push(key);
                }
                let cells = trial.cells.iter().map(|id| suspects.cells[*id].clone());
                fresh.settled.extend(cells);
            }
            if quiet && done.is_empty() {
                let next = order.next(suspects);
                if next.is_empty() {
                    break;
                }
                for id in next {
                    let cell = &suspects.cells[id];
                    self.elect(&anew, cell, &mut elected)?;
                    fresh.settled.insert(cell.clone());
                }
            }
            let now = mem::take(&mut fresh);
            for node in &concerned {
                let member = &members[*node];
                for (at, split) in member.rules.iter().enumerate() {
                    if split.occurrences.len() > 1 {
                        for read in &split.reads {
                            anew.index(read);
                        }
                    }
                    let mut derived = Vec::new();
                    let mut outside = Vec::new();
                    for lead in 0..split.occurrences.len() {
                        let view = self.goes_by[&((*node).clone(), at)][lead];
                        let leads = self.leads(split, lead, view, &now, &anew, suspects, &elected);
                        if leads.is_empty() {
                            continue;
                        }
                        self.bodies(
                            (node, at, lead),
                            &leads,
                            &anew,
                            env,
                            descent,
                            |this, body| {
                                let Some(answer) = answer_complete(member, split, body) else {
                                    return Ok(());
                                };
                                let cell = this.cell(node, &answer.row);
                                let Some(id) = suspects.ids.get(&cell) else {
                                    return Ok(());
                                };
                                if !this.rests_on_winners(node, at, body, &cell, &elected) {
                                    return Ok(());
                                }
                                if !trials.is_empty() {
                                    let own = order.ring[*id];
                                    let mut rests = false;
                                    for index in 0..split.occurrences.len() {
                                        let read = this.read_in(split, index, body);
                                        let Some(read) = suspects.ids.get(&read) else {
                                            continue;
                                        };
                                        match order.ring[*read] {
                                            ring if ring == own => rests = true,
                                            ring if order.holds(ring) => return Ok(()),
                                            _ => {}
                                        }
                                    }
                                    if !rests && order.holds(own) {
                                        outside.push((own, answer.clone()));
                                    }
                                }
                                derived.push(answer);
                                Ok(())
                            },
                        )
                        .await?;
                    }
                    for answer in derived {
                        anew.insert(node, answer);
                    }
                    for (ring, answer) in outside {
                        if let Some(trial) = trials.get_mut(&ring) {
                            trial.outside.push(((*node).clone(), answer, false));
                        }
                    }
                }
            }
        }
        for (id, cell) in suspects.cells.iter().enumerate() {
            if order.elects[order.ring[id]] {
                self.pass_over(&mut anew, cell, &elected)?;
            }
        }
        Ok(anew)
    }

    /// Looks at what a ring came to with what `trial` chose: whether every
    /// cell stands by what an election chooses among its candidates. Where one
    /// does not, chooses that and answers that the ring is to be worked out
    /// again.
    fn choose(
        &self,
        trial: &mut Trial,
        table: &InMemoryAnswerTable,
        suspects: &Suspects,
        elected: &HashMap<(usize, Cell), Vec<Answer>>,
    ) -> Result<bool, EvaluationError> {
        if trial.last {
            return Ok(false);
        }
        let mut stands = Choice::new();
        let mut chosen = trial.chosen.clone();
        let mut fits = true;
        for cell in trial.cells.iter().map(|id| &suspects.cells[*id]) {
            let (mut best, mut differs, mut some) = (Choice::new(), false, false);
            for (at, view) in self.views_of(&cell.0) {
                let read = (at, cell.clone());
                let keys = self.rows.get(cell).into_iter().flatten();
                let held = keys.filter_map(|key| table.total.get(&cell.0)?.get(key));
                let held = held.filter(|held| !trial.only_supposes(&cell.0, held));
                let first = view.elect(view.finds(held))?;
                let now = elected.get(&read).cloned().unwrap_or_default();
                differs |= names(&first) != names(&now);
                some |= !first.is_empty();
                best.insert(read.clone(), first.iter().map(supposed).collect());
                stands.insert(read, now);
            }
            if !differs {
                continue;
            }
            fits = false;
            for (read, answers) in best {
                match some {
                    true => chosen.insert(read, answers),
                    // Nothing gives what was chosen for it.
                    false => chosen.remove(&read),
                };
            }
        }
        let first = trial.first.get_or_insert(stands);
        if fits {
            return Ok(false);
        }
        if trial.tried.is_empty() {
            trial.tried.push(named(&trial.chosen));
        }
        let names = named(&chosen);
        if trial.tried.len() == TRIALS || trial.tried.contains(&names) {
            trial.chosen = first.clone();
            trial.last = true;
        } else {
            trial.tried.push(names);
            trial.chosen = chosen;
        }
        Ok(true)
    }

    /// Works `ring` out again from what rests on nothing in it, with what
    /// `trial` chose.
    #[allow(clippy::too_many_arguments)]
    fn try_again(
        &mut self,
        ring: usize,
        trial: &mut Trial,
        table: &mut InMemoryAnswerTable,
        suspects: &Suspects,
        order: &mut Order,
        elected: &mut HashMap<(usize, Cell), Vec<Answer>>,
        fresh: &mut Fresh,
    ) {
        for (concept, key) in mem::take(&mut trial.rows) {
            let rows = table.total.get(&concept);
            let held = rows.and_then(|rows| rows.get(&key));
            if let Some(row) = held.map(|held| held.first.row.clone()) {
                table.remove(&concept, &row);
            }
        }
        for cell in trial.cells.iter().map(|id| &suspects.cells[*id]) {
            self.rows.remove(cell);
            for at in 0..self.views.len() {
                elected.remove(&(at, cell.clone()));
            }
        }
        for (concept, answer, given) in &trial.outside {
            match given {
                true => table.give(concept, answer.clone()),
                false => {
                    table.insert(concept, answer.clone());
                }
            }
        }
        order.reopen(ring, &trial.cells, suspects);
        let mut chosen = BTreeSet::new();
        for (read, answers) in &trial.chosen {
            // What reads it beside another of the ring finds it in the table.
            for answer in answers {
                table.insert(&read.1.0, answer.clone());
            }
            elected.insert(read.clone(), answers.clone());
            chosen.insert(&read.1);
        }
        for cell in chosen {
            let id = suspects.ids[cell];
            order.settle(id, &suspects.readers[id]);
            fresh.settled.insert(cell.clone());
        }
    }

    /// The ways the cells of `concept` are elected in.
    fn views_of(&self, concept: &Entity) -> impl Iterator<Item = (usize, &View)> {
        let views = self.views.iter().enumerate();
        views.filter(move |(_, view)| view.concept == *concept)
    }

    /// How the newest of `rows`, candidates of `cell`, ranks among those any
    /// read of it finds.
    fn rank(&self, rows: &[&Held], cell: &Cell) -> Result<Option<Rank>, EvaluationError> {
        let mut rank = None;
        for (_, view) in self.views_of(&cell.0) {
            let value = view.predicate.attribute_field().map(|(name, _)| name);
            for answer in view.elect(view.finds(rows.iter().copied()))? {
                let tiebreak = value.and_then(|value| answer.row.get(value));
                let this = (
                    answer.standing.clone(),
                    answer.installed.is_none(),
                    answer.installed.clone(),
                    tiebreak.map(Value::tiebreak).unwrap_or_default(),
                );
                rank = rank.max(Some(this));
            }
        }
        Ok(rank)
    }

    /// Elects the value of `cell`, once and for all, in each way it is read.
    fn elect(
        &self,
        table: &InMemoryAnswerTable,
        cell: &Cell,
        elected: &mut HashMap<(usize, Cell), Vec<Answer>>,
    ) -> Result<(), EvaluationError> {
        for (at, view) in self.views_of(&cell.0) {
            let keys = self.rows.get(cell).into_iter().flatten();
            let held = keys.filter_map(|key| table.total.get(&cell.0)?.get(key));
            elected.insert((at, cell.clone()), view.elect(view.finds(held))?);
        }
        Ok(())
    }

    /// Notes what `rows` say of `cell`, which is settled: the value that is
    /// elected may stand newer, and a read that found none yet, or none in a
    /// layer, may find one. Answers whether any did.
    fn raise(
        &self,
        rows: &[&Held],
        cell: &Cell,
        elected: &mut HashMap<(usize, Cell), Vec<Answer>>,
    ) -> Result<bool, EvaluationError> {
        let mut any = false;
        for (at, view) in self.views_of(&cell.0) {
            let winners = elected.entry((at, cell.clone())).or_default();
            let layered = layer_slot(&view.predicate).is_some();
            let mut others = Vec::new();
            for answer in view.finds(rows.iter().copied()) {
                let mut held = winners.iter_mut();
                match held.find(|held| !layered || held.layer() == answer.layer()) {
                    Some(held) if held.row == answer.row => {
                        *held = answer;
                        any = true;
                    }
                    Some(_) => {}
                    None => others.push(answer),
                }
            }
            if !others.is_empty() {
                let first = view.elect(others)?;
                any |= !first.is_empty();
                winners.extend(first);
            }
        }
        Ok(any)
    }

    /// The rows of `fresh` that `split` reads at `lead`: the value of a cell
    /// that is settled now, and each row there now where it reads any, or one
    /// of a cell it concludes another candidate of.
    #[allow(clippy::too_many_arguments)]
    fn leads<'t>(
        &self,
        split: &SplitRule,
        lead: usize,
        view: Option<usize>,
        fresh: &Fresh,
        table: &'t InMemoryAnswerTable,
        suspects: &Suspects,
        elected: &'t HashMap<(usize, Cell), Vec<Answer>>,
    ) -> Vec<&'t Answer> {
        let concept = &split.reads[lead];
        let mut leads = Vec::new();
        if view.is_none() || (split.own[lead] && !suspects.rewritten.is_empty()) {
            let total = table.total.get(concept);
            let keys = fresh.rows.get(concept).into_iter().flatten();
            let held = keys.filter_map(|key| total?.get(key));
            let held = held.filter(|held| {
                view.is_none()
                    || suspects
                        .rewritten
                        .contains(&self.cell(concept, &held.first.row))
            });
            let found = held.flat_map(Held::iter);
            leads.extend(found.filter(|answer| answer.is_found(&split.layers[lead])));
        }
        if let Some(view) = view {
            let cells = fresh.settled.iter().filter(|cell| cell.0 == *concept);
            leads.extend(
                cells
                    .filter_map(|cell| elected.get(&(view, cell.clone())))
                    .flatten(),
            );
        }
        leads
    }

    /// Whether every value `body`, a row of the body of the rule `at` of
    /// `node`, reads of another cell than `cell`, the one it concludes, is the
    /// one its read elects.
    fn rests_on_winners(
        &self,
        node: &Entity,
        at: usize,
        body: &Match,
        cell: &Cell,
        elected: &HashMap<(usize, Cell), Vec<Answer>>,
    ) -> bool {
        let split = &self.members[node].rules[at];
        let views = &self.goes_by[&(node.clone(), at)];
        views.iter().enumerate().all(|(index, view)| {
            let Some(view) = view else {
                return true;
            };
            let read = self.read_in(split, index, body);
            if read == *cell {
                return true;
            }
            let winners = elected.get(&(*view, read));
            winners.is_some_and(|winners| {
                let mut winners = winners.iter();
                winners.any(|winner| split.bind(&mut body.clone(), index, winner))
            })
        })
    }

    /// Marks the candidates of `cell`, one of a ring, that it did not hand on:
    /// one may have come, or come to stand newer, once another was elected.
    fn pass_over(
        &self,
        table: &mut InMemoryAnswerTable,
        cell: &Cell,
        elected: &HashMap<(usize, Cell), Vec<Answer>>,
    ) -> Result<(), EvaluationError> {
        let rows = self.rows.get(cell).into_iter().flatten();
        for key in rows {
            let Some(held) = table
                .total
                .get_mut(&cell.0)
                .and_then(|rows| rows.get_mut(key))
            else {
                continue;
            };
            // What no read of the recursion takes for a candidate, one of
            // another type, is none that was passed over.
            let (mut read, mut wins) = (false, false);
            for (at, view) in self.views_of(&cell.0) {
                let winners = elected.get(&(at, cell.clone()));
                let mut winners = winners.into_iter().flatten();
                wins |= winners.any(|winner| winner.row == held.first.row);
                read |= !view.elect(view.finds(iter::once(&*held)))?.is_empty();
            }
            if read && !wins {
                held.first.passed_over = true;
                let others = held.others.iter_mut();
                others.for_each(|answer| answer.passed_over = true);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
