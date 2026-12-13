p='rust/dialog-html/src/lib.rs'
s=open(p).read()
def rep(a,b,count=1):
    global s
    assert s.count(a)==count, (a, s.count(a))
    s=s.replace(a,b)
rep('''/// Applies a mount's edits to an HTML host: each row is drawn from its
/// repeat's markup in [`Places`], its holes filled, and placed where its
/// repeat stands in the row above it, in key order. A move places the
/// node the host already holds, with everything under it. On an error,
/// discard the mount and start again from a snapshot.
pub struct HtmlMount<H: HtmlHost> {
    host: H,
    places: Places,
    rows: BTreeMap<Path, Row<H::Node>>,''','''/// Applies a mount's edits to an HTML host: each row is drawn from its
/// repeat's markup in [`Places`], its holes filled, and placed where its
/// repeat stands in the row above it, after the sibling the edit names.
/// A move places the node the host already holds, with everything under
/// it. On an error, discard the mount and start again from a snapshot.
pub struct HtmlMount<H: HtmlHost> {
    host: H,
    places: Places,
    rows: BTreeMap<Path, Row<H::Node>>,
    /// The keys of the rows of each repeat under each row, in the order
    /// they stand: by the row above and the chain.
    shown: BTreeMap<(Path, usize), Vec<RowKey>>,''')
rep('''            places,
            rows: BTreeMap::new(),
            bound: BTreeMap::new(),''','''            places,
            rows: BTreeMap::new(),
            shown: BTreeMap::new(),
            bound: BTreeMap::new(),''')
# position: siblings from shown order
rep('''    /// The node a row at `path` stands under, and the node it stands
    /// before: after the rows of its repeat with lesser keys, before the
    /// next of them, or else before what follows its slot.
    fn position(&self, path: &[Step]) -> Result<Position<H::Node>, HtmlError> {
        let repeat = self.repeat(path)?;
        let (step, parent_path) = path.split_last().ok_or_else(|| missing(path))?;
        let siblings = self
            .rows
            .range(path.to_vec()..)
            .skip_while(|(held, _)| held.as_slice() == path)
            .take_while(|(held, _)| held.starts_with(parent_path))
            .find(|(held, _)| {
                held.len() == path.len() && held.last().is_some_and(|last| last.chain == step.chain)
            })
            .and_then(|(_, row)| row.elements.get(&Vec::new()).cloned());''','''    /// The node a row at `path` stands under, and the node it stands
    /// before: the next row of its repeat as they stand, or else what
    /// follows its slot.
    fn position(&self, path: &[Step]) -> Result<Position<H::Node>, HtmlError> {
        let repeat = self.repeat(path)?;
        let (step, parent_path) = path.split_last().ok_or_else(|| missing(path))?;
        let siblings = self
            .shown
            .get(&(parent_path.to_vec(), step.chain))
            .and_then(|keys| {
                let at = keys.iter().position(|key| *key == step.key)?;
                keys.get(at + 1)
            })
            .and_then(|next| {
                let mut sibling = parent_path.to_vec();
                sibling.push(Step {
                    chain: step.chain,
                    key: next.clone(),
                });
                self.rows.get(&sibling)?.elements.get(&Vec::new()).cloned()
            });''')
# insert
rep('''                Edit::Insert { path, holes, .. } => {
                    if self.rows.contains_key(path) {
                        return Err(HtmlError::Duplicate(path.clone()));
                    }''','''                Edit::Insert { path, holes, after } => {
                    if self.rows.contains_key(path) {
                        return Err(HtmlError::Duplicate(path.clone()));
                    }
                    self.stand(path, after.as_ref())?;''')
rep('''                Edit::Move { from, to, .. } => {
                    let moved: Vec<Path> = self''','''                Edit::Move { from, to, after } => {
                    self.unstand(from);
                    self.stand(to, after.as_ref())?;
                    if from != to {
                        let under: Vec<(Path, usize)> = self
                            .shown
                            .range((from.clone(), 0)..)
                            .take_while(|((held, _), _)| held.starts_with(from))
                            .map(|(key, _)| key.clone())
                            .collect();
                        for (held, chain) in under {
                            if let Some(keys) = self.shown.remove(&(held.clone(), chain)) {
                                let mut now = to.clone();
                                now.extend_from_slice(&held[from.len()..]);
                                self.shown.insert((now, chain), keys);
                            }
                        }
                    }
                    let moved: Vec<Path> = self''')
rep('''                    self.host.remove(&node)?;
                    let gone: Vec<Path> = self''','''                    self.host.remove(&node)?;
                    self.unstand(path);
                    self.shown.retain(|(held, _), _| !held.starts_with(path));
                    let gone: Vec<Path> = self''')
rep('''    /// Draw the row's markup at `path` under `parent`, but for the
    /// children where a repeat below stands.''','''    /// Stand the row at `path` among the rows of its repeat, after the
    /// one keyed `after`, or first.
    fn stand(&mut self, path: &[Step], after: Option<&RowKey>) -> Result<(), HtmlError> {
        let (step, parent) = path.split_last().ok_or_else(|| missing(path))?;
        let keys = self
            .shown
            .entry((parent.to_vec(), step.chain))
            .or_default();
        let at = match after {
            None => 0,
            Some(after) => {
                let mut sibling = parent.to_vec();
                sibling.push(Step {
                    chain: step.chain,
                    key: after.clone(),
                });
                keys.iter()
                    .position(|key| key == after)
                    .ok_or_else(|| missing(&sibling))?
                    + 1
            }
        };
        keys.insert(at, step.key.clone());
        Ok(())
    }

    /// Take the row at `path` from among the rows of its repeat.
    fn unstand(&mut self, path: &[Step]) {
        if let Some((step, parent)) = path.split_last()
            && let Some(keys) = self.shown.get_mut(&(parent.to_vec(), step.chain))
        {
            keys.retain(|key| *key != step.key);
        }
    }

    /// Draw the row's markup at `path` under `parent`, but for the
    /// children where a repeat below stands.''')
open(p,'w').write(s)
