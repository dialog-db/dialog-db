//! What a round of induction says of the claims its view holds.
//!
//! A write of what the view holds already is no news, so it is not among the
//! round's writes, yet the round has to weigh it: a claim one rule retracts
//! and another asserts in a round holds afterwards. [`HeldClaims`] notes it as
//! the rules fire, and settles the round's writes by it at the end.

use dialog_corpus::{
    Cardinality, Change, Changes, Contender, Entity, Relation, Settled, Standing, Update as _,
    Value, Written,
};
use std::collections::HashMap;

/// A cell a round writes: its layer, none for the primary, its attribute and
/// its entity.
type Place = (Option<Entity>, Relation, Entity);

/// What the rules of one round say of the claims its view holds.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct HeldClaims {
    /// An assertion for each claim asserted again, and a retraction for each
    /// one a write under cardinality one succeeds.
    exact: Changes,
    /// The numbers written that a claim held for another number, `(held,
    /// written)`: an integer 4 over a 4.3 (#1510).
    through: HashMap<Place, Vec<(Value, Value)>>,
    /// The writes under cardinality one of each cell that holds a value of
    /// another type than one of them.
    mixed: HashMap<Place, Mixed>,
}

/// What a round writes under cardinality one into a cell that holds values of
/// several types. Each match is settled alone, and the round is one write of
/// the cell: whether the cell holds all of it is asked at its end
/// ([`Cardinality::stands`]).
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Mixed {
    /// The claims the round's view holds.
    pub(crate) claims: Vec<(Value, Option<Standing>)>,
    /// The writes, each once.
    pub(crate) writes: Vec<Change>,
    /// Whether rules, or other layers, offer values beside the claims.
    pub(crate) beside: bool,
}

impl Mixed {
    fn contenders(&self) -> impl Iterator<Item = Contender<'_>> + Clone {
        self.claims.iter().map(|(is, at)| (is, at.as_ref()))
    }

    /// The claims that read as what is written, one for each write there is
    /// one for.
    fn held(&self) -> Vec<Value> {
        let held = self.writes.iter().filter_map(|write| {
            let claims = self.contenders();
            match Cardinality::settle_beside(claims, write.value(), write.lens(), true) {
                Settled::Held(index) => Some(self.claims[index].0.clone()),
                Settled::Renews(_) | Settled::Succeeds(_) => None,
            }
        });
        held.collect()
    }

    /// Settle what the round, `novelty`, writes into the cell at `place`:
    /// nothing where the cell holds all of it, and otherwise every value it
    /// writes, those it holds among them.
    fn settle(self, (layer, the, of): &Place, novelty: &mut Changes) {
        let held = self.held();
        let ours = |value: &Value| {
            held.contains(value) || self.writes.iter().any(|write| write.value() == value)
        };
        let round = novelty.cell(layer.as_ref(), the, of);
        let asserted: Vec<Value> = round.iter().filter_map(Change::asserted).cloned().collect();
        if asserted.is_empty() {
            return;
        }
        let writes = self.writes.iter().chain(
            round
                .iter()
                .filter(|change| change.asserted().is_none_or(|value| !ours(value))),
        );
        let stands = !self.beside
            && Cardinality::stands(self.contenders(), writes.map(Written::from)).is_some();
        if stands {
            novelty.retain_cell(layer.as_ref(), the, of, |change| {
                change.asserted().is_none_or(|value| !ours(value))
            });
            return;
        }
        // One the round succeeds, or writes another value of its type over,
        // is not written again.
        let written = |value: &Value| {
            asserted
                .iter()
                .any(|other| other.stratum() == value.stratum())
        };
        for value in held.into_iter().filter(|value| !written(value)) {
            associate(novelty, layer.as_ref(), the, of, value);
        }
    }
}

impl HeldClaims {
    /// Note that the round writes `written` into the cell of `the` and `of`
    /// in `layer`, where the claim `held` reads as it already.
    pub(crate) fn hold(
        &mut self,
        layer: Option<&Entity>,
        the: &Relation,
        of: &Entity,
        held: Value,
        written: &Value,
    ) {
        if held != *written && !held.same_number(written) {
            let noted = self
                .through
                .entry((layer.cloned(), the.clone(), of.clone()))
                .or_default();
            let pair = (held, written.clone());
            if !noted.contains(&pair) {
                noted.push(pair);
            }
            return;
        }
        associate(&mut self.exact, layer, the, of, held);
    }

    /// Note what the round writes under cardinality one into a cell that holds
    /// values of several types.
    pub(crate) fn mix(&mut self, layer: Option<&Entity>, the: &Relation, of: &Entity, more: Mixed) {
        let place = (layer.cloned(), the.clone(), of.clone());
        let noted = self.mixed.entry(place).or_default();
        noted.claims = more.claims;
        noted.beside |= more.beside;
        for write in more.writes {
            if !noted.writes.contains(&write) {
                noted.writes.push(write);
            }
        }
    }

    /// Note that a write under cardinality one succeeds the claim `held`.
    pub(crate) fn succeed(
        &mut self,
        layer: Option<&Entity>,
        the: &Relation,
        of: &Entity,
        held: Value,
    ) {
        let (the, of) = (the.clone(), of.clone());
        match layer {
            Some(layer) => self.exact.dissociate_in(layer.clone(), the, of, held),
            None => self.exact.dissociate(the, of, held),
        }
    }

    /// Add what `firing`, one rule's firing, says.
    pub(crate) fn absorb(&mut self, firing: HeldClaims) {
        super::absorb(&mut self.exact, firing.exact);
        for ((layer, the, of), mixed) in firing.mixed {
            self.mix(layer.as_ref(), &the, &of, mixed);
        }
        for (place, pairs) in firing.through {
            let noted = self.through.entry(place).or_default();
            for pair in pairs {
                if !noted.contains(&pair) {
                    noted.push(pair);
                }
            }
        }
    }

    /// Settle `novelty`, the round's writes, once every rule has fired.
    ///
    /// A claim asserted again keeps the row it had: its retraction is
    /// withdrawn, unless a write under one succeeds the claim (see
    /// [`Changes::withdraw_retractions`]). A write that a claim of another
    /// number held for asserts its own number, not that claim's, so it does
    /// not stand in the way of a retraction of that claim. The claim goes, and
    /// the number is written in its place: a 4.3 retracted beside an integer 4
    /// leaves the 4. Where a write under one succeeds the claim, that write is
    /// what takes its place.
    pub(crate) fn settle(self, novelty: &mut Changes) {
        if !self.exact.is_empty() {
            novelty.withdraw_retractions(&self.exact);
        }
        for ((layer, the, of), pairs) in self.through {
            let round = novelty.cell(layer.as_ref(), &the, &of);
            let succeeded = self.exact.cell(layer.as_ref(), &the, &of);
            let replaced = |held: &Value| {
                let stratum = held.stratum();
                succeeded.iter().any(|change| retracts(change, held))
                    || round
                        .iter()
                        .any(|change| change.elects() && change.value().stratum() == stratum)
            };
            let landing: Vec<Value> = pairs
                .into_iter()
                .filter(|(held, _)| {
                    round.iter().any(|change| retracts(change, held)) && !replaced(held)
                })
                .map(|(_, written)| written)
                .collect();
            for written in landing {
                associate(novelty, layer.as_ref(), &the, &of, written);
            }
        }
        for (place, mixed) in self.mixed {
            if mixed.writes.len() > 1
                || !novelty
                    .cell(place.0.as_ref(), &place.1, &place.2)
                    .is_empty()
            {
                mixed.settle(&place, novelty);
            }
        }
    }
}

/// Whether `change` retracts `value`.
fn retracts(change: &Change, value: &Value) -> bool {
    matches!(change, Change::Retract(is) if is == value)
}

/// Assert `is` beside what the cell of `the` and `of` in `layer` holds.
fn associate(
    changes: &mut Changes,
    layer: Option<&Entity>,
    the: &Relation,
    of: &Entity,
    is: Value,
) {
    let (the, of) = (the.clone(), of.clone());
    match layer {
        Some(layer) => changes.associate_in(layer.clone(), the, of, is, Cardinality::Many),
        None => changes.associate(the, of, is, Cardinality::Many),
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::HeldClaims;
    use anyhow::Result;
    use dialog_corpus::{Cardinality, Change, Changes, Entity, Relation, Update as _, Value};
    use std::slice::from_ref;

    /// A retraction wins over a write its claim held for another number,
    /// which then lands, and gives way to an assertion of the claim itself.
    /// A round that retracts nothing writes nothing for what held.
    #[dialog_common::test]
    fn it_lands_a_write_where_the_claim_it_held_by_is_retracted() -> Result<()> {
        let (the, of): (Relation, Entity) = ("p/score".parse()?, "p:1".parse()?);
        let session: Entity = "session:".parse()?;
        let (held, four) = (Value::Float(4.3), Value::UnsignedInt(4));
        let retracted = Change::Retract(held.clone());
        let landed = Change::Assert(four.clone(), Cardinality::Many);
        for layer in [None, Some(&session)] {
            let round = |retracts: bool, note: &dyn Fn(&mut HeldClaims)| {
                let mut novelty = Changes::new();
                match layer {
                    _ if !retracts => {}
                    Some(layer) => {
                        novelty.dissociate_in(layer.clone(), the.clone(), of.clone(), held.clone())
                    }
                    None => novelty.dissociate(the.clone(), of.clone(), held.clone()),
                }
                let mut claims = HeldClaims::default();
                claims.hold(layer, &the, &of, held.clone(), &four);
                note(&mut claims);
                claims.settle(&mut novelty);
                novelty.cell(layer, &the, &of).to_vec()
            };
            assert_eq!(round(false, &|_| {}), []);
            assert_eq!(
                round(true, &|_| {}),
                [retracted.clone(), landed.clone()],
                "the retraction wins and the 4 is written"
            );
            let same = |claims: &mut HeldClaims| {
                claims.hold(layer, &the, &of, held.clone(), &held);
            };
            assert_eq!(round(true, &same), [], "the 4.3 is asserted too");
            let succeeded = |claims: &mut HeldClaims| {
                claims.succeed(layer, &the, &of, held.clone());
            };
            assert_eq!(
                round(true, &succeeded),
                from_ref(&retracted),
                "another write takes its place"
            );
        }
        Ok(())
    }
}
