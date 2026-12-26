use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::slice;
use std::sync::Arc;

use dialog_corpus::{Entity, LayerId};

/// The layers a row was read from but the primary, which lies beneath
/// every other and so places nothing.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Layers(Held);

/// Nearly every row was read from no layer or from one, and holds it in
/// place; a row read from several shares them with every row that extends
/// it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
enum Held {
    /// The primary alone, or nothing.
    #[default]
    None,
    One(LayerId),
    /// Two or more, each once, in the order of their ids.
    Several(Arc<[LayerId]>),
}

impl Layers {
    /// Add `layer`, `None` for the primary.
    #[inline]
    pub(crate) fn add(&mut self, layer: Option<LayerId>) {
        if let Some(layer) = layer.filter(|layer| !layer.is_primary()) {
            self.insert(layer);
        }
    }

    /// Add every layer of `other`.
    #[inline]
    pub(crate) fn adopt(&mut self, other: &Layers) {
        match (&self.0, &other.0) {
            (_, Held::None) => {}
            (Held::None, _) => *self = other.clone(),
            _ => other
                .as_slice()
                .iter()
                .for_each(|layer| self.insert(*layer)),
        }
    }

    /// Whether these are two layers or more, which have no order: what was
    /// read from them lies in none.
    pub(crate) fn are_several(&self) -> bool {
        matches!(self.0, Held::Several(_))
    }

    /// Whether what was read from these lies where what was read from
    /// `other` does: in the same layer, or both in no one layer.
    pub(crate) fn lie_with(&self, other: &Layers) -> bool {
        self == other || (self.are_several() && other.are_several())
    }

    /// Whether every layer of `other` is one of these.
    pub(crate) fn cover(&self, other: &Layers) -> bool {
        other
            .as_slice()
            .iter()
            .all(|layer| self.as_slice().contains(layer))
    }

    pub(crate) fn as_slice(&self) -> &[LayerId] {
        match &self.0 {
            Held::None => &[],
            Held::One(layer) => slice::from_ref(layer),
            Held::Several(layers) => layers,
        }
    }

    /// Which of two derivations of one value, standing alike, is kept: the
    /// one read from fewer layers (`Greater`), so one that lies in a layer
    /// over one that lies in none, then by the names of the layers. An id
    /// is the order this process met the layers in, so it never decides.
    pub(crate) fn preference(&self, other: &Layers) -> Ordering {
        if self == other {
            return Ordering::Equal;
        }
        let named = |layers: &Layers| {
            let names: BTreeSet<Entity> = layers.as_slice().iter().map(|id| id.entity()).collect();
            (names.len(), names)
        };
        named(other).cmp(&named(self))
    }

    fn insert(&mut self, layer: LayerId) {
        let held = self.as_slice();
        if held.contains(&layer) {
            return;
        }
        self.0 = match held {
            [] => Held::One(layer),
            held => {
                let mut layers: Vec<LayerId> = held.iter().copied().chain([layer]).collect();
                layers.sort_by_key(|layer| layer.get());
                Held::Several(layers.into())
            }
        };
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use std::sync::Arc;

    use anyhow::Result;
    use dialog_corpus::{Entity, LayerId, Standing, memory_layer};

    use super::super::Match;

    /// A row adopting another keeps every layer both were read from,
    /// where the two cite one variable name for facts of two layers and
    /// where a citation of that name is written over. The primary is none.
    #[dialog_common::test]
    fn it_loses_no_layer_to_a_name_two_scopes_share() -> Result<()> {
        let layer = |name: &str| -> Result<Entity> { Ok(name.parse()?) };
        let (one, two, three) = (layer("session:")?, layer("memory:a")?, layer("memory:b")?);
        let name: Arc<str> = Arc::from("~1");
        let citing = |layer: &Entity| {
            let mut row = Match::new();
            row.cite_variable_standing(&name, Standing::new(None).within(Some(layer)));
            row
        };
        let mut row = citing(&one);
        row.share();
        row.adopt_citations(&citing(&two), None);
        row.cite_variable_standing(&name, Standing::new(None).within(Some(&three)));
        row.read_from(Some(LayerId::of(&memory_layer())));
        let row = row.combine(&citing(&one)).expect("the rows agree");
        let mut read: Vec<Entity> = row
            .layers()
            .as_slice()
            .iter()
            .map(|id| id.entity())
            .collect();
        read.sort();
        let mut expected = vec![one, two, three];
        expected.sort();
        assert_eq!(read, expected);
        assert!(citing(&memory_layer()).layers().as_slice().is_empty());
        Ok(())
    }
}
