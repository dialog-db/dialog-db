//! An environment that reads what this replica holds, and fetches nothing.

use dialog_capability::{Command, Fork, Provider, Resume};
use dialog_common::{Held, Holds};
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::{Preload, PreloadRequest};
use dialog_effects::archive::{Get, Load as ArchiveLoad, Put};
use dialog_effects::blob::{Load as BlobLoad, Read as BlobRead};
use dialog_effects::memory::{MemoryError, Resolve};
use dialog_search_tree::nodes;

use super::Erased;
use crate::RemoteSite;

/// The environment behind it, each of its reads made of the local archive
/// alone: a block this replica does not hold reads as absent, no remote is
/// asked for anything, and nothing is read ahead. For what a query asks that
/// its answer does not need, which is worth no round trip.
pub(crate) struct Nearby<'a>(pub(crate) &'a Erased<'a>);

impl Provider<nodes::Read<CorpusNode>> for Nearby<'_> {
    fn execute(
        &self,
        read: nodes::Read<CorpusNode>,
    ) -> Resume<'_, <nodes::Read<CorpusNode> as Command>::Output> {
        Provider::<nodes::Read<CorpusNode>>::execute(self.0, read.locally())
    }
}

impl Provider<nodes::Preload<CorpusNode>> for Nearby<'_> {
    fn execute(&self, _: nodes::Preload<CorpusNode>) -> Resume<'_, ()> {
        Resume::now(())
    }
}

impl Provider<nodes::Write<CorpusNode>> for Nearby<'_> {
    fn execute(
        &self,
        write: nodes::Write<CorpusNode>,
    ) -> Resume<'_, <nodes::Write<CorpusNode> as Command>::Output> {
        Provider::<nodes::Write<CorpusNode>>::execute(self.0, write)
    }
}

impl Provider<ArchiveLoad> for Nearby<'_> {
    fn execute(&self, load: ArchiveLoad) -> Resume<'_, <ArchiveLoad as Command>::Output> {
        Provider::<ArchiveLoad>::execute(self.0, load.locally())
    }
}

impl Provider<BlobLoad> for Nearby<'_> {
    fn execute(&self, load: BlobLoad) -> Resume<'_, <BlobLoad as Command>::Output> {
        Provider::<BlobLoad>::execute(self.0, load.locally())
    }
}

impl Provider<BlobRead> for Nearby<'_> {
    fn execute(
        &self,
        read: <BlobRead as Command>::Input,
    ) -> Resume<'_, <BlobRead as Command>::Output> {
        Provider::<BlobRead>::execute(self.0, read)
    }
}

impl Provider<Get> for Nearby<'_> {
    fn execute(&self, get: <Get as Command>::Input) -> Resume<'_, <Get as Command>::Output> {
        Provider::<Get>::execute(self.0, get)
    }
}

impl Provider<Put> for Nearby<'_> {
    fn execute(&self, put: <Put as Command>::Input) -> Resume<'_, <Put as Command>::Output> {
        Provider::<Put>::execute(self.0, put)
    }
}

impl Provider<Resolve> for Nearby<'_> {
    fn execute(
        &self,
        resolve: <Resolve as Command>::Input,
    ) -> Resume<'_, <Resolve as Command>::Output> {
        Provider::<Resolve>::execute(self.0, resolve)
    }
}

impl Provider<Fork<RemoteSite, Resolve>> for Nearby<'_> {
    fn execute(
        &self,
        _: <Fork<RemoteSite, Resolve> as Command>::Input,
    ) -> Resume<'_, <Fork<RemoteSite, Resolve> as Command>::Output> {
        let reason = "a read of what is held here asks no remote";
        Resume::now(Err(MemoryError::Storage(reason.into())))
    }
}

impl Provider<Preload> for Nearby<'_> {
    fn execute(&self, _: PreloadRequest) -> Resume<'_, bool> {
        Resume::now(false)
    }
}

impl Holds for Nearby<'_> {
    fn held(&self, key: &str) -> Option<Held> {
        self.0.held(key)
    }

    fn hold(&self, key: String, handle: Held) {
        self.0.hold(key, handle)
    }

    fn held_or(&self, key: &str, make: &dyn Fn() -> Held) -> Held {
        self.0.held_or(key, make)
    }
}
