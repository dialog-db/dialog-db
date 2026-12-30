use dialog_corpus::DialogCorpusError;

/// Why the paths of a branch could not be read. A path or a page that is
/// malformed is no error: it is left out.
#[derive(Debug, thiserror::Error)]
pub enum RouterError {
    /// The branch could not be read.
    #[error("the paths of the branch could not be read: {0}")]
    Read(#[from] DialogCorpusError),
}
