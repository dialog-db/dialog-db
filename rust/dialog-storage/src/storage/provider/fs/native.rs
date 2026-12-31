//! Native filesystem backend for [`FileSystemHandle`], backed by [`tokio::fs`].
//!
//! The handle's `file:` URL is converted to a [`PathBuf`] for each operation.
//! Path layout and containment live in the shared [`super`] module; this file
//! only performs I/O.

use super::{FileReader, FileSystem, FileSystemError, FileSystemHandle, Swap};
use crate::resource::Resource;
use async_stream::try_stream;
use dialog_common::ConditionalSend;
use dialog_effects::storage::{Directory, Location};
use futures_util::lock::{Mutex as AsyncMutex, OwnedMutexGuard};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::env;
use std::fs::TryLockError;
use std::io;
use std::io::{SeekFrom, Write as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Weak};
use std::thread::sleep;
use std::time::{Duration, Instant};
use tokio::fs;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::task::spawn_blocking;
use url::Url;

/// Chunk size for streaming file reads.
const STREAM_CHUNK_SIZE: usize = 64 * 1024;

/// Subdirectory name used to namespace dialog storage inside the
/// platform's data and temp directories.
pub(super) const STORAGE_NAMESPACE: &str = "dialog";

/// The characters that cannot appear in a Windows path component, as a
/// [`percent_encoding::AsciiSet`]: `< > : " \ | ? *` and controls, per
/// <https://learn.microsoft.com/windows/win32/fileio/naming-a-file>, plus
/// `%` itself so decoding is unambiguous.
///
/// DIDs (`did:key:z6Mk...`) are used directly as directory names by the
/// certificate/credential layout; writing e.g. `certificate/{did}/...` fails
/// with ERROR_INVALID_NAME (os error 123) unless the colon is escaped.
///
/// One might expect `Url::to_file_path` to take care of this, but it does
/// the opposite: it percent-*decodes* every path segment (see
/// `file_url_segments_to_pathbuf_windows` in the `url` crate) and escapes
/// nothing, so a reserved character reaches the `PathBuf` raw — and one
/// escaped at the URL layer gets unescaped on the way through. The escape
/// therefore has to be (re)applied after that conversion, at the OS-path
/// boundary. The encoding itself is the standard percent-encoding the URL
/// stack already uses — only the *set* of characters is ours.
///
/// Applied per `Normal` path component, so the drive-letter colon (a
/// `Prefix` component) is never touched. Windows-only; other targets keep
/// their exact on-disk layout.
#[cfg(windows)]
const WINDOWS_RESERVED: &percent_encoding::AsciiSet = &percent_encoding::CONTROLS
    .add(b'<')
    .add(b'>')
    .add(b':')
    .add(b'"')
    .add(b'\\')
    .add(b'|')
    .add(b'?')
    .add(b'*')
    .add(b'%');

/// Percent-encode the characters of [`WINDOWS_RESERVED`] in one path
/// component. Reversible (`:` -> `%3A`), so distinct names never collide
/// and [`decode_reserved`] recovers the original.
#[cfg(windows)]
fn encode_reserved(component: &str) -> String {
    percent_encoding::utf8_percent_encode(component, WINDOWS_RESERVED).to_string()
}

/// Inverse of [`encode_reserved`]. A name that decodes to non-UTF-8 (only
/// possible for files created out-of-band) is returned as-is.
#[cfg(windows)]
fn decode_reserved(name: &str) -> String {
    percent_encoding::percent_decode_str(name)
        .decode_utf8()
        .map(|decoded| decoded.into_owned())
        .unwrap_or_else(|_| name.to_string())
}

/// Render an OS path, percent-encoding reserved characters in every `Normal`
/// component. Rebuilding from `components()` also drops any trailing separator
/// (which on Windows otherwise yields os error 267).
#[cfg(windows)]
fn encode_windows_path(path: PathBuf) -> PathBuf {
    use std::path::Component;
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Normal(os) => match os.to_str() {
                Some(s) => out.push(encode_reserved(s)),
                None => out.push(os),
            },
            other => out.push(other.as_os_str()),
        }
    }
    out
}

#[async_trait::async_trait]
impl Resource<Location> for FileSystem {
    type Error = FileSystemError;

    async fn open(location: &Location) -> Result<Self, FileSystemError> {
        Ok(Self(FileSystemHandle::try_from(location)?))
    }

    /// Whether the path of `location` is anything: a directory, a file, or
    /// a link, one that leads nowhere too.
    async fn occupied(location: &Location) -> Result<bool, FileSystemError> {
        let path = PathBuf::try_from(FileSystemHandle::try_from(location)?)?;
        // Without the slash a directory's URL ends in, with which a link is
        // followed.
        let path: PathBuf = path.components().collect();
        match fs::symlink_metadata(path).await {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(FileSystemError::Io(error.to_string())),
        }
    }
}

/// Resolve a `Location` (Directory + name) to a filesystem handle.
impl TryFrom<&Location> for FileSystemHandle {
    type Error = FileSystemError;

    fn try_from(location: &Location) -> Result<Self, FileSystemError> {
        let base = match &location.directory {
            Directory::Profile => {
                let data_dir = dirs::data_dir().ok_or_else(|| {
                    FileSystemError::Io("could not determine platform data directory".into())
                })?;
                data_dir.join(STORAGE_NAMESPACE)
            }
            Directory::Current => {
                env::current_dir().map_err(|e| FileSystemError::Io(e.to_string()))?
            }
            Directory::Temp => env::temp_dir(),
            Directory::At(path) => PathBuf::from(path),
        };

        let path = if location.name.is_empty() {
            base
        } else {
            base.join(&location.name)
        };

        path.try_into()
    }
}

impl TryFrom<PathBuf> for FileSystemHandle {
    type Error = FileSystemError;

    fn try_from(path: PathBuf) -> Result<Self, Self::Error> {
        // Ensure the path is absolute for proper URL conversion
        let absolute = if path.is_absolute() {
            path
        } else {
            env::current_dir()
                .map_err(|e| FileSystemError::Io(e.to_string()))?
                .join(path)
        };

        // Convert to file: URL, ensuring trailing slash for directory
        let url = Url::from_file_path(&absolute)
            .map_err(|_| FileSystemError::Io("Invalid path for URL conversion".to_string()))?;

        url.try_into()
    }
}

impl TryFrom<FileSystemHandle> for PathBuf {
    type Error = FileSystemError;

    fn try_from(location: FileSystemHandle) -> Result<Self, Self::Error> {
        PathBuf::try_from(&location)
    }
}

/// `Url::to_file_path` percent-decodes every segment, so a `%2F` in the
/// URL becomes a separator in the OS path and `%2E%2E` a parent: the
/// path can have more, or other, components than the URL has segments,
/// and land outside the name that was resolved. `FileSystemHandle::resolve`
/// encodes `%` so a handle it produced cannot carry one, but a handle
/// can also be built from a raw URL; this is the check at the OS-path
/// boundary. Every decoded segment must be one plain component, and the
/// last of them must be the path's final component.
fn verify_segments(url: &Url, path: &std::path::Path) -> Result<(), FileSystemError> {
    use std::path::Component;

    let mut last = None;
    for segment in url.path_segments().into_iter().flatten() {
        if segment.is_empty() {
            continue;
        }
        let decoded = percent_encoding::percent_decode_str(segment).decode_utf8_lossy();
        if matches!(decoded.as_ref(), "." | "..") || decoded.chars().any(std::path::is_separator) {
            return Err(FileSystemError::Containment(format!(
                "URL segment '{segment}' does not decode to one path component"
            )));
        }
        last = Some(decoded);
    }

    if let (Some(expected), Some(Component::Normal(actual))) = (last, path.components().next_back())
        && actual.to_str() != Some(expected.as_ref())
    {
        return Err(FileSystemError::Containment(format!(
            "URL segment '{expected}' is not the path's final component {actual:?}"
        )));
    }
    Ok(())
}

impl TryFrom<&FileSystemHandle> for PathBuf {
    type Error = FileSystemError;

    fn try_from(location: &FileSystemHandle) -> Result<Self, Self::Error> {
        let path = location
            .url()
            .to_file_path()
            .map_err(|_| FileSystemError::Io("Failed to convert URL to path".to_string()))?;
        verify_segments(location.url(), &path)?;

        // On Windows, escape characters illegal in filenames (DIDs carry
        // colons) per path component, and drop the trailing separator that
        // `components()` rebuilding naturally removes. See `encode_windows_path`.
        #[cfg(windows)]
        {
            Ok(encode_windows_path(path))
        }

        // Strip trailing slash added by FileSystemHandle for URL semantics.
        // Filesystem operations (read, write, rename) need clean file paths.
        // Use `to_str` (not `to_string_lossy`) so non-UTF-8 paths don't
        // collide via lossy substitutions; require UTF-8 for the trim.
        #[cfg(not(windows))]
        {
            let s = path.to_str().ok_or_else(|| {
                FileSystemError::Io("Path is not valid UTF-8 and cannot be normalized".to_string())
            })?;
            if s.ends_with('/') && s.len() > 1 {
                Ok(PathBuf::from(s.trim_end_matches('/')))
            } else {
                Ok(path)
            }
        }
    }
}

pub(super) async fn ensure_dir(handle: &FileSystemHandle) -> Result<(), FileSystemError> {
    let path: PathBuf = handle.try_into()?;
    fs::create_dir_all(&path)
        .await
        .map_err(|e| FileSystemError::Io(e.to_string()))
}

pub(super) async fn read(handle: &FileSystemHandle) -> Result<Vec<u8>, FileSystemError> {
    let path: PathBuf = handle.try_into()?;
    match fs::read(&path).await {
        Ok(bytes) => Ok(bytes),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            Err(FileSystemError::NotFound(path.display().to_string()))
        }
        Err(e) => Err(FileSystemError::Io(e.to_string())),
    }
}

pub(super) async fn read_optional(
    handle: &FileSystemHandle,
) -> Result<Option<Vec<u8>>, FileSystemError> {
    let path: PathBuf = handle.try_into()?;
    match fs::read(&path).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(FileSystemError::Io(e.to_string())),
    }
}

pub(super) async fn files(handle: &FileSystemHandle) -> Result<Vec<String>, FileSystemError> {
    let io = |error: io::Error| FileSystemError::Io(error.to_string());
    let mut files = Vec::new();
    let mut pending: Vec<(PathBuf, String)> = vec![(handle.try_into()?, String::new())];

    while let Some((directory, prefix)) = pending.pop() {
        let mut entries = match fs::read_dir(&directory).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(io(error)),
        };
        while let Some(entry) = entries.next_entry().await.map_err(io)? {
            let name = entry.file_name().into_string().map_err(|name| {
                FileSystemError::Io(format!("file name {name:?} is not valid UTF-8"))
            })?;
            #[cfg(windows)]
            let name = decode_reserved(&name);
            let path = if prefix.is_empty() {
                name
            } else {
                format!("{prefix}/{name}")
            };
            if entry.file_type().await.map_err(io)?.is_dir() {
                pending.push((entry.path(), path));
            } else {
                files.push(path);
            }
        }
    }

    Ok(files)
}

pub(super) async fn write(
    handle: &FileSystemHandle,
    contents: &[u8],
) -> Result<(), FileSystemError> {
    let path: PathBuf = handle.try_into()?;
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .await
            .map_err(|e| FileSystemError::Io(e.to_string()))?;
    }
    fs::write(&path, contents)
        .await
        .map_err(|e| FileSystemError::Io(e.to_string()))
}

/// Write `contents` to `handle` atomically: stage into a sibling temp file,
/// then `fs::rename` it into place (one atomic syscall on the same filesystem),
/// so a concurrent reader never sees a partial write. A plain `fs::write` is
/// not atomic, which is why the temp+rename is kept on native.
///
/// Two of one path are not ordered, and one that is given up may land after
/// the next. That is for a file whose name says what it holds and that is
/// never removed. Any other is written by [`FileSystemHandle::replace`],
/// [`FileSystemHandle::keep`] or [`FileSystemHandle::swap`].
pub(super) async fn write_atomic(
    handle: &FileSystemHandle,
    contents: &[u8],
) -> Result<(), FileSystemError> {
    let path: PathBuf = handle.try_into()?;
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .await
            .map_err(|e| FileSystemError::Io(e.to_string()))?;
    }

    // A sibling so the rename stays on the same filesystem (atomic).
    let io = |e: io::Error| FileSystemError::Io(e.to_string());
    let tmp = stage(&path, contents, Kept::Plain).await.map_err(io)?;
    place(&tmp, &path).await.map_err(io)
}

/// Who a file is written for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kept {
    /// Whoever the process's umask lets read what it writes.
    Plain,
    /// Its owner, and a group that may write to a directory above it: one
    /// shared on purpose, by users who open the same key. Never everyone.
    /// Of no effect but on Unix: on Windows a file takes the permissions of
    /// its directory.
    Secret,
}

impl FileSystemHandle {
    /// [`write_atomic`](Self::write_atomic) in this process's turn at the
    /// file: one that is given up does not land over a later change of it that
    /// succeeded.
    pub(super) async fn replace(&self, contents: &[u8]) -> Result<(), FileSystemError> {
        let contents = contents.to_vec();
        in_turn(self, move |path| put_now(path, &contents, Kept::Plain)).await
    }

    /// [`replace`](Self::replace) by a secret: a signing key or a site's
    /// credentials, in a file that is never readable by everyone.
    pub(super) async fn write_secret(&self, contents: &[u8]) -> Result<(), FileSystemError> {
        let contents = contents.to_vec();
        in_turn(self, move |path| put_now(path, &contents, Kept::Secret)).await
    }

    /// [`replace`](Self::replace), which leaves a file that holds `contents`
    /// already as it is.
    pub(super) async fn keep(&self, contents: &[u8]) -> Result<(), FileSystemError> {
        let contents = contents.to_vec();
        in_turn(self, move |path| {
            if std::fs::read(path).is_ok_and(|held| held == contents) {
                return Ok(());
            }
            put_now(path, &contents, Kept::Plain)
        })
        .await
    }

    /// [`create_atomic`](Self::create_atomic) of a secret, as
    /// [`write_secret`](Self::write_secret) writes one.
    pub(super) async fn create_secret(&self, contents: &[u8]) -> Result<bool, FileSystemError> {
        create_kept(self, contents, Kept::Secret).await
    }

    /// Take from everyone the right to read the secret kept here, which an
    /// earlier release may have left them. A file everyone may not read is
    /// left as it is, whatever else it allows, and so is one below a directory
    /// everyone may write to, or directories of several groups that may. Where the permissions cannot be changed, as on
    /// a filesystem that is read only, nothing is, and the secret can be used
    /// as before.
    pub(super) async fn narrow_secret(&self) {
        #[cfg(unix)]
        if let Ok(path) = PathBuf::try_from(self) {
            let _ = spawn_blocking(move || narrow(&path)).await;
        }
    }
}

/// Who a directory is for.
#[cfg(unix)]
#[derive(Debug, Clone, Copy)]
struct Permissions {
    mode: u32,
    owner: u32,
    group: u32,
}

#[cfg(unix)]
impl From<&std::fs::Metadata> for Permissions {
    fn from(held: &std::fs::Metadata) -> Self {
        use std::os::unix::fs::MetadataExt as _;
        Self {
            mode: held.mode(),
            owner: held.uid(),
            group: held.gid(),
        }
    }
}

/// Who a file is shared with, by the directories above it: a group that may
/// write to one of them shares what is below it, on purpose.
#[cfg(unix)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shared {
    /// No one.
    No,
    /// This group.
    With(u32),
    /// One of several groups, this one by the looks of it. Without a setgid
    /// bit a directory that dialog makes in a shared one is of the group of
    /// the user who runs it, and under umask 002 that group may write to it.
    /// It cannot be told from one shared with that group.
    Perhaps(u32),
    /// Everyone.
    WithAll,
}

#[cfg(unix)]
impl Shared {
    /// By every directory above `path`, not its own alone: dialog makes that
    /// one, and the umask it runs under may take the group's right to write
    /// to it, however the directory it is made in is shared. A directory is
    /// looked for where it is, not by the symlink it may be named by.
    fn of(path: &Path, file: Permissions) -> Self {
        let own = path.parent().unwrap_or(path);
        let own = std::fs::canonicalize(own).unwrap_or_else(|_| own.to_path_buf());
        let above = own.ancestors().filter_map(|directory| {
            let held = std::fs::metadata(directory).ok()?;
            Some(Permissions::from(&held))
        });
        Self::below(above, file)
    }

    /// `file`, below the directories `above`, the nearest first.
    fn below(above: impl Iterator<Item = Permissions>, file: Permissions) -> Self {
        // As in `/tmp`, everyone may write and none may remove or rename what
        // is another's: each has their own there.
        let above: Vec<_> = above.filter(|held| held.mode & 0o1002 != 0o1002).collect();
        if above.iter().any(|held| held.mode & 0o002 != 0) {
            return Self::WithAll;
        }
        let writes = |held: &&Permissions| held.mode & 0o020 != 0;
        // What the user of the file would have made, without a setgid bit.
        let made = |held: &Permissions| {
            held.owner == file.owner && held.group == file.group && held.mode & 0o2000 == 0
        };
        let Some(nearest) = above.iter().find(writes) else {
            return Self::No;
        };
        if above
            .iter()
            .filter(writes)
            .all(|held| held.group == nearest.group)
        {
            return Self::With(nearest.group);
        }
        let shared = above.iter().filter(writes).find(|held| !made(held));
        Self::Perhaps(shared.unwrap_or(nearest).group)
    }
}

/// Make `file` one of `group`, which its owner may where they are in it.
#[cfg(unix)]
fn give(file: &std::fs::File, held: Permissions, group: u32) -> io::Result<()> {
    match held.group == group {
        true => Ok(()),
        false => std::os::unix::fs::fchown(file, None, Some(group)),
    }
}

/// See [`FileSystemHandle::narrow_secret`]. Goes by the open file, so that one
/// renamed into its place meanwhile is not touched.
///
/// Two users who can open it go on being able to, unless everyone could and
/// nothing says that they share it. So it is left as it is where who shares it
/// cannot be told, or cannot be given it.
#[cfg(unix)]
fn narrow(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt as _;
    if !std::fs::symlink_metadata(path)?.is_file() {
        return Ok(());
    }
    let file = std::fs::File::open(path)?;
    let held = Permissions::from(&file.metadata()?);
    if held.mode & 0o004 == 0 {
        return Ok(());
    }
    let kept = match Shared::of(path, held) {
        Shared::No => 0o700,
        Shared::With(group) => {
            give(&file, held, group)?;
            0o770
        }
        Shared::Perhaps(_) | Shared::WithAll => return Ok(()),
    };
    file.set_permissions(std::fs::Permissions::from_mode(held.mode & kept))
}

/// What a secret is staged with. Its group cannot read it, and not later
/// either by having opened it now. Whether the umask leaves a group anything
/// shows in the right to execute it.
#[cfg(unix)]
const STAGED_SECRET: u32 = 0o610;

/// Let the group that shares what is at `path` read the new and empty `file`
/// that is to be kept there, where the umask leaves a group that. Where
/// it cannot be given to them it is its owner's alone.
#[cfg(unix)]
fn share_secret(file: &std::fs::File, path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt as _;
    let held = Permissions::from(&file.metadata()?);
    if held.mode & 0o777 & !STAGED_SECRET != 0 {
        // A filesystem that keeps no permissions.
        return Ok(());
    }
    let shared = held.mode & 0o010 != 0
        && match Shared::of(path, held) {
            Shared::With(group) | Shared::Perhaps(group) => give(file, held, group).is_ok(),
            // Never for everyone, though any may write beside it.
            Shared::No | Shared::WithAll => false,
        };
    let kept = if shared { 0o640 } else { 0o600 };
    file.set_permissions(std::fs::Permissions::from_mode(kept))
}

/// Do `change` to the file at `handle` on one blocking thread, which owns this
/// process's turn at the path until it is done and which nothing stops. A
/// change whose future is dropped either has not begun and never does, or is
/// done before the next one here begins: it cannot take back one that was
/// answered with success since.
///
/// The order is among the tasks of this process alone. Between two processes
/// the change that lands last stands, as for two made at once.
async fn in_turn<T, F>(handle: &FileSystemHandle, change: F) -> Result<T, FileSystemError>
where
    T: ConditionalSend + 'static,
    F: FnOnce(&Path) -> io::Result<T> + ConditionalSend + 'static,
{
    let path: PathBuf = handle.try_into()?;
    let turn = turn(&path).lock_owned().await;
    spawn_blocking(move || {
        let _turn = turn;
        change(&path)
    })
    .await
    .map_err(io::Error::other)
    .flatten()
    .map_err(|e| FileSystemError::Io(e.to_string()))
}

/// Write `contents` to `path`, whatever is there, on the thread that calls it.
fn put_now(path: &Path, contents: &[u8], kept: Kept) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = stage_now(path, contents, kept)?;
    place_now(&tmp, path)
}

/// Remove the file at `path`, if one is there, on the thread that calls it.
fn remove_now(path: &Path) -> io::Result<()> {
    #[cfg(test)]
    slow::reached(path);
    match std::fs::remove_file(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Rename the staged file at `tmp` to `path`, or remove it.
async fn place(tmp: &Path, path: &Path) -> io::Result<()> {
    let (tmp, path) = (tmp.to_path_buf(), path.to_path_buf());
    spawn_blocking(move || place_now(&tmp, &path))
        .await
        .map_err(io::Error::other)?
}

/// [`place`], on the thread that calls it.
fn place_now(tmp: &Path, path: &Path) -> io::Result<()> {
    #[cfg(test)]
    slow::reached(path);
    let renamed = std::fs::rename(tmp, path);
    if renamed.is_err() {
        let _ = std::fs::remove_file(tmp);
    }
    renamed
}

/// [`FileSystemHandle::swap`]: the lock is taken, the file read and written
/// and the lock given up on one blocking thread, which owns all of it and
/// which nothing stops. What is awaited here is the turn before it, where a
/// future that is dropped has done nothing, and the answer after it.
pub(super) async fn swap<T, E, F>(handle: &FileSystemHandle, decide: F) -> Result<T, E>
where
    T: ConditionalSend + 'static,
    E: From<FileSystemError> + ConditionalSend + 'static,
    F: FnOnce(Option<Vec<u8>>) -> Result<(Swap, T), E> + ConditionalSend + 'static,
{
    let path: PathBuf = handle.try_into()?;
    let turn = turn(&lock_path(&path)).lock_owned().await;
    let swapped = spawn_blocking(move || {
        let io = |e: io::Error| FileSystemError::Io(e.to_string());
        let _guard = LockGuard::beside(&path, turn)?;
        let held = match std::fs::read(&path) {
            Ok(bytes) => Some(bytes),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(io(e).into()),
        };
        let (swap, answer) = decide(held)?;
        match swap {
            Swap::Keep => {}
            Swap::Put(contents) => {
                let tmp = stage_now(&path, &contents, Kept::Plain).map_err(io)?;
                place_now(&tmp, &path).map_err(io)?;
            }
            Swap::Remove => remove_now(&path).map_err(io)?,
        }
        Ok(answer)
    });
    swapped
        .await
        .map_err(|e| FileSystemError::Io(e.to_string()))?
}

/// Write `contents` to `handle` unless a file is there: stage into a sibling
/// temp file, then hard-link it into place, which fails where something is.
///
/// A process that ends between the link and the removal of the staged name
/// leaves the file with two names. Nothing writes through the second one: a
/// staged file is always a new one (see [`open_staged`]).
pub(super) async fn create_atomic(
    handle: &FileSystemHandle,
    contents: &[u8],
) -> Result<bool, FileSystemError> {
    create_kept(handle, contents, Kept::Plain).await
}

async fn create_kept(
    handle: &FileSystemHandle,
    contents: &[u8],
    kept: Kept,
) -> Result<bool, FileSystemError> {
    let staged = contents.to_vec();
    let linked = in_turn(handle, move |path| {
        // Nothing is staged where a file is there already: the contents may
        // be a signing key.
        if std::fs::exists(path)? {
            return Ok(Some(false));
        }
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let tmp = stage_now(path, &staged, kept)?;
        reached(Step::Staged);
        #[cfg(test)]
        slow::reached(path);
        let linked = std::fs::hard_link(&tmp, path);
        reached(Step::Placed);
        let _ = std::fs::remove_file(&tmp);
        Ok(match linked {
            Ok(()) => Some(true),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Some(false),
            // No hard links here.
            Err(_) => None,
        })
    });
    match linked.await? {
        Some(created) => Ok(created),
        None => create_locked(handle, contents, kept).await,
    }
}

/// [`create_atomic`] where there are no hard links: look, then rename the
/// staged file into place, while no other process creates in the directory.
async fn create_locked(
    handle: &FileSystemHandle,
    contents: &[u8],
    kept: Kept,
) -> Result<bool, FileSystemError> {
    let io = |e: io::Error| FileSystemError::Io(e.to_string());
    let path: PathBuf = handle.try_into()?;
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).await.map_err(io)?;
    }
    // The directory's first: whoever holds that alone waits for a file's turn
    // here, and whoever holds a file's waits for nothing.
    let creating = creating(handle, &path).await?;
    let turn = turn(&path).lock_owned().await;
    let contents = contents.to_vec();
    // On one thread that owns the right to create, as in [`swap`]: a create
    // that is given up does not place its file over one made since.
    spawn_blocking(move || {
        let _turn = turn;
        let _creating = creating;
        reached(Step::Locked);
        if std::fs::exists(&path)? {
            return Ok(false);
        }
        let tmp = stage_now(&path, &contents, kept)?;
        reached(Step::Staged);
        place_now(&tmp, &path)?;
        reached(Step::Placed);
        Ok(true)
    })
    .await
    .map_err(io::Error::other)
    .flatten()
    .map_err(io)
}

/// The file whose system lock a process holds while it creates a file in its
/// directory without hard links. It is empty and stays: a file that is removed
/// can be locked by one process under its old name and by another under a new
/// one.
const CREATE_LOCK: &str = ".create.lock";

/// How long a create waits for another process's.
const CREATE_WAIT: Duration = Duration::from_secs(10);

/// The right to create in one directory, given up when dropped.
struct Creating {
    _lock: Lock,
    /// This process's turn at the directory.
    _turn: OwnedMutexGuard<()>,
}

enum Lock {
    /// A lock the system keeps, and drops when the process ends, however it
    /// ends.
    System { _file: std::fs::File },
    /// The lock file of [`lock`], where the system keeps none.
    Named { _guard: LockGuard },
}

/// Wait for the right to create `path`, which `handle` names, in its
/// directory.
async fn creating(handle: &FileSystemHandle, path: &Path) -> Result<Creating, FileSystemError> {
    let at = path.with_file_name(CREATE_LOCK);
    // The turn at the directory's own path, not at the lock file's: a name
    // that comes from outside may be the lock file's, and a create of it would
    // wait for itself.
    let turn = turn(path.parent().unwrap_or(&at)).lock_owned().await;
    let file = {
        let at = at.clone();
        spawn_blocking(move || system_lock(&at, CREATE_WAIT))
            .await
            .map_err(|e| FileSystemError::Io(e.to_string()))?
    };
    let lock = match file {
        Ok(file) => Lock::System { _file: file },
        Err(TryLockError::WouldBlock) => {
            return Err(FileSystemError::Held(format!(
                "Another process has been creating a file in this directory for {} s and holds {}",
                CREATE_WAIT.as_secs(),
                at.display()
            )));
        }
        // No system locks here either. Any other error is refused: another
        // process may hold the system's lock, which the lock file does not
        // see.
        Err(TryLockError::Error(error)) if error.kind() == io::ErrorKind::Unsupported => {
            let guard = lock(handle).await.map_err(|error| {
                FileSystemError::Held(format!(
                    "{error}. This filesystem has neither hard links nor system locks, so the \
                     lock of a process that was killed stays: delete {} if no other process is \
                     starting here",
                    lock_path(path).display()
                ))
            })?;
            Lock::Named { _guard: guard }
        }
        Err(TryLockError::Error(error)) => {
            return Err(FileSystemError::Io(format!(
                "Cannot lock {} to create a file beside it: {error}",
                at.display()
            )));
        }
    };
    Ok(Creating {
        _lock: lock,
        _turn: turn,
    })
}

/// Take the system's exclusive lock on the file at `path`, making the file
/// where there is none, or answer that another holds it still after `wait`.
///
/// Another user's file is one this user may only read, which is enough to
/// lock it. An error of kind `Unsupported` comes from the lock alone, and
/// says that the filesystem keeps none.
fn system_lock(path: &Path, wait: Duration) -> Result<std::fs::File, TryLockError> {
    let opened = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(path);
    let file = match opened {
        Err(error) if error.kind() == io::ErrorKind::PermissionDenied => std::fs::File::open(path),
        opened => opened,
    }
    .map_err(|error| TryLockError::Error(io::Error::other(error)))?;
    let until = Instant::now() + wait;
    loop {
        match file.try_lock() {
            Err(TryLockError::WouldBlock) if Instant::now() < until => {
                sleep(Duration::from_millis(5));
            }
            Ok(()) => return Ok(file),
            Err(error) => return Err(error),
        }
    }
}

/// Where a create stands, for the tests that end a process there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    /// The directory's lock is held.
    Locked,
    /// The contents are in a staged file.
    Staged,
    /// The file has its name.
    Placed,
}

#[cfg(not(test))]
fn reached(_step: Step) {}

#[cfg(test)]
fn reached(step: Step) {
    if env::var(tests::ENDS_AT).is_ok_and(|at| at == format!("{step:?}")) {
        std::process::exit(tests::ENDED);
    }
}

/// A file system that takes a while over one change, for the tests that give
/// up a write while it runs.
#[cfg(test)]
pub(super) mod slow {
    use parking_lot::Mutex;
    use std::future::poll_fn;
    use std::path::{Path, PathBuf};
    use std::pin::pin;
    use std::task::Poll;
    use std::thread::sleep;
    use std::time::Duration;

    static NEXT: Mutex<Vec<(PathBuf, Duration)>> = Mutex::new(Vec::new());

    /// Have the next rename or link onto `path`, or removal of it, take `time`.
    pub(in super::super) fn next(path: &Path, time: Duration) {
        NEXT.lock().push((path.to_path_buf(), time));
    }

    /// Poll `future` up to `polls` times, then drop it where it stands.
    pub(in super::super) async fn give_up<T>(
        future: impl Future<Output = T>,
        polls: usize,
    ) -> Option<T> {
        let mut future = pin!(future);
        let mut polled = 0;
        poll_fn(|cx| match future.as_mut().poll(cx) {
            Poll::Ready(answer) => Poll::Ready(Some(answer)),
            Poll::Pending => {
                polled += 1;
                match polled < polls {
                    true => Poll::Pending,
                    false => Poll::Ready(None),
                }
            }
        })
        .await
    }

    /// A rename or a link onto `path`, or its removal, is about to run.
    pub(super) fn reached(path: &Path) {
        let time = {
            let mut next = NEXT.lock();
            let found = next.iter().position(|(at, _)| at == path);
            found.map(|at| next.swap_remove(at).1)
        };
        if let Some(time) = time {
            sleep(time);
        }
    }
}

/// How many names a staged file is tried under. A second try means that a
/// random name was taken.
const STAGE_ATTEMPTS: usize = 8;

/// Write `contents` to a new file beside `path`, and say where. A file that
/// could not be written whole is removed.
async fn stage(path: &Path, contents: &[u8], kept: Kept) -> io::Result<PathBuf> {
    let (path, contents) = (path.to_path_buf(), contents.to_vec());
    spawn_blocking(move || stage_now(&path, &contents, kept))
        .await
        .map_err(io::Error::other)?
}

/// [`stage`], on the thread that calls it.
fn stage_now(path: &Path, contents: &[u8], kept: Kept) -> io::Result<PathBuf> {
    let (mut file, tmp) = open_staged(path, kept, token)?;
    if let Err(error) = file.write_all(contents) {
        drop(file);
        let _ = std::fs::remove_file(&tmp);
        return Err(error);
    }
    Ok(tmp)
}

/// Create the file a write of `path` is staged in: a sibling named by
/// `token`, which must be random. A file that is there is never opened,
/// whoever left it: it can be the second name of a file that was kept. A
/// process id would not do for a name, as each container counts its own.
///
/// One that is [`Kept::Secret`] has the permissions it is to keep while it is
/// still empty.
fn open_staged(
    path: &Path,
    kept: Kept,
    mut token: impl FnMut() -> u64,
) -> io::Result<(std::fs::File, PathBuf)> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    if kept == Kept::Secret {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(STAGED_SECRET);
    }
    #[cfg(not(unix))]
    let _ = kept;
    let mut taken = None;
    for _ in 0..STAGE_ATTEMPTS {
        let tmp = sibling(path, &format!(".{:016x}.tmp", token()));
        match options.open(&tmp) {
            Ok(file) => {
                #[cfg(unix)]
                if kept == Kept::Secret
                    && let Err(error) = share_secret(&file, path)
                {
                    let _ = std::fs::remove_file(&tmp);
                    return Err(error);
                }
                return Ok((file, tmp));
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => taken = Some(error),
            Err(error) => return Err(error),
        }
    }
    Err(taken.unwrap_or_else(|| io::ErrorKind::AlreadyExists.into()))
}

pub(super) async fn rename(
    from: &FileSystemHandle,
    to: &FileSystemHandle,
) -> Result<(), FileSystemError> {
    let from_path: PathBuf = from.try_into()?;
    let to_path: PathBuf = to.try_into()?;
    fs::rename(&from_path, &to_path)
        .await
        .map_err(|e| FileSystemError::Io(e.to_string()))
}

/// In this process's turn at the file, as [`FileSystemHandle::replace`] is.
pub(super) async fn remove(handle: &FileSystemHandle) -> Result<(), FileSystemError> {
    in_turn(handle, remove_now).await
}

pub(super) async fn list(handle: &FileSystemHandle) -> Result<Vec<String>, FileSystemError> {
    let path: PathBuf = handle.try_into()?;
    let mut entries = match fs::read_dir(&path).await {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(FileSystemError::Io(e.to_string())),
    };

    let mut names = Vec::new();
    while let Some(entry) = entries
        .next_entry()
        .await
        .map_err(|e| FileSystemError::Io(e.to_string()))?
    {
        if let Some(name) = entry.file_name().to_str() {
            // On-disk names are escaped (see `encode_windows_path`); decode
            // so callers always see logical names and re-encode correctly on
            // the next resolve.
            #[cfg(windows)]
            names.push(decode_reserved(name));
            #[cfg(not(windows))]
            names.push(name.to_string());
        }
    }
    Ok(names)
}

pub(super) async fn size(handle: &FileSystemHandle) -> Result<Option<u64>, FileSystemError> {
    let path: PathBuf = handle.try_into()?;
    match fs::metadata(&path).await {
        Ok(metadata) if metadata.is_file() => Ok(Some(metadata.len())),
        Ok(_) => Ok(None),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(FileSystemError::Io(error.to_string())),
    }
}

pub(super) async fn read_at(
    handle: &FileSystemHandle,
    offset: u64,
    len: usize,
) -> Result<Vec<u8>, FileSystemError> {
    let path: PathBuf = handle.try_into()?;
    let io = |e: io::Error| FileSystemError::Io(e.to_string());
    let mut file = match fs::File::open(&path).await {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Err(FileSystemError::NotFound(path.display().to_string()));
        }
        Err(e) => return Err(io(e)),
    };
    file.seek(SeekFrom::Start(offset)).await.map_err(io)?;
    let mut bytes = Vec::with_capacity(len);
    file.take(len as u64)
        .read_to_end(&mut bytes)
        .await
        .map_err(io)?;
    Ok(bytes)
}

pub(super) async fn write_at(
    handle: &FileSystemHandle,
    offset: u64,
    bytes: &[u8],
) -> Result<(), FileSystemError> {
    let path: PathBuf = handle.try_into()?;
    let io = |e: io::Error| FileSystemError::Io(e.to_string());
    let mut file = match fs::OpenOptions::new().write(true).open(&path).await {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Err(FileSystemError::NotFound(path.display().to_string()));
        }
        Err(e) => return Err(io(e)),
    };
    file.seek(SeekFrom::Start(offset)).await.map_err(io)?;
    file.write_all(bytes).await.map_err(io)?;
    file.flush().await.map_err(io)
}

pub(super) async fn sync(handle: &FileSystemHandle) -> Result<(), FileSystemError> {
    let path: PathBuf = handle.try_into()?;
    // Windows flushes a file through a handle that can write to it alone.
    match fs::OpenOptions::new().write(true).open(&path).await {
        Ok(file) => file
            .sync_data()
            .await
            .map_err(|e| FileSystemError::Io(e.to_string())),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(FileSystemError::Io(e.to_string())),
    }
}

pub(super) async fn exists(handle: &FileSystemHandle) -> bool {
    let Ok(path) = PathBuf::try_from(handle) else {
        return false;
    };
    path.exists()
}

/// Open a streaming reader over the file, starting at `offset` and yielding at
/// most `len` bytes (all of it when `len` is `None`). Chunks are owned `Vec`s
/// so nothing buffers the whole file.
pub(super) async fn open_reader(
    handle: &FileSystemHandle,
    offset: u64,
    len: Option<u64>,
) -> Result<FileReader, FileSystemError> {
    let path: PathBuf = handle.try_into()?;
    let mut file = fs::File::open(&path)
        .await
        .map_err(|e| FileSystemError::Io(e.to_string()))?;
    if offset > 0 {
        file.seek(SeekFrom::Start(offset))
            .await
            .map_err(|e| FileSystemError::Io(e.to_string()))?;
    }
    let stream = try_stream! {
        let mut file = file;
        let mut remaining = len;
        let mut buf = vec![0u8; STREAM_CHUNK_SIZE];
        loop {
            let cap = match remaining {
                Some(0) => break,
                Some(r) => (r as usize).min(STREAM_CHUNK_SIZE),
                None => STREAM_CHUNK_SIZE,
            };
            let read = file
                .read(&mut buf[..cap])
                .await
                .map_err(|e| FileSystemError::Io(e.to_string()))?;
            if read == 0 {
                break;
            }
            if let Some(r) = remaining.as_mut() {
                *r -= read as u64;
            }
            yield buf[..read].to_vec();
        }
    };
    Ok(Box::pin(stream))
}

/// Open a streaming writer that stages into a sibling temp file and renames it
/// into place on [`FileWriter::finish`] — the same atomic temp+rename
/// `write_atomic` uses, but fed incrementally so multi-gigabyte content never
/// lands in a single buffer.
pub(super) async fn open_writer(handle: &FileSystemHandle) -> Result<FileWriter, FileSystemError> {
    let target: PathBuf = handle.try_into()?;
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)
            .await
            .map_err(|e| FileSystemError::Io(e.to_string()))?;
    }
    let (file, tmp) =
        open_staged(&target, Kept::Plain, token).map_err(|e| FileSystemError::Io(e.to_string()))?;
    let file = fs::File::from_std(file);
    Ok(FileWriter {
        file,
        tmp,
        target,
        settled: false,
    })
}

/// A streaming, atomically-committed file writer. Bytes go to a temp file;
/// [`finish`](Self::finish) flushes and renames it into place. Dropping without
/// `finish` removes the temp file, so a write that does not end keeps nothing.
pub struct FileWriter {
    file: fs::File,
    tmp: PathBuf,
    target: PathBuf,
    /// Whether the temp file is gone: moved into place, or removed.
    settled: bool,
}

impl Drop for FileWriter {
    fn drop(&mut self) {
        if !self.settled {
            let _ = std::fs::remove_file(&self.tmp);
        }
    }
}

impl FileWriter {
    /// Append a chunk to the staged file.
    pub async fn write_all(&mut self, bytes: &[u8]) -> Result<(), FileSystemError> {
        self.file
            .write_all(bytes)
            .await
            .map_err(|e| FileSystemError::Io(e.to_string()))
    }

    /// Flush and atomically move the staged file into place.
    pub async fn finish(self) -> Result<(), FileSystemError> {
        let target = self.target.clone();
        self.finish_to_path(&target).await
    }

    /// Flush and atomically move the staged file to `dest` instead of the
    /// handle it was opened on. Lets a content-addressed writer pick the final
    /// path (the hash) only once the content has been streamed and hashed.
    pub async fn finish_to(self, dest: &FileSystemHandle) -> Result<(), FileSystemError> {
        let dest_path: PathBuf = dest.try_into()?;
        self.finish_to_path(&dest_path).await
    }

    async fn finish_to_path(mut self, dest: &PathBuf) -> Result<(), FileSystemError> {
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)
                .await
                .map_err(|e| FileSystemError::Io(e.to_string()))?;
        }
        self.file
            .flush()
            .await
            .map_err(|e| FileSystemError::Io(e.to_string()))?;
        self.file
            .sync_all()
            .await
            .map_err(|e| FileSystemError::Io(e.to_string()))?;
        match fs::rename(&self.tmp, dest).await {
            Ok(()) => {
                self.settled = true;
                Ok(())
            }
            Err(e) => {
                let _ = fs::remove_file(&self.tmp).await;
                self.settled = true;
                Err(FileSystemError::Io(e.to_string()))
            }
        }
    }

    /// Discard the staged content without committing it.
    pub async fn discard(mut self) -> Result<(), FileSystemError> {
        let _ = fs::remove_file(&self.tmp).await;
        self.settled = true;
        Ok(())
    }
}

/// Take the write lock of the cell at `handle`: in this process, a turn among
/// the tasks writing the same cell, waited for; then the lock file at
/// `{path}.lock` (see [`LockGuard`]), which another process may hold, and
/// which is not waited for.
///
/// Two tasks of one process writing one cell therefore take turns, and
/// the second compares against what the first wrote, as a write to a
/// volatile or IndexedDB cell does. Only a holder in another process
/// refuses the write, with [`FileSystemError::Held`].
pub(super) async fn lock(handle: &FileSystemHandle) -> Result<LockGuard, FileSystemError> {
    let path: PathBuf = handle.try_into()?;
    let turn = turn(&lock_path(&path)).lock_owned().await;
    LockGuard::beside(&path, turn)
}

/// The turns of this process's writers, by lock file, or by the file itself
/// where they take turns and no lock file ([`in_turn`]), or by the directory
/// for a create in it ([`creating`]): an entry lives while
/// some task holds or waits for its turn, since each holds the turn's
/// `Arc`. A lock file nobody holds or waits for keeps no entry beyond the
/// next miss, which drops every entry no task holds, so the map holds at
/// most one entry per cell being written at once, and one more.
static TURNS: LazyLock<Mutex<HashMap<PathBuf, Weak<AsyncMutex<()>>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// The turn the writers of the file at `path` take in this process.
fn turn(path: &Path) -> Arc<AsyncMutex<()>> {
    let mut turns = TURNS.lock();
    if let Some(turn) = turns.get(path).and_then(Weak::upgrade) {
        return turn;
    }
    turns.retain(|_, turn| turn.strong_count() > 0);
    let turn = Arc::new(AsyncMutex::new(()));
    turns.insert(path.to_path_buf(), Arc::downgrade(&turn));
    turn
}

/// The lock file for the cell at `path`: `{path}.lock`. The suffix is
/// appended rather than set as the extension, so cells `a.x` and `a.y` get
/// locks of their own instead of sharing `a.lock`.
pub(super) fn lock_path(path: &Path) -> PathBuf {
    sibling(path, ".lock")
}

/// `path` with `suffix` appended to its last component.
fn sibling(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

/// How many times [`LockGuard::acquire`] tries to claim the lock: once, and
/// once more when the lock file it found was released, or was recovered
/// from a holder that is gone, before it could read it.
const CLAIM_ATTEMPTS: usize = 2;

/// A cell's write lock: the lock file `{cell}.lock`, holding `"{pid} {token}"`
/// for the process that holds it and a random token naming this one hold.
///
/// The lock is a plain file rather than an OS lock (`flock`), so it works on
/// network and FUSE filesystems, where an OS lock errors or is silently not
/// enforced. It follows four rules:
///
/// - **A lock file is held unless proven otherwise.** One that is empty or
///   does not read as `pid token` is held, and is never deleted: it may be a
///   writer that has created it and not yet written it. The one exception is
///   a bare decimal `pid`, the lock file the previous release wrote, which
///   reads as `pid 0`: held while that process runs, recovered like any
///   other once it is gone.
/// - **A claim never shows an empty lock file.** The content is written to a
///   temporary file `{lock}.{pid}.{token}.tmp` first and hard-linked to the
///   lock path, which fails atomically if a lock file is there. Where hard
///   links are not supported, the lock file is created with `create_new` and
///   written after; by the first rule, a writer that arrives in between is
///   refused. (A half-written `pid token` there can read as a bare PID, but
///   recovering it needs a hard link, which such a filesystem refuses.)
/// - **A lock whose holder is gone is recovered by one writer.** A writer that
///   reads `pid token` naming a process that is not running links the lock
///   file to `{lock}.stale.{token}`, a name only one writer can create. It
///   then checks that the file it linked still reads what it read (the lock
///   may have been recovered and claimed again in between), removes the lock
///   file, removes its link, and claims again.
/// - **A guard releases only its own hold.** On drop it removes the lock file
///   if the file still reads this guard's `pid token`, and leaves it
///   otherwise. No running holder's lock is ever recovered, so nothing
///   replaces the file between that read and the removal.
///
/// A writer that finds the lock held is refused at once with
/// [`FileSystemError::Held`]; nothing waits here. A lock naming this process
/// is held, so two tasks of one process exclude each other; [`lock`] has
/// them take turns before they reach it.
///
/// Whether a holder is running is asked of the OS, in this process's PID
/// namespace: writers sharing a store must share one (a writer in another
/// container sees a PID that means nothing here). If a gone holder's PID has
/// since been given to another process, its lock looks held until the lock
/// file is deleted by hand. So does a gone holder's lock on a filesystem
/// without hard links, and one whose recovery was interrupted by a crash
/// (delete its `{lock}.stale.{token}` too).
pub(super) struct LockGuard {
    path: PathBuf,
    content: String,
    /// This process's turn at the cell, when [`lock`] took one: given up
    /// only after [`Drop`] has removed the lock file, so the next task of
    /// this process finds the file gone.
    turn: Option<OwnedMutexGuard<()>>,
}

/// What a writer that found the lock file learned by reading it.
enum Holder {
    /// The lock file was gone by the time it was read.
    Released,
    /// Held: by a running process, by this one, or by a writer whose
    /// content does not read as `pid token`.
    Held,
    /// Names a process that is not running.
    Gone {
        /// The content read, which recovery checks the file still holds.
        content: Vec<u8>,
        /// The gone holder's token, which names the recovery link.
        token: u64,
    },
}

impl LockGuard {
    /// Take the lock of the cell at `path`, whose `turn` in this process the
    /// caller waited for.
    fn beside(path: &Path, turn: OwnedMutexGuard<()>) -> Result<Self, FileSystemError> {
        let path = lock_path(path);
        // Ensure parent directory exists for the lock file
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| FileSystemError::Io(e.to_string()))?;
        }
        let mut guard = Self::acquire(path)?;
        guard.turn = Some(turn);
        Ok(guard)
    }

    /// Take the lock at the given path.
    ///
    /// If the lock is held, returns [`FileSystemError::Held`] immediately
    /// rather than waiting; the caller decides whether to try again.
    fn acquire(path: PathBuf) -> Result<Self, FileSystemError> {
        let pid = std::process::id();
        for _ in 0..CLAIM_ATTEMPTS {
            if let Some(guard) = Self::claim(&path, pid)? {
                return Ok(guard);
            }
            match holder(&path, pid)? {
                Holder::Released => {}
                Holder::Held => break,
                Holder::Gone { content, token } => recover(&path, &content, token)?,
            }
        }
        Err(FileSystemError::Held(format!(
            "Concurrent write in progress (lock {} held)",
            path.display()
        )))
    }

    /// Create the lock file with this hold's content already in it, or
    /// return `None` if a lock file is there.
    fn claim(path: &Path, pid: u32) -> Result<Option<Self>, FileSystemError> {
        let token = token();
        let content = format!("{pid} {token}");
        let tmp = sibling(path, &format!(".{pid}.{token}.tmp"));
        write_new(&tmp, content.as_bytes()).map_err(|e| {
            FileSystemError::Lock(format!("Failed to create lock file {}: {e}", tmp.display()))
        })?;
        let linked = std::fs::hard_link(&tmp, path);
        let _ = std::fs::remove_file(&tmp);
        let created = match linked {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => return Ok(None),
            // No hard links here: create the file and write it after.
            Err(_) => write_new(path, content.as_bytes()),
        };
        match created {
            Ok(()) => Ok(Some(Self {
                path: path.to_path_buf(),
                content,
                turn: None,
            })),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Ok(None),
            Err(e) => Err(FileSystemError::Lock(format!(
                "Failed to acquire lock {}: {e}",
                path.display()
            ))),
        }
    }
}

impl Drop for LockGuard {
    fn drop(&mut self) {
        if std::fs::read(&self.path).is_ok_and(|now| now == self.content.as_bytes()) {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// Create the file at `path`, which must not exist, holding `content`. A
/// file that was created but could not be written is removed.
fn write_new(path: &Path, content: &[u8]) -> io::Result<()> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    if let Err(e) = file.write_all(content) {
        drop(file);
        let _ = std::fs::remove_file(path);
        return Err(e);
    }
    Ok(())
}

/// Read the lock file at `path`, which a claim found there, and say who
/// holds it.
fn holder(path: &Path, pid: u32) -> Result<Holder, FileSystemError> {
    let content = match std::fs::read(path) {
        Ok(content) => content,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Holder::Released),
        Err(e) => {
            return Err(FileSystemError::Lock(format!(
                "Failed to read lock {}: {e}",
                path.display()
            )));
        }
    };
    match parse_holder(&content) {
        Some((holder, token)) if holder != pid && !is_running(holder) => {
            Ok(Holder::Gone { content, token })
        }
        _ => Ok(Holder::Held),
    }
}

/// Remove the lock file at `path` if it still holds `content`, the lock of
/// a holder that is gone, unless another writer is recovering it.
fn recover(path: &Path, content: &[u8], token: u64) -> Result<(), FileSystemError> {
    let link = sibling(path, &format!(".stale.{token}"));
    match std::fs::hard_link(path, &link) {
        Ok(()) => {}
        // Another writer is recovering it, or already has.
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::AlreadyExists | io::ErrorKind::NotFound
            ) =>
        {
            return Ok(());
        }
        Err(e) => {
            return Err(FileSystemError::Lock(format!(
                "Cannot recover lock {} from a holder that is gone ({e}); \
                 delete it by hand if no writer is running",
                path.display()
            )));
        }
    }
    // The link names the file that was at the lock path when it was made.
    // If that is still the gone holder's, nobody else can remove it while
    // the link exists, so removing the lock path removes that file.
    let unchanged = std::fs::read(&link).is_ok_and(|now| now == content);
    let removed = if unchanged {
        match std::fs::remove_file(path) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        }
    } else {
        Ok(())
    };
    let _ = std::fs::remove_file(&link);
    removed.map_err(|e| {
        FileSystemError::Lock(format!("Failed to recover lock {}: {e}", path.display()))
    })
}

/// Read a lock file's content as `"{pid} {token}"`, both decimal, or as a
/// bare decimal `"{pid}"`, the lock file the previous release (`pidlock`)
/// wrote, which reads as token `0`. A PID no process can have (zero, or past
/// `i32::MAX`) does not read.
fn parse_holder(content: &[u8]) -> Option<(u32, u64)> {
    let text = std::str::from_utf8(content).ok()?;
    let (pid, token) = text.split_once(' ').unwrap_or((text, "0"));
    let decimal = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if !decimal(pid) || !decimal(token) {
        return None;
    }
    let pid: u32 = pid.parse().ok()?;
    if pid == 0 || i32::try_from(pid).is_err() {
        return None;
    }
    Some((pid, token.parse().ok()?))
}

/// A token for one hold: random, so two holds by one process, or by two
/// processes given the same PID, do not share one.
fn token() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    // `RandomState` is seeded from the OS's random source.
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u64(COUNTER.fetch_add(1, Ordering::Relaxed));
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or_default();
    hasher.write_u128(now);
    hasher.finish()
}

/// Whether the process `pid` is running, in this process's PID namespace.
/// Anything short of proof that it is not counts as running.
#[cfg(unix)]
// Predates the no-unsafe rule (.claude/rules/no-unsafe.md); do not add more.
#[allow(unsafe_code)]
fn is_running(pid: u32) -> bool {
    let Ok(pid) = libc::pid_t::try_from(pid) else {
        return true;
    };
    // SAFETY: signal 0 delivers nothing; `kill` only checks that `pid`
    // exists and could be signalled, and `pid` is positive, so it names one
    // process rather than a group.
    if unsafe { libc::kill(pid, 0) } == 0 {
        return true;
    }
    // EPERM: it exists, and belongs to another user.
    io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
}

/// Whether the process `pid` is running. Anything short of proof that it is
/// not counts as running.
#[cfg(windows)]
// Predates the no-unsafe rule (.claude/rules/no-unsafe.md); do not add more.
#[allow(unsafe_code)]
fn is_running(pid: u32) -> bool {
    use windows_sys::Win32::Foundation::{
        CloseHandle, ERROR_INVALID_PARAMETER, GetLastError, STILL_ACTIVE,
    };
    use windows_sys::Win32::System::Threading::{
        GetExitCodeProcess, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
    };
    // SAFETY: `OpenProcess` takes no pointers; the handle it returns is
    // checked for null, passed only to `GetExitCodeProcess` with a valid
    // out-pointer, and closed once.
    unsafe {
        let process = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid);
        if process.is_null() {
            // No process has this id; access denied means one does.
            return GetLastError() != ERROR_INVALID_PARAMETER;
        }
        let mut code = 0u32;
        let read = GetExitCodeProcess(process, &mut code);
        CloseHandle(process);
        read == 0 || code == STILL_ACTIVE as u32
    }
}

/// No way to ask on this platform: every holder counts as running.
#[cfg(not(any(unix, windows)))]
fn is_running(_pid: u32) -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Barrier};

    /// A PID no process has: Linux's `pid_max` is at most 2^22.
    const GONE_PID: u32 = 999_999_999;

    /// Set in a child run of a test: the step of a create it ends at.
    pub(super) const ENDS_AT: &str = "DIALOG_CREATE_ENDS_AT";

    /// The exit status of a child that ended there.
    pub(super) const ENDED: i32 = 86;

    /// Set in a child run of a test: the directory it creates in, and whether
    /// it does so without hard links.
    const CREATES_IN: &str = "DIALOG_CREATES_IN";
    const WITHOUT_LINKS: &str = "DIALOG_CREATES_WITHOUT_LINKS";

    /// The names in `dir`, sorted.
    fn names(dir: &Path) -> anyhow::Result<Vec<String>> {
        let mut names = std::fs::read_dir(dir)?
            .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
            .collect::<anyhow::Result<Vec<_>>>()?;
        names.sort();
        Ok(names)
    }

    /// Of the threads that create one file at once, one writes it, whether
    /// the file is linked into place or, where there are no hard links,
    /// written under its lock. Nothing is left beside it.
    #[dialog_common::test]
    async fn it_lets_one_of_several_creates_write() -> anyhow::Result<()> {
        const WRITERS: usize = 6;
        for locked in [false, true] {
            for round in 0..100 {
                let dir = tempfile::tempdir()?;
                let at = dir.path().join("at");
                std::fs::create_dir(&at)?;
                let handle = FileSystemHandle::try_from(at.clone())?.resolve("self")?;
                let start = Barrier::new(WRITERS);
                let wrote = std::thread::scope(|scope| {
                    let writers: Vec<_> = (0..WRITERS)
                        .map(|writer| {
                            let (handle, start) = (&handle, &start);
                            scope.spawn(move || -> anyhow::Result<bool> {
                                let runtime = tokio::runtime::Builder::new_current_thread()
                                    .enable_all()
                                    .build()?;
                                let contents = format!("writer {writer}");
                                start.wait();
                                Ok(runtime.block_on(async {
                                    match locked {
                                        false => create_atomic(handle, contents.as_bytes()).await,
                                        true => {
                                            create_locked(handle, contents.as_bytes(), Kept::Plain)
                                                .await
                                        }
                                    }
                                })?)
                            })
                        })
                        .collect();
                    writers
                        .into_iter()
                        .map(|writer| writer.join().expect("a writer ends"))
                        .collect::<anyhow::Result<Vec<_>>>()
                })?;
                let first = wrote.iter().position(|wrote| *wrote);
                assert_eq!(
                    wrote.iter().filter(|wrote| **wrote).count(),
                    1,
                    "round {round}, locked {locked}: {wrote:?}"
                );
                let held = String::from_utf8(read(&handle).await?)?;
                assert_eq!(Some(held), first.map(|writer| format!("writer {writer}")));
                let left = names(&at)?;
                match locked {
                    false => assert_eq!(left, ["self"]),
                    true => assert_eq!(left, [CREATE_LOCK, "self"]),
                }
            }
        }
        Ok(())
    }

    /// Create `name` in `dir`, as a filesystem with or without hard links does.
    async fn create(dir: &Path, name: &str, linked: bool) -> anyhow::Result<bool> {
        let handle = FileSystemHandle::try_from(dir.to_path_buf())?.resolve(name)?;
        Ok(match linked {
            true => create_atomic(&handle, name.as_bytes()).await?,
            false => create_locked(&handle, name.as_bytes(), Kept::Plain).await?,
        })
    }

    /// A process that ends at any step of a create, with or without hard
    /// links, keeps no later one from creating the same file or another, and
    /// no later create changes the file it had put in place.
    ///
    /// The names differ after the last dot alone.
    #[dialog_common::test]
    async fn it_creates_after_a_process_that_ended_at_any_step() -> anyhow::Result<()> {
        const NAMES: [&str; 3] = ["org.app.one", "org.app.two", "org.app.three"];
        if let Some(dir) = env::var_os(CREATES_IN) {
            create(
                Path::new(&dir),
                NAMES[0],
                env::var_os(WITHOUT_LINKS).is_none(),
            )
            .await?;
            return Ok(());
        }
        for (linked, step) in [
            (true, Step::Staged),
            (true, Step::Placed),
            (false, Step::Locked),
            (false, Step::Staged),
            (false, Step::Placed),
        ] {
            let dir = tempfile::tempdir()?;
            let mut child = std::process::Command::new(env::current_exe()?);
            child
                .args([
                    "--exact",
                    "storage::provider::fs::native::tests::it_creates_after_a_process_that_ended_at_any_step",
                ])
                .env(CREATES_IN, dir.path())
                .env(ENDS_AT, format!("{step:?}"))
                .stdout(std::process::Stdio::null());
            if !linked {
                child.env(WITHOUT_LINKS, "1");
            }
            assert_eq!(child.status()?.code(), Some(ENDED), "{linked} {step:?}");

            let read = |name: &str| std::fs::read_to_string(dir.path().join(name));
            let kept = step == Step::Placed;
            assert_eq!(read(NAMES[0]).is_ok(), kept, "{linked} {step:?}");
            for name in [NAMES[1], NAMES[0], NAMES[2]] {
                let created = create(dir.path(), name, linked).await?;
                assert_eq!(created, name != NAMES[0] || !kept, "{linked} {step:?}");
                assert!(!create(dir.path(), name, linked).await?);
            }
            for name in NAMES {
                assert_eq!(read(name)?, name, "{linked} {step:?}");
            }
        }
        Ok(())
    }

    /// A staged file that was left behind is not opened, even by a process
    /// that comes to its name, as one with the same process id could: here it
    /// is the second name of a kept file.
    #[dialog_common::test]
    fn it_never_writes_a_staged_file_that_is_there() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let kept = dir.path().join("one");
        let (mut file, left) = open_staged(&kept, Kept::Plain, || 7)?;
        file.write_all(b"kept")?;
        std::fs::hard_link(&left, &kept)?;

        let mut tokens = [7, 7, 8].into_iter();
        let (mut file, staged) = open_staged(&kept, Kept::Plain, || tokens.next().unwrap_or(9))?;
        file.write_all(b"another")?;
        assert_ne!(staged, left);
        assert_eq!(std::fs::read(&kept)?, b"kept");

        let taken = open_staged(&kept, Kept::Plain, || 7).map(|_| ());
        assert!(matches!(taken, Err(e) if e.kind() == io::ErrorKind::AlreadyExists));
        assert_eq!(std::fs::read(&kept)?, b"kept");
        Ok(())
    }

    /// A lock the system keeps is waited for, and refused with the file's name
    /// while its holder goes on.
    #[dialog_common::test]
    fn it_waits_for_the_system_lock() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let at = dir.path().join(CREATE_LOCK);
        let held = system_lock(&at, Duration::ZERO)?;
        assert!(matches!(
            system_lock(&at, Duration::from_millis(20)),
            Err(TryLockError::WouldBlock)
        ));
        std::thread::scope(|scope| {
            let waits = scope.spawn(|| system_lock(&at, Duration::from_secs(30)));
            sleep(Duration::from_millis(20));
            drop(held);
            assert!(waits.join().expect("a waiter ends").is_ok());
        });
        Ok(())
    }

    /// The staged file of a secret is its owner's alone while it is empty.
    #[cfg(unix)]
    #[dialog_common::test]
    fn it_stages_a_secret_for_its_owner_alone() -> anyhow::Result<()> {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir()?;
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755))?;
        let (file, _) = open_staged(&dir.path().join("self"), Kept::Secret, token)?;
        let held = file.metadata()?;
        assert_eq!(held.len(), 0);
        assert_eq!(held.permissions().mode() & 0o777, 0o600);
        Ok(())
    }

    /// Who shares a file, told from the directories above it, the nearest
    /// first. The user and group of the file are 1001; 2000 is another group
    /// that the user is in.
    #[cfg(unix)]
    #[dialog_common::test]
    fn it_tells_who_shares_a_file_from_the_directories_above_it() {
        let held = |(mode, owner, group)| Permissions { mode, owner, group };
        let (root, home) = ((0o755, 0, 0), (0o755, 1001, 1001));
        let shared = (0o2775, 0, 2000);
        let unmarked = (0o775, 0, 2000);
        for (above, group, told) in [
            (vec![home, root], 1001, Shared::No),
            // Made under umask 022 in one that is shared, and under 002.
            (
                vec![(0o2755, 1001, 2000), shared, root],
                2000,
                Shared::With(2000),
            ),
            (
                vec![(0o2775, 1001, 2000), shared, root],
                2000,
                Shared::With(2000),
            ),
            // As before, where a directory has the group of who makes it.
            (vec![home, unmarked, root], 1001, Shared::With(2000)),
            (
                vec![(0o775, 1001, 1001), unmarked, root],
                1001,
                Shared::Perhaps(2000),
            ),
            // One's own, under umask 002.
            (
                vec![(0o775, 1001, 1001), home, root],
                1001,
                Shared::With(1001),
            ),
            // Shared twice: by the nearest, if either.
            (
                vec![shared, (0o2775, 0, 3000), root],
                2000,
                Shared::Perhaps(2000),
            ),
            (vec![home, (0o1777, 0, 0), root], 1001, Shared::No),
            (vec![home, (0o777, 0, 0), root], 1001, Shared::WithAll),
        ] {
            let file = held((0o644, 1001, group));
            let by = Shared::below(above.iter().copied().map(held), file);
            assert_eq!(by, told, "{above:?}");
        }
    }

    /// A lock file that cannot be opened may be held by another process, so a
    /// create there is refused and writes nothing. A directory stands for the
    /// file of another user, which root could open.
    #[dialog_common::test]
    async fn it_refuses_to_create_where_the_system_lock_cannot_be_opened() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        std::fs::create_dir(dir.path().join(CREATE_LOCK))?;
        let handle = FileSystemHandle::try_from(dir.path().join("self"))?;
        let refused = create_locked(&handle, b"key", Kept::Secret).await;
        assert!(
            matches!(&refused, Err(FileSystemError::Io(why)) if why.contains(CREATE_LOCK)),
            "{refused:?}"
        );
        let left: Vec<_> = std::fs::read_dir(dir.path())?
            .map(|entry| entry.map(|entry| entry.file_name()))
            .collect::<Result<_, _>>()?;
        assert_eq!(left, [CREATE_LOCK]);
        Ok(())
    }

    /// The name of a credential comes from outside, and may be the lock file's.
    /// Creating it answers that it is there, as the lock file is, and does not
    /// wait for the turn it holds itself. The directory still takes creates.
    #[dialog_common::test]
    async fn it_answers_a_create_named_as_the_lock_file() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let named = FileSystemHandle::try_from(dir.path().join(CREATE_LOCK))?;
        let create = create_locked(&named, b"key", Kept::Secret);
        assert!(!tokio::time::timeout(Duration::from_secs(5), create).await??);
        let other = FileSystemHandle::try_from(dir.path().join("self"))?;
        assert!(create_locked(&other, b"key", Kept::Secret).await?);
        Ok(())
    }

    #[dialog_common::test]
    async fn it_fails_lock_when_held_by_same_process() -> anyhow::Result<()> {
        // Verifies that when our own process holds the lock, acquire returns
        // an error immediately (not a spin). This matters because all tests,
        // and every task of one peer, take their locks in one process.
        let dir = tempfile::tempdir()?;
        let lock_path = dir.path().join("cell.lock");
        let _guard = LockGuard::acquire(lock_path.clone())?;

        // Second acquire from same process should fail immediately
        let result = LockGuard::acquire(lock_path);
        let err = match result {
            Ok(_) => panic!("expected lock to fail when held by same process"),
            Err(e) => e,
        };
        assert!(
            matches!(err, FileSystemError::Held(_)),
            "expected the lock to read as held, got: {err:?}"
        );
        Ok(())
    }

    #[dialog_common::test]
    async fn it_fails_lock_with_trailing_slash_path() -> anyhow::Result<()> {
        // Reproduces the bug where FileSystemHandle's trailing-slash URLs
        // produced PathBufs like "/tmp/.../test.lock/", which can never be
        // opened as a file. That once caused an infinite busy loop in the
        // old unbounded retry code.
        let dir = tempfile::tempdir()?;
        let bad_path = dir.path().join("cell.lock/"); // trailing slash
        let result = LockGuard::acquire(bad_path);

        // Should fail with a Lock error, not spin forever
        let err = match result {
            Ok(_) => panic!("expected lock to fail with trailing-slash path"),
            Err(e) => e,
        };
        assert!(
            matches!(err, FileSystemError::Lock(_)),
            "expected Lock error, got: {err:?}"
        );
        Ok(())
    }

    #[dialog_common::test]
    async fn it_fails_lock_when_directory_exists_at_lock_path() -> anyhow::Result<()> {
        // If a directory exists where the lock file should be (e.g. from
        // a previous buggy run), acquire should fail, not spin or panic.
        let dir = tempfile::tempdir()?;
        let lock_path = dir.path().join("cell.lock");
        std::fs::create_dir_all(&lock_path)?;
        assert!(lock_path.is_dir());

        let err = match LockGuard::acquire(lock_path) {
            Ok(_) => panic!("expected lock to fail when a directory exists at the lock path"),
            Err(e) => e,
        };
        assert!(
            matches!(err, FileSystemError::Lock(_)),
            "expected Lock error, got: {err:?}"
        );
        Ok(())
    }

    #[dialog_common::test]
    async fn it_takes_a_lock_again_once_released() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let lock_path = dir.path().join("cell.lock");
        drop(LockGuard::acquire(lock_path.clone())?);
        let _again = LockGuard::acquire(lock_path)?;
        Ok(())
    }

    #[dialog_common::test]
    async fn it_writes_the_holder_into_the_lock_file() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let lock_path = dir.path().join("cell.lock");
        let _guard = LockGuard::acquire(lock_path.clone())?;
        let content = std::fs::read(&lock_path)?;
        let (pid, _token) = parse_holder(&content).expect("lock file reads as `pid token`");
        assert_eq!(pid, std::process::id());
        // The claim's temporary file is gone.
        assert_eq!(names(dir.path())?, ["cell.lock"]);
        Ok(())
    }

    #[dialog_common::test]
    async fn it_removes_a_released_lock_file() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let lock_path = dir.path().join("cell.lock");
        drop(LockGuard::acquire(lock_path.clone())?);
        assert!(!lock_path.exists(), "a released lock file is removed");
        assert!(names(dir.path())?.is_empty());
        Ok(())
    }

    #[dialog_common::test]
    async fn it_holds_a_lock_whose_file_is_empty() -> anyhow::Result<()> {
        // The PID-file lock this replaced deleted a lock file it found empty
        // as corrupt, which let a second writer in while the first had
        // created the file but not yet written its PID. An empty lock file is
        // held, and nobody deletes it.
        let dir = tempfile::tempdir()?;
        let lock_path = dir.path().join("cell.lock");
        std::fs::write(&lock_path, b"")?;
        assert!(matches!(
            LockGuard::acquire(lock_path.clone()),
            Err(FileSystemError::Held(_))
        ));
        assert_eq!(std::fs::read(&lock_path)?, b"");
        // The refused claim left no temporary file behind.
        assert_eq!(names(dir.path())?, ["cell.lock"]);
        Ok(())
    }

    #[dialog_common::test]
    async fn it_holds_a_lock_whose_file_does_not_read_as_pid_and_token() -> anyhow::Result<()> {
        // A half-written claim, a PID with anything but a token after it,
        // and garbage are all held, whatever process they name.
        let dir = tempfile::tempdir()?;
        let lock_path = dir.path().join("cell.lock");
        for content in [
            format!("{GONE_PID}\n"),
            format!(" {GONE_PID}"),
            format!("{GONE_PID} "),
            format!("{GONE_PID} x"),
            format!("{GONE_PID} 7\n"),
            "0 7".to_string(),
            "not a lock".to_string(),
        ] {
            std::fs::write(&lock_path, &content)?;
            assert!(
                matches!(
                    LockGuard::acquire(lock_path.clone()),
                    Err(FileSystemError::Held(_))
                ),
                "{content:?} is held"
            );
            assert_eq!(std::fs::read(&lock_path)?, content.as_bytes());
        }
        Ok(())
    }

    #[dialog_common::test]
    async fn it_recovers_a_bare_pid_lock_whose_holder_is_gone() -> anyhow::Result<()> {
        // The previous release's lock file is a bare PID. One left by a
        // writer that crashed is recovered, through `{lock}.stale.0`.
        let dir = tempfile::tempdir()?;
        let lock_path = dir.path().join("cell.lock");
        std::fs::write(&lock_path, GONE_PID.to_string())?;
        let _guard = LockGuard::acquire(lock_path.clone())?;
        let content = std::fs::read(&lock_path)?;
        assert_eq!(
            parse_holder(&content).map(|(pid, _)| pid),
            Some(std::process::id())
        );
        assert_eq!(names(dir.path())?, ["cell.lock"]);
        Ok(())
    }

    #[dialog_common::test]
    async fn it_refuses_a_bare_pid_lock_naming_a_running_process() -> anyhow::Result<()> {
        // A previous release's lock file naming a running process (this
        // one, written by hand) is held and left alone.
        let dir = tempfile::tempdir()?;
        let lock_path = dir.path().join("cell.lock");
        let content = std::process::id().to_string();
        std::fs::write(&lock_path, &content)?;
        assert!(matches!(
            LockGuard::acquire(lock_path.clone()),
            Err(FileSystemError::Held(_))
        ));
        assert_eq!(std::fs::read_to_string(&lock_path)?, content);
        assert_eq!(names(dir.path())?, ["cell.lock"]);
        Ok(())
    }

    #[dialog_common::test]
    async fn it_refuses_a_lock_naming_a_running_process() -> anyhow::Result<()> {
        // A lock naming this process, written by hand: running, so held.
        let dir = tempfile::tempdir()?;
        let lock_path = dir.path().join("cell.lock");
        let content = format!("{} 7", std::process::id());
        std::fs::write(&lock_path, &content)?;
        assert!(matches!(
            LockGuard::acquire(lock_path.clone()),
            Err(FileSystemError::Held(_))
        ));
        assert_eq!(std::fs::read_to_string(&lock_path)?, content);

        // A running process other than this one, which the liveness check
        // has to answer for: the test runner that started this process.
        #[cfg(unix)]
        {
            let content = format!("{} 7", std::os::unix::process::parent_id());
            std::fs::write(&lock_path, &content)?;
            assert!(matches!(
                LockGuard::acquire(lock_path.clone()),
                Err(FileSystemError::Held(_))
            ));
            assert_eq!(std::fs::read_to_string(&lock_path)?, content);
        }
        Ok(())
    }

    #[dialog_common::test]
    async fn it_takes_a_lock_left_by_a_holder_that_is_gone() -> anyhow::Result<()> {
        // A lock file left behind by a holder that crashed is recovered.
        let dir = tempfile::tempdir()?;
        let lock_path = dir.path().join("cell.lock");
        std::fs::write(&lock_path, format!("{GONE_PID} 7"))?;
        let _guard = LockGuard::acquire(lock_path.clone())?;
        let content = std::fs::read(&lock_path)?;
        assert_eq!(
            parse_holder(&content).map(|(pid, _)| pid),
            Some(std::process::id())
        );
        // Neither the recovery link nor a temporary file is left behind.
        assert_eq!(names(dir.path())?, ["cell.lock"]);
        Ok(())
    }

    #[dialog_common::test]
    fn it_recovers_a_lock_whose_holder_is_gone_exactly_once() -> anyhow::Result<()> {
        // Writers that all find the same gone holder must not all take its
        // lock: exactly one of them holds it.
        const WRITERS: usize = 8;
        let dir = tempfile::tempdir()?;
        let lock_path = dir.path().join("cell.lock");
        for round in 0..100 {
            std::fs::write(&lock_path, format!("{GONE_PID} {round}"))?;
            let start = Arc::new(Barrier::new(WRITERS));
            let done = Arc::new(Barrier::new(WRITERS));
            let threads: Vec<_> = (0..WRITERS)
                .map(|_| {
                    let lock_path = lock_path.clone();
                    let start = start.clone();
                    let done = done.clone();
                    std::thread::spawn(move || {
                        start.wait();
                        let result = LockGuard::acquire(lock_path);
                        // Hold until everyone has tried.
                        done.wait();
                        match result {
                            Ok(_guard) => true,
                            Err(FileSystemError::Held(_)) => false,
                            Err(other) => panic!("expected a Held refusal, got {other:?}"),
                        }
                    })
                })
                .collect();
            let held = threads
                .into_iter()
                .map(|thread| thread.join().expect("a writer panicked"))
                .filter(|held| *held)
                .count();
            assert_eq!(held, 1, "round {round}: {held} writers held the lock");
            assert!(names(dir.path())?.is_empty(), "round {round}");
        }
        Ok(())
    }

    #[dialog_common::test]
    async fn it_leaves_a_lock_file_another_holder_replaced() -> anyhow::Result<()> {
        // A guard releases only its own hold: if its file now names another
        // holder, dropping the guard leaves that holder's file in place.
        let dir = tempfile::tempdir()?;
        let lock_path = dir.path().join("cell.lock");
        let guard = LockGuard::acquire(lock_path.clone())?;
        let other = format!("{GONE_PID} 7");
        std::fs::write(&lock_path, &other)?;
        drop(guard);
        assert_eq!(std::fs::read_to_string(&lock_path)?, other);
        Ok(())
    }

    #[dialog_common::test]
    fn it_never_lets_two_writers_hold_one_lock() -> anyhow::Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let dir = tempfile::tempdir()?;
        let lock_path = dir.path().join("cell.lock");
        let inside = Arc::new(AtomicUsize::new(0));
        let taken = Arc::new(AtomicUsize::new(0));
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let lock_path = lock_path.clone();
                let inside = inside.clone();
                let taken = taken.clone();
                std::thread::spawn(move || {
                    for _ in 0..2000 {
                        if let Ok(_guard) = LockGuard::acquire(lock_path.clone()) {
                            assert_eq!(inside.fetch_add(1, Ordering::SeqCst), 0);
                            taken.fetch_add(1, Ordering::SeqCst);
                            std::thread::yield_now();
                            inside.fetch_sub(1, Ordering::SeqCst);
                        }
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().expect("a writer saw the lock held twice");
        }
        // Passing must mean the lock was contended, not that it was never taken.
        assert!(
            taken.load(Ordering::SeqCst) > 0,
            "no writer ever took the lock"
        );
        Ok(())
    }

    #[dialog_common::test]
    async fn it_gives_cells_that_differ_only_in_extension_their_own_locks() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let x = lock_path(&dir.path().join("a.x"));
        let y = lock_path(&dir.path().join("a.y"));
        assert_eq!(x, dir.path().join("a.x.lock"));
        assert_ne!(x, y);
        let _x = LockGuard::acquire(x)?;
        let _y = LockGuard::acquire(y)?;
        Ok(())
    }
}
