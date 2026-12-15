//! The file: a magic number, four slots (see the archive's `slot`
//! module), then a sequence of records, appended.
//!
//! Every record is its kind (1 byte), its body's length (4 bytes, little
//! endian), the crc32 of its kind and body (4 bytes, little endian), then
//! its body, so a reader can walk the file record by record and tell a whole record
//! from a torn one: a record whose length runs past the end of the file, or
//! whose checksum does not match, ends the file there.
//!
//! A [pages](Kind::Pages) record is an exception: its pages are the
//! index's, written over once no root reaches them, so its checksum holds
//! only until the first is. Each page carries a checksum of its own. An
//! [extent](Kind::Extent) record is the other: its body is space a writer
//! fills later, each frame in it a record with a checksum of its own.

use std::fs::File;
use std::io;

/// The first sixteen bytes of every archive file: `DIALOG`, the byte
/// `0xB6` (a pilcrow in Latin-1, a mark for a record, and not valid UTF-8
/// on its own, so a file read as text fails at once), the format version
/// (1), and zeros, reserved. Sixteen bytes keep the slots that follow
/// aligned, and leave room for fields without moving them.
pub(crate) const MAGIC: &[u8; 16] = b"DIALOG\xb6\x01\0\0\0\0\0\0\0\0";

/// The bytes of a record before its body.
pub(crate) const HEADER: u64 = 1 + 4 + 4;

/// What a record holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    /// Tokens, each its length and its bytes, which start on an alignment
    /// boundary: a token is named by where it starts.
    Tokens,
    /// A tree node as rows naming tokens and children by where they are,
    /// possibly written against the rows of the node it supersedes; or a
    /// block kept whole, after the same header.
    Frame,
    /// Pages of the file's index (see the archive's `tree` module): the
    /// padding's length (u16) and the padding, then pages, each on a page
    /// boundary of the file.
    Pages,
    /// Space claimed by one writer, which appends frames to it without the
    /// writer's turn (see the archive's `extent` module).
    Extent,
    /// A memory cell's value: each update appends one, and the cells'
    /// index names the newest (see the archive's `cells` module).
    Cell,
}

impl Kind {
    /// Whether the record's checksum covers its body as it is now: not for
    /// records whose body is written to after the record is.
    fn checked(self) -> bool {
        !matches!(self, Kind::Pages | Kind::Extent)
    }
}

impl Kind {
    fn tag(self) -> u8 {
        match self {
            Kind::Tokens => 4,
            Kind::Frame => 5,
            Kind::Pages => 7,
            Kind::Extent => 8,
            Kind::Cell => 9,
        }
    }

    pub(crate) fn from_tag(tag: u8) -> Option<Self> {
        match tag {
            4 => Some(Kind::Tokens),
            5 => Some(Kind::Frame),
            7 => Some(Kind::Pages),
            8 => Some(Kind::Extent),
            9 => Some(Kind::Cell),
            _ => None,
        }
    }
}

pub(crate) fn checksum(kind: u8, body: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&[kind]);
    hasher.update(body);
    hasher.finalize()
}

/// Appends a record of `kind` holding `body` to `out`.
pub(crate) fn put_record(out: &mut Vec<u8>, kind: Kind, body: &[u8]) -> io::Result<()> {
    let length = u32::try_from(body.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "a record over 4 GiB"))?;
    let tag = kind.tag();
    out.push(tag);
    out.extend_from_slice(&length.to_le_bytes());
    out.extend_from_slice(&checksum(tag, body).to_le_bytes());
    out.extend_from_slice(body);
    Ok(())
}

/// A whole record read back from the file, for tools that walk the file.
#[cfg(test)]
pub(crate) struct Record {
    /// Where the record starts.
    pub offset: u64,
    pub kind: Kind,
    pub body: Vec<u8>,
}

#[cfg(test)]
impl Record {
    /// Where the record's body starts.
    pub fn body_offset(&self) -> u64 {
        self.offset + HEADER
    }

    /// Where the next record starts.
    pub fn end(&self) -> u64 {
        self.body_offset() + self.body.len() as u64
    }
}

/// The record at `offset` in a file of `len` bytes, or `None` when the bytes
/// there are not a whole, intact record of a known kind.
#[cfg(test)]
pub(crate) fn read_record(file: &File, offset: u64, len: u64) -> io::Result<Option<Record>> {
    if offset + HEADER > len {
        return Ok(None);
    }
    let mut header = [0u8; HEADER as usize];
    read_at(file, offset, &mut header)?;
    let Some(kind) = Kind::from_tag(header[0]) else {
        return Ok(None);
    };
    let length = u32::from_le_bytes(header[1..5].try_into().expect("four bytes")) as u64;
    let expected = u32::from_le_bytes(header[5..9].try_into().expect("four bytes"));
    if offset + HEADER + length > len {
        return Ok(None);
    }
    let mut body = vec![0u8; length as usize];
    read_at(file, offset + HEADER, &mut body)?;
    if kind.checked() && checksum(header[0], &body) != expected {
        return Ok(None);
    }
    Ok(Some(Record { offset, kind, body }))
}

/// The record at `at` in `bytes` (the file, mapped): its kind, where its
/// body starts and where it ends. `None` when the bytes there are not a
/// whole, intact record of a known kind; a [pages](Kind::Pages) or
/// [extent](Kind::Extent) record's checksum is not checked, as their
/// bodies are written to after them.
pub(crate) fn record_in(bytes: &[u8], at: usize) -> Option<(Kind, usize, usize)> {
    let header = bytes.get(at..at + HEADER as usize)?;
    let kind = Kind::from_tag(header[0])?;
    let len = u32::from_le_bytes(header[1..5].try_into().ok()?) as usize;
    let start = at + HEADER as usize;
    let body = bytes.get(start..start + len)?;
    if kind.checked()
        && checksum(header[0], body) != u32::from_le_bytes(header[5..9].try_into().ok()?)
    {
        return None;
    }
    Some((kind, start, start + len))
}

/// Fills `buffer` from `offset`, without moving any shared cursor.
pub(crate) fn read_at(file: &File, offset: u64, buffer: &mut [u8]) -> io::Result<()> {
    #[cfg(all(feature = "trace", unix))]
    crate::trace::read(file, offset, buffer.len());
    #[cfg(unix)]
    {
        std::os::unix::fs::FileExt::read_exact_at(file, buffer, offset)
    }
    #[cfg(windows)]
    {
        let mut done = 0;
        while done < buffer.len() {
            let read = std::os::windows::fs::FileExt::seek_read(
                file,
                &mut buffer[done..],
                offset + done as u64,
            )?;
            if read == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            done += read;
        }
        Ok(())
    }
}

/// Which file `file` is, whatever name it was opened by: its device and
/// inode on Unix, its volume and file index on Windows.
// Predates the no-unsafe rule (.claude/rules/no-unsafe.md); do not add more.
#[allow(unsafe_code)]
pub(crate) fn identity(file: &File) -> io::Result<(u64, u64)> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let metadata = file.metadata()?;
        Ok((metadata.dev(), metadata.ino()))
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Foundation::HANDLE;
        use windows_sys::Win32::Storage::FileSystem::{
            BY_HANDLE_FILE_INFORMATION, GetFileInformationByHandle,
        };
        // SAFETY: a zeroed BY_HANDLE_FILE_INFORMATION is a valid value of
        // the C struct, which the call fills.
        let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
        // SAFETY: the handle is the file's, open while `file` is borrowed,
        // and `info` outlives the call.
        let done = unsafe { GetFileInformationByHandle(file.as_raw_handle() as HANDLE, &mut info) };
        if done == 0 {
            return Err(io::Error::last_os_error());
        }
        let index = (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow);
        Ok((u64::from(info.dwVolumeSerialNumber), index))
    }
}

/// Sets the file's length: what the archive cuts or grows it by.
pub(crate) fn set_len(file: &File, len: u64) -> io::Result<()> {
    #[cfg(test)]
    disk::note(file, || disk::Op::Len(len));
    #[cfg(all(feature = "trace", unix))]
    crate::trace::len(file, len);
    file.set_len(len)
}

/// Grows the file to `len`. On Unix by setting its length, which leaves
/// what is not written a hole; on Windows by writing its last byte, as
/// Windows refuses to set the length of a file another process has mapped.
pub(crate) fn grow(file: &File, len: u64) -> io::Result<()> {
    #[cfg(unix)]
    {
        set_len(file, len)
    }
    #[cfg(windows)]
    {
        if len > file.metadata()?.len() {
            write_at(file, len - 1, &[0])?;
        }
        Ok(())
    }
}

/// Makes what was written to the file durable.
pub(crate) fn sync(file: &File) -> io::Result<()> {
    #[cfg(test)]
    disk::note(file, || disk::Op::Flush);
    #[cfg(all(feature = "trace", unix))]
    crate::trace::sync(file);
    file.sync_data()
}

/// Writes all of `bytes` at `offset`, without moving any shared cursor.
pub(crate) fn write_at(file: &File, offset: u64, bytes: &[u8]) -> io::Result<()> {
    #[cfg(test)]
    disk::note(file, || disk::Op::Write(offset, bytes.to_vec()));
    #[cfg(all(feature = "trace", unix))]
    crate::trace::write(file, offset, bytes);
    #[cfg(unix)]
    {
        std::os::unix::fs::FileExt::write_all_at(file, bytes, offset)
    }
    #[cfg(windows)]
    {
        let mut done = 0;
        while done < bytes.len() {
            done += std::os::windows::fs::FileExt::seek_write(
                file,
                &bytes[done..],
                offset + done as u64,
            )?;
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod disk;

#[cfg(test)]
mod tests {
    use super::*;

    fn file_with(bytes: &[u8]) -> anyhow::Result<(tempfile::NamedTempFile, u64)> {
        let file = tempfile::NamedTempFile::new()?;
        write_at(file.as_file(), 0, bytes)?;
        Ok((file, bytes.len() as u64))
    }

    #[dialog_common::test]
    fn it_reads_back_a_record_it_wrote() -> anyhow::Result<()> {
        let mut bytes = Vec::new();
        put_record(&mut bytes, Kind::Tokens, b"a body")?;
        put_record(&mut bytes, Kind::Frame, &0u64.to_le_bytes())?;
        let (file, len) = file_with(&bytes)?;

        let first = read_record(file.as_file(), 0, len)?.expect("a whole record");
        assert_eq!(first.kind, Kind::Tokens);
        assert_eq!(first.body, b"a body");
        let second = read_record(file.as_file(), first.end(), len)?.expect("a whole record");
        assert_eq!(second.kind, Kind::Frame);
        assert_eq!(second.end(), len);
        assert_eq!(second.end() - second.offset, HEADER + 8);
        Ok(())
    }

    #[dialog_common::test]
    fn it_refuses_a_record_cut_short() -> anyhow::Result<()> {
        let mut bytes = Vec::new();
        put_record(&mut bytes, Kind::Tokens, b"a body")?;
        bytes.pop();
        let (file, len) = file_with(&bytes)?;
        assert!(read_record(file.as_file(), 0, len)?.is_none());
        Ok(())
    }

    #[dialog_common::test]
    fn it_refuses_a_record_whose_body_changed() -> anyhow::Result<()> {
        let mut bytes = Vec::new();
        put_record(&mut bytes, Kind::Tokens, b"a body")?;
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        let (file, len) = file_with(&bytes)?;
        assert!(read_record(file.as_file(), 0, len)?.is_none());
        Ok(())
    }

    #[dialog_common::test]
    fn it_refuses_an_unknown_kind() -> anyhow::Result<()> {
        let mut bytes = Vec::new();
        put_record(&mut bytes, Kind::Tokens, b"a body")?;
        bytes[0] = 0xEE;
        let (file, len) = file_with(&bytes)?;
        assert!(read_record(file.as_file(), 0, len)?.is_none());
        Ok(())
    }
}
