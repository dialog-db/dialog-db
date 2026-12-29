//! Which test program a test belongs to, where a crate has several.
//!
//! The library tests of `dialog-repository` are too many for one compiler run
//! in the memory of a CI runner. With that crate's `test-parts` feature, which
//! only CI turns on, its sources are compiled as several test programs, each
//! with a part of the tests; without it, one program has them all. Nobody has
//! to say which part a test is in: the file it stands in decides.

use proc_macro::Span;
use proc_macro2::TokenStream;
use quote::quote;
use std::env;

/// The feature that splits a crate's tests.
const FEATURE: &str = "test-parts";

/// A crate whose tests are split.
struct Parted {
    /// The crate's library, whose program is the first part.
    library: &'static str,
    /// The programs of the other parts.
    others: &'static [&'static str],
    /// Picked so that the parts hold about as many lines of tests each.
    /// Any other value is as correct.
    salt: u64,
}

const PARTED: &[Parted] = &[Parted {
    library: "dialog_repository",
    others: &["tests_second", "tests_third"],
    salt: 451,
}];

/// Whether the program being compiled has a test.
pub enum Place {
    /// It does.
    Here,
    /// It does, unless the tests are split.
    HereUnlessSplit,
    /// Another program does.
    Elsewhere,
}

impl Place {
    /// Of a test without a provisioned address. It is told by its file, so
    /// that tests which share helpers and instances stay together.
    pub fn of_unit_test() -> Self {
        Self::find(|parted| part_of(&Span::call_site().file(), parted))
    }

    /// Of a test that takes an address: always the library's program, which
    /// is the one the native half of such a test runs for the browser half.
    pub fn of_integration_test() -> Self {
        Self::find(|_| 0)
    }

    fn find(part: impl Fn(&Parted) -> usize) -> Self {
        let Ok(program) = env::var("CARGO_CRATE_NAME") else {
            return Place::Here;
        };
        let package = env::var("CARGO_PKG_NAME").unwrap_or_default();
        let Some(parted) = PARTED
            .iter()
            .find(|parted| parted.library == package.replace('-', "_"))
        else {
            return Place::Here;
        };
        if program == parted.library {
            return match part(parted) {
                0 => Place::Here,
                _ => Place::HereUnlessSplit,
            };
        }
        match parted.others.iter().position(|other| *other == program) {
            Some(at) if part(parted) != at + 1 => Place::Elsewhere,
            _ => Place::Here,
        }
    }

    /// The `test` as this program has it.
    pub fn place(&self, test: TokenStream) -> TokenStream {
        match self {
            Place::Here => test,
            Place::HereUnlessSplit => quote! {
                #[cfg(not(feature = #FEATURE))]
                #test
            },
            Place::Elsewhere => TokenStream::new(),
        }
    }
}

/// The part the tests of `file` are in.
fn part_of(file: &str, parted: &Parted) -> usize {
    // From the sources' folder on: what precedes it depends on where cargo
    // is run from.
    let file = file.replace('\\', "/");
    let file = file.rsplit_once("src/").map_or(&*file, |(_, file)| file);
    // FNV-1a, whose upper half is the better mixed one.
    let hash = file
        .bytes()
        .fold(0xcbf2_9ce4_8422_2325 ^ parted.salt, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x100_0000_01b3)
        });
    ((hash >> 32) % (parted.others.len() as u64 + 1)) as usize
}

#[cfg(test)]
mod tests {
    use super::{PARTED, part_of};

    #[test]
    fn it_puts_a_file_in_one_part_wherever_cargo_runs() {
        let parted = &PARTED[0];
        for file in ["stack.rs", "repository/branch/pull.rs"] {
            let part = part_of(&format!("src/{file}"), parted);
            assert!(part <= parted.others.len());
            for before in [
                "rust/dialog-repository/src/",
                "/a/src/b/src/",
                "C:\\b\\src\\",
            ] {
                assert_eq!(part_of(&format!("{before}{file}"), parted), part);
            }
        }
    }
}
