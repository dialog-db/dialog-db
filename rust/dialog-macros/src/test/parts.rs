//! Which test program a test belongs to, where a crate has several.
//!
//! The library tests of `dialog-repository` are too many for one compiler run
//! in the memory of a CI runner. Under the cfg `tests_parted`, which only CI
//! sets, that crate's sources are compiled as several test programs, each with
//! a part of the tests; without it, the library's program has them all and the
//! others are empty. Nobody has to say which part a test is in: the file it
//! stands in decides.

use proc_macro::Span;
use proc_macro2::{TokenStream, TokenTree};
use quote::quote;
use std::{env, fs, path::Path};

/// A crate whose tests are split.
struct Parted {
    /// The crate's library.
    library: &'static str,
    /// The programs of the parts, beside the library's own.
    programs: &'static [&'static str],
    /// Picked so that the parts hold about as many lines of tests each.
    /// Any other value is as correct.
    salt: u64,
}

const PARTED: &[Parted] = &[Parted {
    library: "dialog_repository",
    programs: &["tests_first", "tests_second", "tests_third", "tests_fourth"],
    salt: 1459,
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
    /// Of the test being expanded. It is told by its file, so that tests
    /// which share helpers and instances stay together.
    pub fn of_test() -> Self {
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
            return Place::HereUnlessSplit;
        }
        match parted.programs.iter().position(|name| *name == program) {
            Some(at) if part_of(&Span::call_site().file(), parted) != at => Place::Elsewhere,
            _ => Place::Here,
        }
    }

    /// The `test` as this program has it.
    pub fn place(&self, test: TokenStream) -> TokenStream {
        match self {
            Place::Here => test,
            Place::HereUnlessSplit => {
                let items = match syn::parse2::<syn::File>(test) {
                    Ok(file) => file.items,
                    Err(error) => return error.to_compile_error(),
                };
                quote! { #(#[cfg(not(tests_parted))] #items)* }
            }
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
    ((hash >> 32) % parted.programs.len() as u64) as usize
}

/// The items of the crate's `lib.rs`, for a test program that is the library
/// with other tests. Its modules' files are found from the file this stands
/// in, which has to be beside `lib.rs`.
pub fn program() -> Result<TokenStream, String> {
    let root = env::var("CARGO_MANIFEST_DIR").map_err(|error| error.to_string())?;
    let library = Path::new(&root).join("src/lib.rs");
    let source =
        fs::read_to_string(&library).map_err(|error| format!("{}: {error}", library.display()))?;
    let source: TokenStream = source
        .parse()
        .map_err(|error| format!("{}: {error}", library.display()))?;
    let items = without_inner_attributes(source);
    let library = library.display().to_string();
    // Read by the compiler too, so that a change to it compiles this again.
    Ok(quote! {
        const _: &str = include_str!(#library);
        #items
    })
}

/// `source` without the `#![…]` and `//!` it begins with: those are the
/// program's own to state, and nothing that a macro writes may.
fn without_inner_attributes(source: TokenStream) -> TokenStream {
    let mut tokens: Vec<_> = source.into_iter().collect();
    let is = |token: Option<&TokenTree>, punct: char| matches!(token, Some(TokenTree::Punct(found)) if found.as_char() == punct);
    let mut start = 0;
    while is(tokens.get(start), '#') && is(tokens.get(start + 1), '!') {
        start += 3;
    }
    tokens.drain(..start);
    tokens.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::{PARTED, part_of, without_inner_attributes};

    #[test]
    fn it_puts_a_file_in_one_part_wherever_cargo_runs() {
        let parted = &PARTED[0];
        for file in ["stack.rs", "repository/branch/pull.rs"] {
            let part = part_of(&format!("src/{file}"), parted);
            assert!(part < parted.programs.len());
            for before in [
                "rust/dialog-repository/src/",
                "/a/src/b/src/",
                "C:\\b\\src\\",
            ] {
                assert_eq!(part_of(&format!("{before}{file}"), parted), part);
            }
        }
    }

    #[test]
    fn it_leaves_out_what_only_a_root_file_may_say() {
        let source =
            "//! A crate.\n#![warn(missing_docs)]\n#[cfg(test)]\nmod one;\n/// Two.\nmod two;";
        let items = without_inner_attributes(source.parse().unwrap()).to_string();
        let expected = "#[cfg(test)]\nmod one;\n/// Two.\nmod two;";
        let expected: proc_macro2::TokenStream = expected.parse().unwrap();
        assert_eq!(items, expected.to_string());
    }
}
