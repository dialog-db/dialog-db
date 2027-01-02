//! Keeper tabs: one for each test binary in use, whose page compiles the
//! binary's module once and hands it to every test of it.
//!
//! A test's tab on an origin of its own cannot reuse what another tab
//! compiled. It fetches the module, tens of megabytes, from the browser's
//! cache, decodes it again, and compiles each function it calls again. Nor
//! can a compiled `WebAssembly.Module` be posted to a page of another origin.
//! But pages of one site, where one opened the other, can read each other's
//! objects once both set `document.domain`, and the test's page can post the
//! module to its own worker. So a keeper is at `keeper.wbg.localhost`, it
//! opens each test's tab at `t-<id>.wbg.localhost`, and both are served
//! without the isolation headers and with `Origin-Agent-Cluster: ?0`, which
//! `document.domain` needs. Storage, caches, locks and workers are keyed by
//! origin all the same, so each test still has its own.
//!
//! The tabs of one binary share a renderer process and its main thread. Only
//! suites that run in a dedicated worker, a thread of its own, are run this
//! way. The others keep a process for each test.

use super::browser::BrowserPool;
use anyhow::Result;
use tokio::sync::Mutex;

/// The site of the keepers and of the tests they open, each on a host of its
/// own below it.
pub const KEPT_SITE: &str = "wbg.localhost";

/// How many binaries keep their module. A test run goes through its binaries
/// one after another, so only the last few are in use, and each holds its
/// module and what was compiled of it in memory.
const KEPT: usize = 4;

/// The keepers, the one used last at the end.
#[derive(Default)]
pub struct Keepers(Mutex<Vec<Keeper>>);

struct Keeper {
    binary: String,
    target: String,
}

impl Keepers {
    /// Opens a tab at `url` from the keeper of `binary`, whose page is at
    /// `page`, opening the keeper first when there is none.
    ///
    /// A keeper that does not answer is replaced, but it may only be slow,
    /// and open the tab after all. So before a second attempt `moves` gives
    /// the test another address and leaves nothing to run at the first. It
    /// gives none where the first is loaded already: that tab has the test.
    pub async fn open(
        &self,
        browser: &BrowserPool,
        binary: &str,
        page: &str,
        url: String,
        mut moves: impl FnMut() -> Option<String>,
    ) -> Result<String> {
        let mut url = url;
        let mut keepers = self.0.lock().await;
        if let Some(at) = keepers.iter().position(|keeper| keeper.binary == binary) {
            let keeper = keepers.remove(at);
            let moved = match browser.open_from(&keeper.target, &url).await {
                Ok(()) => None,
                Err(_) => moves(),
            };
            let Some(moved) = moved else {
                keepers.push(keeper);
                return browser.opened_at(&url).await;
            };
            // The keeper went away with its renderer or with the browser.
            url = moved;
            browser.close_tab(&keeper.target).await;
        }
        while keepers.len() >= KEPT {
            let oldest = keepers.remove(0);
            browser.close_tab(&oldest.target).await;
        }
        let target = browser.create_tab(page).await?;
        keepers.push(Keeper {
            binary: binary.to_string(),
            target: target.clone(),
        });
        match browser.open_from(&target, &url).await {
            Err(error) if moves().is_some() => Err(error),
            _ => browser.opened_at(&url).await,
        }
    }
}
