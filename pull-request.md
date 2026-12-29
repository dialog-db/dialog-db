## What changed

A newer version of tonk can move a space to a format this version can't read. Until now this version answered "synchronization is temporarily unavailable", "the remote could not be reached" or "diverged (run `tonk pull`…)", none of which can be acted on. Now it asks for the update.

- **The space is on this device:** reading and saving go on. Nothing syncs until the update, and a strip under the page says so, with "update" and "not now".
- **It was never opened here, or is joined by a link:** the page says that an update is needed. It no longer looks empty, still downloading or unreachable.
- **The app itself was put back to this version after the newer one ran:** one page asks for the update. The data stays where it is.
- **An account that was moved:** signing in to it leaves the device's own home page alone, and nothing is pushed over it.
- **The command line:** `pull`, `push`, `status` and join name `tonk update`, then `tonk push`, which sends what was changed meanwhile.
- **The update takes over with pages open:** requests from guest frames wait, for a limited time, while a new worker is ready, so that open pages don't keep the old one in place.

It pins dialog `v0.5.1`, the release that tells a newer format from every other failure. Nothing stored changes, and 0.5.0 and 0.5.1 read each other's spaces.

Pictures, taken at a9f5971e0 in a small window: [has the space](https://github.com/dialog-db/dialog-db/blob/e3342c64b761c25ba408637c416329fdcf2b3ae6/1-has-the-space.png), [never opened it](https://github.com/dialog-db/dialog-db/blob/e3342c64b761c25ba408637c416329fdcf2b3ae6/2-never-opened-it.png), [joins by a link](https://github.com/dialog-db/dialog-db/blob/e3342c64b761c25ba408637c416329fdcf2b3ae6/3-joins-by-link.png), [after the update](https://github.com/dialog-db/dialog-db/blob/e3342c64b761c25ba408637c416329fdcf2b3ae6/4-after-the-update.png), [the app put back](https://github.com/dialog-db/dialog-db/blob/e3342c64b761c25ba408637c416329fdcf2b3ae6/5-app-itself-put-back.png), [updated again](https://github.com/dialog-db/dialog-db/blob/e3342c64b761c25ba408637c416329fdcf2b3ae6/6-updated-again.png).

### To know before merging

1. The strip takes about a sixth of a small window until the person updates or closes it.
2. An app put back to this version after running the newer one opens nothing at all until it is updated. Nothing is lost.
3. The update can take a while. With a page at rest it took 0.3 s, 0.3 s and 13 s; in five runs that kept saving, about 36 s.
4. The change to the takeover likely helps, but that isn't proven. The update got stuck in 7 of 40 runs without it and in 0 of 40 with it, but the two builds differed in more than this change.

## Verification

On Linux with Chrome 159, not in CI yet. The full round ran at a9f5971e0; f7f9ac339 adds the account and first-query checks, the wording of the command line and the Storybook text, and what those touch ran again on it:

| | At | Passed |
|---|---|---|
| native `tonk-worker` library | f7f9ac339 | 543, three ignored |
| native `tonk-cli`, `tonk-worker-api` | f7f9ac339 | all but one |
| `tonk-worker` in the browser (wasm) | f7f9ac339 | 648 |
| clippy 1.93.0, with warnings as errors | f7f9ac339 | clean |
| native workspace | a9f5971e0 | 3,209 of 3,210 |
| wasm in the browser, whole workspace | a9f5971e0 | 2,200, one failed, one ignored |
| browser suite of `tonk-ui` | a9f5971e0 | 137 of 138 |
| Node contracts and scripts | a9f5971e0 | 262 |

The failures:

| Test | Why |
|---|---|
| `it_suggests_sudo_…` | I ran it as root; it passes without root's rights |
| `it_presents_and_reseats_a_typed_task_across_a_real_opaque_portal` | fails on `main` too, 5 of 5 |
| `it_creates_a_space_from_a_seed_link` | fails on `main` too, from Chrome 158 on, so CI's Chrome 150 shouldn't show it |

Two of the new tests fail without the change they are for: the one that keeps the home page's library at sign-in, and the first query of a moved space.

By hand, with a trial build on the newer format as the other device: every case above, on the page and on the command line. In five runs one person kept saving while the app updated: all 1,420 saves were there afterwards, for both people.

Without a test: two devices create the same account at the same moment, and the one that wins is already the newer version. The losing device checks the head as every other sign-in does, but a test would have to put the newer head in place between two requests of one step, and nothing in the code lets it wait there.

Not run: `mcp/integration`, Safari, a hosted deployment, and the `mcp` Node tests at this exact commit (107 passed at bc5a241, before the takeover change and the strip).

## Storybook impact

Choose one:

- [x] User-visible behavior changed: `WEB-20`, `UI-07` and verification `UI-13` are new.
- [ ] This fixes a user-visible bug.
- [ ] No user-visible contract changed.

`build.py --check` and `check-links.py` pass.
