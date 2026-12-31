# Walking a 0.5 space into tonk 0.6, in a browser

Playwright scripts for #2606, #2601, #2573 and #2604. Everything is local:
an access service, two builds of the app, made-up spaces.

1. In tonk, build the local access service and one build of the app for each
   release:

       cargo build --bin tonk-access-local --features helpers
       trunk build rust/tonk-ui/index.html --dist dist06 --config rust/tonk-ui/Trunk.toml

   Put the builds here, as `dist05` and `dist06`.
2. Start the access service with its output in `access.log`. The scripts read
   its address, `ACCESS_SERVICE_URL=…`, from there.
3. `node serve2.mjs dist05 8080` serves 0.5, `node serve3.mjs dist06 8080`
   serves 0.6. One at a time, as both use the same address.

| Script | Served by | What it does |
|---|---|---|
| `mvA.mjs` | 0.5 | makes Garden, Pots, Board and Album, and writes a link to each into `mv.json` |
| `mvC.mjs Garden,Board seen link` | 0.6 | a fresh profile follows each link, looks, presses the visible button, looks, types, reloads. `none` for `seen` presses nothing |
| `issue05.mjs` | 0.5 | joins Board by its link: what 0.5 draws there, also after 0.6 has held it |
| `photo05.mjs`, `photo06.mjs` | 0.5, 0.6 | a page that draws its picture: one uploaded on 0.5, a second after the conversion |
| `beside.mjs` | both, with `node serveboth.mjs dist05 dist06 8080` | 0.5 goes on writing a space that 0.6 holds unconverted; then the button is pressed. The two releases answer at one address, chosen for each browser by its user agent |
| `upgrade.mjs trial\|release` | both, as above | a browser that used 0.5 at this address finds 0.6 there (#2644) |
| `signin/trial.mjs BASE ACCESS` | both, with a trial build of 0.6 | an account made with 0.5 signs in at the trial, reloads, signs out, and is used by 0.5 again; prints what the trial sent to the server. `SR` is a folder for the browsers' profiles, `ACCESS_LOG` the service's output (#2644) |
| `signin/space6.mjs BASE B` | 0.6 | the browser that signed out there makes a space |
| `left.mjs` | 0.6 | what the conversion of Album left as it was |

A converted space stays converted on the service: run `mvA.mjs` or
`photo05.mjs` again for fresh ones. `mv.json` and `ph.json` hold the keys to
the spaces, so they are not kept here.

`signin/person.mjs`, `inbox.mjs` and `dev.mjs` are those of `wip/2389-pages`
(`scripts/signin`), with the device's name in the user agent.
