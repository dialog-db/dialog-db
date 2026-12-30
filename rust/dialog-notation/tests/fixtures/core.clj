; core: the concepts of tonk's core that the notebook reads and does not
; declare, from tonk's rust/tonk-core/assets/library/core.yaml at
; c006b50, in the agreed spelling (design/notation-integration.md): a
; concept for each field, its relation and type and the attribute it is
; kept as. A component is read joined with core, so the notebook sketch
; is read after this one. Only the four concepts the sketch uses are here.
;
; A line starting `; GAP:` says what the design has no spelling for, and
; the YAML lines that need it, as in notebook.clj. Every concept here is of
; one value an entity: core's fields give no pick, and tonk reads such a
; field's newest fact.

; GAP: a concept pinned to an entity, `this: tonk:site`. The design gives
; a concept the identity of its attributes. YAML 1700.
; GAP: an optional field, `maybe: selection`: the text selected in the
; tab's page, absent when nothing is. The design lists optional fields
; open, so the field is left out. YAML 1744-1751.

; A tab's location and the route concept it renders, a concept a field.

; Currently active path on this site.
(concept :site/path :the xyz.tonk.site/path :as text)

; Currently active anchor (URL hash) on this site.
(concept :site/anchor :the xyz.tonk.site/anchor :as text)

; The space (repository name) on this site.
(concept :site/space :the xyz.tonk.site/space :as text)

; The active branch name on this site (defaults to "main").
(concept :site/branch :the xyz.tonk.site/branch :as text)

; Currently active replica on this site.
(concept :site/replica :the xyz.tonk.site/replica :as entity)

; The same branch as an entity, so a view can walk from where the tab is
; to what that branch follows. The name beside it is a location token;
; this is the graph node.
(concept :site/branch-entity :the xyz.tonk.site/branch-entity :as entity)

; The branch the profile is on, whichever repository this tab is on:
; what reaches the profile as `{profile-branch}@profile:tonk`.
(concept :site/profile-branch :the xyz.tonk.site/profile-branch :as text)

; Matched route of this site.
(concept :site/route :the xyz.tonk.site/route :as entity)

; Matched route's concept (the model the shell mounts).
(concept :site/concept :the xyz.tonk.site/concept :as entity)

; GAP: a concept pinned to an entity, `this: tonk:route`. YAML 1804.

; A route: maps a path pattern to the model the SW mounts.

; The axum/matchit path pattern.
(concept :route/path :the xyz.tonk.route/path :as text)

; The route model to render when this path matches.
(concept :route/concept :the xyz.tonk.route/concept :as entity)

; GAP: an optional field, `maybe: selection`, as on `site`. YAML 2750-2754.
; GAP: a layer named by the YAML's prose, "Session facts": a concept can
; name its layer, `:in :session`, and core says it in a description only,
; so these concepts name none.

; One opening of the command palette, as interpreted so far. Session facts.

; What is typed.
(concept :expression/input :the tonk.dialog.intent.expression/input :as text)

; The tab's site, where the palette was opened.
(concept :expression/site :the tonk.dialog.intent.expression/site :as entity)

; When the line was last interpreted.
(concept :expression/time :the tonk.dialog.intent.expression/time :as float)

; What an expression could mean as one command. Rules derive the command's
; field values onto it.

; The expression it was read from.
(concept :intent/expression :the tonk.dialog.intent/expression :as entity)

; The command it would run.
(concept :intent/command :the tonk.dialog.intent/command :as entity)

; Invocations: what became of a command someone ran. An invoker that wants
; to follow a command (the command palette) stamps it, as it lands in
; `channel:` for one tick, with when it was run and which command it is;
; rules copy that command's life into the stack's `session:` layer.
; Ported from tonk's core.yaml 3005-3036.

; GAP: a concept pinned to an entity, `this: tonk:command/invoked`: the
; notation names no entity for a concept (gaps row 6). YAML 3026.
; `as: float:64` of YAML 3031 is `float` here: a float has no size.

; A followed command as it lands, in `channel:` for one tick.

; When the invoker ran it, in milliseconds since the epoch, by its own clock.
(concept :command/invoked-at :the xyz.tonk.command/invoked-at :as float)

; The concept of the command that was run.
(concept :command/concept :the xyz.tonk.command/concept :as entity)
