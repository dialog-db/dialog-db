; core: the concepts of tonk's core that the notebook reads and does not
; declare, from tonk's rust/tonk-core/assets/library/core.yaml at
; c006b50, in the agreed spelling (design/notation-integration.md): a
; claim for each field, its relation and type and the attribute it is
; kept as. A component is read joined with core, so the notebook sketch
; is read after this one. Only the four concepts the sketch uses are here.
;
; A line starting `; GAP:` says what the design has no spelling for, and
; the YAML lines that need it, as in notebook.clj. Every claim here is of
; one value an entity: core's fields give no pick, and tonk reads such a
; field's newest claim.

; GAP: a concept pinned to an entity, `this: tonk:site`. The design gives
; a concept the identity of its attributes. YAML 1700.
; GAP: an optional field, `maybe: selection`: the text selected in the
; tab's page, absent when nothing is. The design lists optional fields
; open, so the field is left out. YAML 1744-1751.

; A tab's location and the route concept it renders, a claim a field.

; Currently active path on this site.
(claim (:site/path text) :xyz.tonk.site/path)

; Currently active anchor (URL hash) on this site.
(claim (:site/anchor text) :xyz.tonk.site/anchor)

; The space (repository name) on this site.
(claim (:site/space text) :xyz.tonk.site/space)

; The active branch name on this site (defaults to "main").
(claim (:site/branch text) :xyz.tonk.site/branch)

; Currently active replica on this site.
(claim (:site/replica entity) :xyz.tonk.site/replica)

; The same branch as an entity, so a view can walk from where the tab is
; to what that branch follows. The name beside it is a location token;
; this is the graph node.
(claim (:site/branch-entity entity) :xyz.tonk.site/branch-entity)

; The branch the profile is on, whichever repository this tab is on:
; what reaches the profile as `{profile-branch}@profile:tonk`.
(claim (:site/profile-branch text) :xyz.tonk.site/profile-branch)

; Matched route of this site.
(claim (:site/route entity) :xyz.tonk.site/route)

; Matched route's concept (the model the shell mounts).
(claim (:site/concept entity) :xyz.tonk.site/concept)

; GAP: a concept pinned to an entity, `this: tonk:route`. YAML 1804.

; A route: maps a path pattern to the model the SW mounts.

; The axum/matchit path pattern.
(claim (:route/path text) :xyz.tonk.route/path)

; The route model to render when this path matches.
(claim (:route/concept entity) :xyz.tonk.route/concept)

; GAP: an optional field, `maybe: selection`, as on `site`. YAML 2750-2754.
; GAP: a layer named by the YAML's prose, "Session facts": a claim can
; name its layer, `:in :session`, and core says it in a description only,
; so these claims name none.

; One opening of the command palette, as interpreted so far. Session facts.

; What is typed.
(claim (:expression/input text) :tonk.dialog.intent.expression/input)

; The tab's site, where the palette was opened.
(claim (:expression/site entity) :tonk.dialog.intent.expression/site)

; When the line was last interpreted.
(claim (:expression/time float) :tonk.dialog.intent.expression/time)

; What an expression could mean as one command. Rules derive the command's
; field values onto it.

; The expression it was read from.
(claim (:intent/expression entity) :tonk.dialog.intent/expression)

; The command it would run.
(claim (:intent/command entity) :tonk.dialog.intent/command)

; Invocations: what became of a command someone ran. An invoker that wants
; to follow a command (the command palette) stamps it, as it lands in
; `channel:` for one tick, with when it was run and which command it is;
; rules copy that command's life into the stack's `session:` layer.
; Ported from tonk's core.yaml 3005-3036.

; GAP: a concept pinned to an entity, `this: tonk:command/invoked`: the
; notation names no entity for a concept (gaps row 6). YAML 3026.
; GAP: a sized type, `as: float:64`: the notation's types are unsized, so
; `at` is `float`. YAML 3031.

; A followed command as it lands, in `channel:` for one tick.

; When the invoker ran it, in milliseconds since the epoch, by its own clock.
(claim (:command/invoked-at float) :xyz.tonk.command/invoked-at)

; The concept of the command that was run.
(claim (:command/concept entity) :xyz.tonk.command/concept)
