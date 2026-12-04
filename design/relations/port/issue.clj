; issue: work items, ported from tonk's
; rust/tonk-core/assets/library/issue.yaml (100 lines) into the relation
; notation of design/relations/sketches.md, second spelling. Form by form,
; in the source's order. The conventions every port shares are at the top
; of FINDINGS.md; a line `; PROPOSED:` or `; DOES NOT FIT:` is listed there.
;
; PROPOSED: descriptions. The source stores a description on every
; attribute (required) and concept as data (`db.meta/description`). Here
; each is a `;` comment above its form, so it is no longer on the branch.
; A `:doc` key in the claim map is the natural place; it is not used here
; because the sketch has none. (6 attribute descriptions, 1 concept.)

; Issue title. YAML 1-4.
(claim (entity :issue/title text)
  {:the :io.gozala.issue/title :cardinality :one})

; Description of the issue. YAML 6-9.
(claim (entity :issue/description text)
  {:the :io.gozala.issue/description :cardinality :one})

; Type of issue represented by an entity acting like a category.
; While it is open ended and you can have any kind of isues we recognize
; following ones
;
; bug:. - Something broken than needs fixing
; feature:. - New functionality
; task:. - Work item (tests, docs, refactoring)
; epic:. -  Large feature with subtasks
; chore:. - Maintenance (dependencies, tooling)
;
; Open ended, so not the listed set `[:bug :feature :task :epic :chore]`,
; which would close it. The recognized values stay prose. YAML 11-22.
(claim (entity :issue/type entity)
  {:the :io.gozala.issue/type :cardinality :one})

; Priority for the issue as an entity we recognize following
;
; critical:. - Security, data loss, broken builds
; high:. - Major features, important bugs
; medium:. - Nice-to-have features, minor bugs
; low:. - Polish, optimization
; backlog:. - Future ideas
; YAML 24-34.
(claim (entity :issue/priority entity)
  {:the :io.gozala.issue/priority :cardinality :one})

; Status of this issue we recognize following
;
; open:.
; fixed:.
; progress:.
; canceled:.
; YAML 36-46.
(claim (entity :issue/status entity)
  {:the :io.gozala.issue/status :cardinality :one})

; Hard dependency. Another issue this blocks. `pick: :all`. YAML 48-53.
(claim (entity :issue/blocks entity)
  {:the :io.gozala.issue/blocks :cardinality :many})

; Work items with priorities, types, labels, and dependencies.
;
; The source's concept re-declares all five attributes inline (with the
; same descriptions) even though the `attribute!` forms above already
; declare them; here the query only names them. `blocks` is not in the
; concept, so it is not in the query either. YAML 55-100.
;
; The source's `issue!:` assertion wrote an issue through this concept
; (every field at once, entity derived from the body). A query is read
; only: writing an issue now means asserting the five relations, see
; FINDINGS.md "read and write through one name".
(query (?issue :issue {:title ?title
                       :description ?description
                       :type ?type
                       :priority ?priority
                       :status ?status})
  (?issue :issue/title ?title
          :issue/description ?description
          :issue/type ?type
          :issue/priority ?priority
          :issue/status ?status))
