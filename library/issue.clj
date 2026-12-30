; issue: work items, from tonk's rust/tonk-core/assets/library/issue.yaml.

; Issue title
(concept :issue/title :the io.gozala.issue/title :as text)

; Description of the issue
(concept :issue/description :the io.gozala.issue/description :as text)

; Type of issue represented by an entity acting like a category.
; While it is open ended and you can have any kind of isues we recognize following ones
;
; :bug     - Something broken than needs fixing
; :feature - New functionality
; :task    - Work item (tests, docs, refactoring)
; :epic    - Large feature with subtasks
; :chore   - Maintenance (dependencies, tooling)
(concept :issue/type :the io.gozala.issue/type :as entity)

; Priority for the issue as an entity we recognize following
;
; :critical - Security, data loss, broken builds
; :high     - Major features, important bugs
; :medium   - Nice-to-have features, minor bugs
; :low      - Polish, optimization
; :backlog  - Future ideas
(concept :issue/priority :the io.gozala.issue/priority :as entity)

; Status of this issue we recognize following
;
; :open
; :fixed
; :progress
; :canceled
(concept :issue/status :the io.gozala.issue/status :as entity)

; Hard dependency. Another issue this blocks
(concept :issue/blocks :the io.gozala.issue/blocks :as entity)

; Work items with priorities, types, labels, and dependencies
(concept :issue/item :the io.gozala.issue/item
  :as {:title text :description text :type entity :priority entity :status entity})
(rule (deduce (?issue :issue/item {:title ?title :description ?description :type ?type
                                   :priority ?priority :status ?status}))
  (?issue :issue/title ?title
          :issue/description ?description
          :issue/type ?type
          :issue/priority ?priority
          :issue/status ?status))

; An issue by the name an address and a cell call it: `/issue`,
; `i:1@issue`, `(select (?issue :tonk/issue {:title ?title}))`.
(concept :tonk/issue :the xyz.tonk/issue
  :as {:title text :description text :type entity :priority entity :status entity})
(rule (deduce (?issue :tonk/issue {:title ?title :description ?description :type ?type
                                   :priority ?priority :status ?status}))
  (?issue :issue/item {:title ?title :description ?description :type ?type
                       :priority ?priority :status ?status}))
