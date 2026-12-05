; The core form in the other shape, a key for each kind of effect, and
; the forms over it, as rules about syntax over the primitive `rule`.
;
;   (do {:assert #{fact …} :retract #{fact …} :deduce #{fact …}
;        :when #{premise …}
;        … other keys})
;
; Any of the keys may be left out. Each fact is a rule of its own, over
; the same premises, and `do` lets the other keys be.

; The facts are several heads, a rule each.
(rule (syntax (all ... (assert ?assert) ... (retract ?retract) ... ?deduce))
  (expand (effects #{... ?assert} #{... ?retract} #{... ?deduce})))

(rule (syntax (rule (effects #{... ?assert} #{... ?retract} #{... ?deduce}) ... ?premise))
  (expand (do {:assert #{... ?assert} :retract #{... ?retract} :deduce #{... ?deduce}
               :when #{... ?premise} ... _})))

; A form over `do` writes its keys, then keyword pairs, then its
; premises. Each keyword pair is a key of the `do`, taken one a step.
(rule (syntax (keyed {?key ?value ... ?keys} ... ?rest))
  (expand (keyed {... ?keys} ?key ?value ... ?rest))
  (:keyword ?key))
(rule (syntax (do {:when #{?first ... ?more} ... ?keys}))
  (expand (keyed {... ?keys} ?first ... ?more))
  (:application ?first))
(rule (syntax (do {... ?keys}))
  (expand (keyed {... ?keys})))

; Asserting several facts.
(rule (syntax (keyed {:assert #{... ?fact}} ... ?rest))
  (expand (assert* #{... ?fact} ... ?rest)))

; Retracting several facts.
(rule (syntax (keyed {:retract #{... ?fact}} ... ?rest))
  (expand (retract* #{... ?fact} ... ?rest)))

; Deducing several facts.
(rule (syntax (keyed {:deduce #{... ?fact}} ... ?rest))
  (expand (deduce* #{... ?fact} ... ?rest)))

; Deducing one fact.
(rule (syntax (keyed {:deduce #{?fact}} ?next ... ?rest))
  (expand (deduce ?fact ?next ... ?rest)))
