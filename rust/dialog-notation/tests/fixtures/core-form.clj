; The core form, and the forms over it, as rules about syntax over the
; primitive `rule`.
;
;   (do {:effect #{(assert fact) (retract fact) (deduce fact)}
;        :when #{premise …}
;        … other keys})
;
; Each effect is a rule of its own, over the same premises. `:when` may
; be left out. The other keys say something about the definition; the
; primitive rule has no place for them, so `do` lets them be.

; A deduction is its fact: a rule's head with no word.
(rule (syntax ?fact)
  (expand (deduce ?fact)))

; Several effects are several heads, a rule each.
(rule (syntax (all ... ?effect))
  (expand (effects #{... ?effect})))

(rule (syntax (rule (effects #{... ?effect}) ... ?premise))
  (expand (do {:effect #{... ?effect} :when #{... ?premise} ... _})))

; A form over `do` writes its effects, then keyword pairs, then its
; premises. Each keyword pair is a key of the `do`, taken one a step.
(rule (syntax (keyed {?key ?value ... ?keys} ?effects ... ?rest))
  (expand (keyed {... ?keys} ?effects ?key ?value ... ?rest))
  (:keyword ?key))
(rule (syntax (do {:effect ?effects :when #{?first ... ?more} ... ?keys}))
  (expand (keyed {... ?keys} ?effects ?first ... ?more))
  (:application ?first))
(rule (syntax (do {:effect ?effects ... ?keys}))
  (expand (keyed {... ?keys} ?effects)))

; Asserting several facts.
(rule (syntax (keyed {} #{... (assert ?fact)} ... ?rest))
  (expand (assert* #{... ?fact} ... ?rest)))

; Retracting several facts.
(rule (syntax (keyed {} #{... (retract ?fact)} ... ?rest))
  (expand (retract* #{... ?fact} ... ?rest)))

; Deducing several facts.
(rule (syntax (keyed {} #{... (deduce ?fact)} ... ?rest))
  (expand (deduce* #{... ?fact} ... ?rest)))

; Deducing one fact: what follows it is never empty, so it is not a
; deduction among the effects.
(rule (syntax (keyed {} #{(deduce ?fact)} ?next ... ?rest))
  (expand (deduce ?fact ?next ... ?rest)))
