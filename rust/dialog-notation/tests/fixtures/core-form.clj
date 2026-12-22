; The core form, and the forms over it, as rules about syntax over the
; notation's core forms, `induce` and `deduce`.
;
;   (app/do {:effect #{(assert fact) (retract fact) (derive fact)}
;        :when #{premise …}
;        … other keys})
;
; What it asserts and retracts is one `induce`, what it derives one
; `deduce`, each over the same premises; a `do` of both stands for the
; two, the `induce` first. `:when` may be left out. The core forms have
; places for other keys, `:name` and `:description`, but `do` lets its
; other keys be.

; The effects are taken one a step into a set for each kind: the
; asserted facts, the retracted and the derived.
(deduce {:when   #{(?f :syntax/form `(app/do {:effect #{(assert ?fact) ... ?effect} :assert #{... ?assert} ... ?keys}))}
         :assert #{(?f :syntax/expansion* `(app/do {:effect #{... ?effect} :assert #{?fact ... ?assert} ... ?keys}))}
         :name   :effect/assert})
(deduce {:when   #{(?f :syntax/form `(app/do {:effect #{(retract ?fact) ... ?effect} :retract #{... ?retract} ... ?keys}))}
         :assert #{(?f :syntax/expansion* `(app/do {:effect #{... ?effect} :retract #{?fact ... ?retract} ... ?keys}))}
         :name   :effect/retract})
(deduce {:when   #{(?f :syntax/form `(app/do {:effect #{(derive ?fact) ... ?effect} :deduce #{... ?deduce} ... ?keys}))}
         :assert #{(?f :syntax/expansion* `(app/do {:effect #{... ?effect} :deduce #{?fact ... ?deduce} ... ?keys}))}
         :name   :effect/derive})

; Then, as in the other shape: writing and deducing, the two forms.
(deduce {:when   #{(?f :syntax/form `(app/do {:assert #{?first ... ?assert} :retract #{... ?retract}
                                :deduce #{?fact ... ?deduce} :when #{... ?premise} ... _}))}
         :assert #{(?f :syntax/expansion* `(induce {:when    #{... ?premise}
                                    :assert  #{?first ... ?assert}
                                    :retract #{... ?retract}}))
                   (?f :syntax/expansion* `(deduce {:when   #{... ?premise}
                                    :assert #{?fact ... ?deduce}}))}
         :name   :do/both})
(deduce {:when   #{(?f :syntax/form `(app/do {:assert #{... ?assert} :retract #{?first ... ?retract}
                                :deduce #{?fact ... ?deduce} :when #{... ?premise} ... _}))}
         :assert #{(?f :syntax/expansion* `(induce {:when    #{... ?premise}
                                    :assert  #{... ?assert}
                                    :retract #{?first ... ?retract}}))
                   (?f :syntax/expansion* `(deduce {:when   #{... ?premise}
                                    :assert #{?fact ... ?deduce}}))}
         :name   :do/both-retracting})

; Deducing alone.
(deduce {:when   #{(?f :syntax/form `(app/do {:deduce #{?fact ... ?deduce} :when #{... ?premise} ... _}))}
         :assert #{(?f :syntax/expansion* `(deduce {:when   #{... ?premise}
                                    :assert #{?fact ... ?deduce}}))}
         :name   :do/deduce})

; Writing alone.
(deduce {:when   #{(?f :syntax/form `(app/do {:assert #{... ?assert} :retract #{... ?retract}
                                :when #{... ?premise} ... _}))}
         :assert #{(?f :syntax/expansion* `(induce {:when    #{... ?premise}
                                    :assert  #{... ?assert}
                                    :retract #{... ?retract}}))}
         :name   :do/write})

; A form over `do` writes its effects, then keyword pairs, then its
; premises; the keyword pairs are keys of the `do`.

; Asserting several facts.
(deduce {:when   #{(?f :syntax/form `(app/assert-each #{... ?fact} ... {?key ?value} ... ?premise))}
         :assert #{(?f :syntax/expansion* `(app/do {:effect #{... (assert ?fact)} :when #{... ?premise} ... {?key ?value}}))}
         :name   :assert-each})

; Retracting several facts.
(deduce {:when   #{(?f :syntax/form `(app/retract-each #{... ?fact} ... {?key ?value} ... ?premise))}
         :assert #{(?f :syntax/expansion* `(app/do {:effect #{... (retract ?fact)} :when #{... ?premise} ... {?key ?value}}))}
         :name   :retract-each})

; Deducing several facts.
(deduce {:when   #{(?f :syntax/form `(app/derive-each #{... ?fact} ... {?key ?value} ... ?premise))}
         :assert #{(?f :syntax/expansion* `(app/do {:effect #{... (derive ?fact)} :when #{... ?premise} ... {?key ?value}}))}
         :name   :derive-each})

; Deducing one fact.
(deduce {:when   #{(?f :syntax/form `(app/derive ?fact ... {?key ?value} ... ?premise)) (fact ?fact)}
         :assert #{(?f :syntax/expansion* `(app/do {:effect #{(derive ?fact)} :when #{... ?premise} ... {?key ?value}}))}
         :name   :derive})
