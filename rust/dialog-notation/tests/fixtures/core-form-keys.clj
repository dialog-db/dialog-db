; The core form in the other shape, a key for each kind of effect, and
; the forms over it, as rules about syntax over the notation's core
; forms, `induce` and `deduce`.
;
;   (app/do {:assert #{fact …} :retract #{fact …} :deduce #{fact …}
;        :when #{premise …}
;        … other keys})
;
; Any of the keys may be left out. What it asserts and retracts is one
; `induce`, what it deduces one `deduce`, each over the same premises;
; a `do` of both stands for the two, the `induce` first. The core forms
; have places for other keys, `:name` and `:description`, but `do` lets
; its other keys be.

; Writing and deducing: the two forms.
(deduce {:when   #{(expand (app/do {:assert #{?first ... ?assert} :retract #{... ?retract}
                                :deduce #{?fact ... ?deduce} :when #{... ?premise} ... _}))}
         :assert #{(syntax (induce {:when    #{... ?premise}
                                    :assert  #{?first ... ?assert}
                                    :retract #{... ?retract}}))
                   (syntax (deduce {:when   #{... ?premise}
                                    :assert #{?fact ... ?deduce}}))}
         :name   :do/both})
(deduce {:when   #{(expand (app/do {:assert #{... ?assert} :retract #{?first ... ?retract}
                                :deduce #{?fact ... ?deduce} :when #{... ?premise} ... _}))}
         :assert #{(syntax (induce {:when    #{... ?premise}
                                    :assert  #{... ?assert}
                                    :retract #{?first ... ?retract}}))
                   (syntax (deduce {:when   #{... ?premise}
                                    :assert #{?fact ... ?deduce}}))}
         :name   :do/both-retracting})

; Deducing alone.
(deduce {:when   #{(expand (app/do {:deduce #{?fact ... ?deduce} :when #{... ?premise} ... _}))}
         :assert #{(syntax (deduce {:when   #{... ?premise}
                                    :assert #{?fact ... ?deduce}}))}
         :name   :do/deduce})

; Writing alone.
(deduce {:when   #{(expand (app/do {:assert #{... ?assert} :retract #{... ?retract}
                                :when #{... ?premise} ... _}))}
         :assert #{(syntax (induce {:when    #{... ?premise}
                                    :assert  #{... ?assert}
                                    :retract #{... ?retract}}))}
         :name   :do/write})

; A form over `do` writes its facts, then keyword pairs, then its
; premises; the keyword pairs are keys of the `do`.

; Asserting several facts.
(deduce {:when   #{(expand (app/assert-each #{... ?fact} ... {?key ?value} ... ?premise))}
         :assert #{(syntax (app/do {:assert #{... ?fact} :when #{... ?premise} ... {?key ?value}}))}
         :name   :assert-each})

; Retracting several facts.
(deduce {:when   #{(expand (app/retract-each #{... ?fact} ... {?key ?value} ... ?premise))}
         :assert #{(syntax (app/do {:retract #{... ?fact} :when #{... ?premise} ... {?key ?value}}))}
         :name   :retract-each})

; Deducing several facts.
(deduce {:when   #{(expand (app/derive-each #{... ?fact} ... {?key ?value} ... ?premise))}
         :assert #{(syntax (app/do {:deduce #{... ?fact} :when #{... ?premise} ... {?key ?value}}))}
         :name   :derive-each})

; Deducing one fact.
(deduce {:when   #{(expand (app/derive ?fact ... {?key ?value} ... ?premise)) (:fact ?fact)}
         :assert #{(syntax (app/do {:deduce #{?fact} :when #{... ?premise} ... {?key ?value}}))}
         :name   :derive})
