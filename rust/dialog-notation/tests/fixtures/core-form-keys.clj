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

; Writing and deducing: the two forms. A set has no first member for a
; pattern to name, so that a key holds a fact is a premise over what its
; run took.
(deduce {:when   #{(?f :syntax-form `(app/do {:assert (option #{... ?assert}) :retract (option #{... ?retract})
                                :deduce (option #{... ?deduce}) :when (option #{... ?premise}) ... _}))
                   (?assert collection-member _)
                   (?deduce collection-member _)}
         :assert #{(?f :syntax-expansion* `(induce {:when    #{... ?premise}
                                    :assert  #{... ?assert}
                                    :retract #{... ?retract}}))
                   (?f :syntax-expansion* `(deduce {:when   #{... ?premise}
                                    :assert #{... ?deduce}}))}
         :name   :do/both})
(deduce {:when   #{(?f :syntax-form `(app/do {:assert (option #{... ?assert}) :retract (option #{... ?retract})
                                :deduce (option #{... ?deduce}) :when (option #{... ?premise}) ... _}))
                   (?retract collection-member _)
                   (?deduce collection-member _)}
         :assert #{(?f :syntax-expansion* `(induce {:when    #{... ?premise}
                                    :assert  #{... ?assert}
                                    :retract #{... ?retract}}))
                   (?f :syntax-expansion* `(deduce {:when   #{... ?premise}
                                    :assert #{... ?deduce}}))}
         :name   :do/both-retracting})

; Deducing alone. Every rule that takes a form has its say, so each kind
; says what it is not for.
(deduce {:when   #{(?f :syntax-form `(app/do {:assert (option #{... ?assert}) :retract (option #{... ?retract})
                                :deduce (option #{... ?deduce}) :when (option #{... ?premise}) ... _}))
                   (?deduce collection-member _)
                   (unless (?assert collection-member _))
                   (unless (?retract collection-member _))}
         :assert #{(?f :syntax-expansion* `(deduce {:when   #{... ?premise}
                                    :assert #{... ?deduce}}))}
         :name   :do/deduce})

; Writing alone. One that asserts and retracts is taken by both, which say
; one `induce` of it.
(deduce {:when   #{(?f :syntax-form `(app/do {:assert (option #{... ?assert}) :retract (option #{... ?retract})
                                :deduce (option #{... ?deduce}) :when (option #{... ?premise}) ... _}))
                   (?assert collection-member _)
                   (unless (?deduce collection-member _))}
         :assert #{(?f :syntax-expansion* `(induce {:when    #{... ?premise}
                                    :assert  #{... ?assert}
                                    :retract #{... ?retract}}))}
         :name   :do/write})
(deduce {:when   #{(?f :syntax-form `(app/do {:assert (option #{... ?assert}) :retract (option #{... ?retract})
                                :deduce (option #{... ?deduce}) :when (option #{... ?premise}) ... _}))
                   (?retract collection-member _)
                   (unless (?deduce collection-member _))}
         :assert #{(?f :syntax-expansion* `(induce {:when    #{... ?premise}
                                    :assert  #{... ?assert}
                                    :retract #{... ?retract}}))}
         :name   :do/write-retracting})

; A form over `do` writes its facts, then keyword pairs, then its
; premises; the keyword pairs are keys of the `do`.

; Asserting several facts.
(deduce {:when   #{(?f :syntax-form `(app/assert-each #{... ?fact} ... {?key ?value} ... ?premise))}
         :assert #{(?f :syntax-expansion* `(app/do {:assert #{... ?fact} :when #{... ?premise} ... {?key ?value}}))}
         :name   :assert-each})

; Retracting several facts.
(deduce {:when   #{(?f :syntax-form `(app/retract-each #{... ?fact} ... {?key ?value} ... ?premise))}
         :assert #{(?f :syntax-expansion* `(app/do {:retract #{... ?fact} :when #{... ?premise} ... {?key ?value}}))}
         :name   :retract-each})

; Deducing several facts.
(deduce {:when   #{(?f :syntax-form `(app/derive-each #{... ?fact} ... {?key ?value} ... ?premise))}
         :assert #{(?f :syntax-expansion* `(app/do {:deduce #{... ?fact} :when #{... ?premise} ... {?key ?value}}))}
         :name   :derive-each})

; Deducing one fact.
(deduce {:when   #{(?f :syntax-form `(app/derive ?fact ... {?key ?value} ... ?premise)) (fact ?fact)}
         :assert #{(?f :syntax-expansion* `(app/do {:deduce #{?fact} :when #{... ?premise} ... {?key ?value}}))}
         :name   :derive})
