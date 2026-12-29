
(concept :v/n :the eg.v/n :as natural)
(concept :v/m :the eg.v/m :as natural)
(concept :v/t :the eg.v/t :as text)
(concept :v/o :the eg.v/o :as text)
(concept :v/to :the eg.v/to :as entity)
(concept :v/tag :the eg.v/tag :as text)
(concept :v/big :the eg.v/big :as natural)
(rule (deduce (?p :v/big* ?n)) (?p :v/n ?n) (?n >= 10))
