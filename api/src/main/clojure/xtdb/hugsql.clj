(ns xtdb.hugsql)

(def quoted-identifiers
  "HugSQL options that render each `:i` parameter as one quoted identifier, whatever characters the name holds.
   A quoted name isn't case-folded, so it has to match the table or column as it was created."

  ;; `:no-dot-split` is undocumented in HugSQL: without it, a name holding a dot renders as several identifiers.
  {:quoting :ansi, :no-dot-split true})
