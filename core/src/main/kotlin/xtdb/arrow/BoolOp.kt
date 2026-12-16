package xtdb.arrow

enum class BoolOp(internal val absorbing: Boolean) { AND(false), OR(true) }
