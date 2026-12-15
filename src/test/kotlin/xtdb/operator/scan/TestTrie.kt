package xtdb.operator.scan

import xtdb.trie.HashTrie

class TestTrie(override val rootNode: HashTrie.Node<Leaf>?) : HashTrie<TestTrie.Leaf> {

    class Branch(override val path: ByteArray, override val hashChildren: List<HashTrie.Node<Leaf>?>) : HashTrie.IidBranch<Leaf>

    class Recency(override val path: ByteArray, override val buckets: List<HashTrie.RecencyBranch.Bucket<Leaf>>) : HashTrie.RecencyBranch<Leaf>

    class Leaf(override val path: ByteArray, val pageIdx: Int) : HashTrie.Leaf<Leaf>

    companion object {
        sealed interface Builder {
            class Branch(val children: List<Builder?>) : Builder {
                override fun build(part: List<Byte>): HashTrie.Node<TestTrie.Leaf> =
                    Branch(
                        part.toByteArray(),
                        children.mapIndexed { idx, child -> child?.build(part + idx.toByte()) }
                    )
            }

            class Recency(val buckets: List<Builder>) : Builder {
                override fun build(part: List<Byte>): HashTrie.Node<TestTrie.Leaf> =
                    Recency(
                        part.toByteArray(),
                        buckets.mapIndexed { idx, bucket -> HashTrie.RecencyBranch.Bucket(idx.toLong(), bucket.build(part)) }
                    )
            }

            class Leaf(val pageIdx: Int) : Builder {
                override fun build(part: List<Byte>): HashTrie.Node<TestTrie.Leaf> = Leaf(part.toByteArray(), pageIdx)
            }

            fun build(part: List<Byte> = emptyList()): HashTrie.Node<TestTrie.Leaf>
        }

        fun b(vararg children: Builder?) = Builder.Branch(children.toList())
        fun r(vararg buckets: Builder) = Builder.Recency(buckets.toList())
        fun l(pageIdx: Int) = Builder.Leaf(pageIdx)
    }
}
