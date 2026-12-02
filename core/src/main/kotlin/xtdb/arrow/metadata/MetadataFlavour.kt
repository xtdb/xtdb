package xtdb.arrow.metadata

import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.arrow.IntVector
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorReader
import xtdb.util.Hasher
import java.nio.ByteBuffer

sealed interface MetadataFlavour {
    val valueCount: Int
    val nullable: Boolean
    val arrowType: ArrowType
    fun isNull(idx: Int): Boolean

    sealed interface Numeric : MetadataFlavour {
        fun getMetaDouble(idx: Int): Double

        fun minMaxInto(minMax: DoubleMinMax, mask: Mask) {
            check(mask.rowCount == valueCount) { "mask is over ${mask.rowCount} rows, this over $valueCount" }
            repeat(valueCount) { if (mask.isSet(it) && !isNull(it)) minMax.applyMinMax(getMetaDouble(it)) }
        }
    }

    interface Presence : MetadataFlavour

    interface Number : Numeric {
        fun getAsDouble(idx: Int): Double

        override fun getMetaDouble(idx: Int) = getAsDouble(idx)
    }

    interface DateTime : Numeric
    interface Duration : Numeric
    interface TimeOfDay : Numeric

    interface Bytes : MetadataFlavour {
        fun getBytes(idx: Int): ByteBuffer
        fun hashTo(out: IntVector, hasher: Hasher, sel: IntArray?)
    }

    interface List : MetadataFlavour {
        val listElements: VectorReader
    }

    interface Set : MetadataFlavour {
        val listElements: VectorReader
    }

    interface Struct : MetadataFlavour {
        val children: Map<String, VectorReader>

        /**
         * The mask over the rows of [children] that their metadata is taken under, given [mask] over this struct's rows:
         * the rows [mask] selects where this struct isn't null.
         */
        fun childMask(mask: Mask): Mask {
            check(mask.rowCount == valueCount) { "mask is over ${mask.rowCount} rows, this over $valueCount" }
            return if (!nullable) mask
            else Mask.Builder(mask.rowCount).also { rows ->
                for (idx in 0 until mask.rowCount) if (mask.isSet(idx) && !isNull(idx)) rows.add(idx)
            }.build()
        }
    }

    companion object {
        internal fun MetadataFlavour.translatingRows(
            translateMask: (Mask) -> Mask, translateSel: (IntArray) -> IntArray
        ): MetadataFlavour {
            val f = this
            return when (f) {
                is Number -> object : Number by f {
                    override fun minMaxInto(minMax: DoubleMinMax, mask: Mask) = f.minMaxInto(minMax, translateMask(mask))
                }

                is DateTime -> object : DateTime by f {
                    override fun minMaxInto(minMax: DoubleMinMax, mask: Mask) = f.minMaxInto(minMax, translateMask(mask))
                }

                is Duration -> object : Duration by f {
                    override fun minMaxInto(minMax: DoubleMinMax, mask: Mask) = f.minMaxInto(minMax, translateMask(mask))
                }

                is TimeOfDay -> object : TimeOfDay by f {
                    override fun minMaxInto(minMax: DoubleMinMax, mask: Mask) = f.minMaxInto(minMax, translateMask(mask))
                }

                is Bytes -> object : Bytes by f {
                    override fun hashTo(out: IntVector, hasher: Hasher, sel: IntArray?) =
                        f.hashTo(out, hasher, sel?.let(translateSel))
                }

                is Struct -> object : Struct by f {
                    override fun childMask(mask: Mask) = f.childMask(translateMask(mask))
                }

                is Presence, is List, is Set -> f
            }
        }
    }
}