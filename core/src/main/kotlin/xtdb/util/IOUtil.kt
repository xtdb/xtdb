package xtdb.util

import com.carrotsearch.hppc.IntObjectAssociativeContainer
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.future.asDeferred
import java.nio.channels.ClosedByInterruptException
import java.nio.channels.FileChannel
import java.nio.channels.WritableByteChannel
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption.*
import java.util.concurrent.CompletableFuture
import kotlin.contracts.ExperimentalContracts
import kotlin.contracts.InvocationKind.EXACTLY_ONCE
import kotlin.contracts.contract
import kotlin.io.path.createTempFile
import kotlin.io.path.deleteIfExists

/**
 * Runs [block], re-raising an interrupt reported by an NIO channel as an [InterruptedException].
 *
 * `runInterruptible` translates [InterruptedException] into cancellation, but an interrupted channel operation
 * throws [ClosedByInterruptException] instead.
 */
internal inline fun <T> rethrowingChannelInterrupts(block: () -> T): T =
    try {
        block()
    } catch (e: ClosedByInterruptException) {
        throw InterruptedException("interrupted mid channel operation").apply { initCause(e) }
    }

internal fun Path.openReadableChannel(): FileChannel = FileChannel.open(this, READ)
internal fun Path.openWritableChannel(): WritableByteChannel = Files.newByteChannel(this, WRITE, CREATE)

val String.asPath: Path
    get() = Path.of(this)

fun Iterable<AutoCloseable?>.closeAll() {
    var closeError: Throwable? = null

    for (c in this) {
        try {
            c?.close()
        } catch (e: Throwable) {
            if (closeError == null) closeError = e else closeError.addSuppressed(e)
        }
    }

    closeError?.let { throw it }
}

/**
 * Awaits a resource without cancelling the future: if the caller is cancelled first, the resource is closed once it arrives, rather than left open with no owner.
 */
internal suspend fun <T : AutoCloseable> CompletableFuture<T>.awaitClosingIfCancelled(): T =
    try {
        asDeferred().await()
    } catch (e: CancellationException) {
        thenAccept { it.close() }
        throw e
    }

fun <T : AutoCloseable> Lazy<T>.close() {
    if (isInitialized()) value.close()
}

fun <K, V : AutoCloseable?> Map<K, V>.closeAll() {
    values.closeAll()
}

fun <V : AutoCloseable?> IntObjectAssociativeContainer<V>.closeAll() {
    values().map { it.value }.closeAll()
}

@OptIn(ExperimentalContracts::class)
inline fun <T : AutoCloseable?, R> T.closeOnCatch(block: (T) -> R): R {
    contract { callsInPlace(block, EXACTLY_ONCE) }

    return try {
        block(this)
    } catch (e: Throwable) {
        try {
            this?.close()
        } catch (closeError: Throwable) {
            e.addSuppressed(closeError)
        }
        throw e
    }
}

inline fun <C : AutoCloseable?, L : Iterable<C>, R> L.closeAllOnCatch(block: (L) -> R): R =
    try {
        block(this)
    } catch (e: Throwable) {
        try {
            closeAll()
        } catch (closeError: Throwable) {
            e.addSuppressed(closeError)
        }
        throw e
    }

inline fun <K, C : AutoCloseable?, M : Map<K, C>, R> M.closeAllOnCatch(block: (M) -> R): R =
    values.closeAllOnCatch { block(this) }

inline fun <R> Path.deleteOnCatch(block: (Path) -> R): R =
    try {
        block(this)
    } catch (e: Throwable) {
        try {
            deleteIfExists()
        } catch (deleteError: Throwable) {
            e.addSuppressed(deleteError)
        }
        throw e
    }

inline fun <C : AutoCloseable?, L : Map<*, C>, R> L.useAll(block: (L) -> R): R =
    values.useAll { block(this) }

inline fun <C : AutoCloseable?, L : Iterable<C>, R> L.useAll(block: (L) -> R): R {
    var blockError: Throwable? = null

    try {
        return block(this)
    } catch (e: Throwable) {
        blockError = e
        throw e
    } finally {
        if (blockError == null) {
            closeAll()
        } else {
            try {
                closeAll()
            } catch (closeError: Throwable) {
                blockError.addSuppressed(closeError)
            }
        }
    }
}

inline fun <C, L : Iterable<C>, R : AutoCloseable?> L.safeMap(block: (C) -> R): List<R> =
    mutableListOf<R>().closeAllOnCatch { els ->
        for (el in this) {
            els.add(block(el))
        }

        els
    }

inline fun <C, L : Iterable<C>, R : AutoCloseable?> L.safeMapIndexed(block: (Int, C) -> R): List<R> =
    mutableListOf<R>().closeAllOnCatch { els ->
        for ((idx, el) in this.withIndex()) {
            els.add(block(idx, el))
        }

        els
    }

inline fun <K, V, R : AutoCloseable?> Map<K, V>.safeMapValues(block: (K, V) -> R): Map<K, R> =
    LinkedHashMap<K, R>().closeAllOnCatch { acc ->
        for ((k, v) in this) {
            acc[k] = block(k, v)
        }

        acc
    }

class SafelyOpeningScope : AutoCloseable {
    val openedResources = mutableListOf<AutoCloseable>()

    fun <C : AutoCloseable?> open(block: () -> C): C =
        block().also { if (it != null) openedResources.add(it) }

    fun <C : AutoCloseable> openAll(block: () -> Iterable<C>): Iterable<C> =
        block().also { openedResources.addAll(it) }

    fun <K, C : AutoCloseable> openAllMap(block: () -> Map<K, C>): Map<K, C> =
        block().also { openedResources.addAll(it.values) }

    fun openTempFile(prefix: String, suffix: String): Path =
        createTempFile(prefix, suffix).also { path ->
            openedResources.add(AutoCloseable { path.deleteIfExists() })
        }

    override fun close() {
        openedResources.reversed().closeAll()
    }
}

inline fun <R> safelyOpening(block: SafelyOpeningScope.() -> R): R =
    SafelyOpeningScope().closeOnCatch { it.block() }
