package xtdb.cache

import xtdb.util.openReadableChannel
import java.lang.foreign.Arena
import java.lang.foreign.MemorySegment
import java.nio.channels.ClosedByInterruptException
import java.nio.channels.FileChannel
import java.nio.file.Path

interface PathLoader {
    /**
     * Maps the whole of the file at [path], read-only, into [arena].
     */
    fun load(path: Path, arena: Arena): MemorySegment

    companion object {
        operator fun invoke() = object : PathLoader {
            override fun load(path: Path, arena: Arena): MemorySegment =
                try {
                    path.openReadableChannel().use { ch ->
                        ch.map(FileChannel.MapMode.READ_ONLY, 0, ch.size(), arena)
                    }
                } catch (e: ClosedByInterruptException) {
                    throw InterruptedException(e.message)
                }
        }
    }
}
