// port-lint: source common/io/rewind.rs
package io.github.kotlinmania.hyper.common.io.rewind

import io.github.kotlinmania.bytes.buf.bufimpl.Buf
import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.hyper.rt.io.Read
import io.github.kotlinmania.hyper.rt.io.ReadBufCursor
import io.github.kotlinmania.hyper.rt.io.Write
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.ioslice.IoSlice
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

/**
 * Combine a buffer with an IO, rewinding reads to use the buffer.
 */
public open class Rewind<T>(
    public var pre: Bytes?,
    public var inner: T,
) {
    override fun toString(): String = "Rewind(pre=$pre, inner=$inner)"

    public open fun intoInner(): Pair<T, Bytes> = Pair(this.inner, (this.pre ?: Bytes.default()))

    public companion object {
        public fun <T> newBuffered(io: T, buf: Bytes): Rewind<T> = Rewind(pre = buf, inner = io)
    }
}

public fun <T> Rewind<T>.pollRead(cx: Context, buf: ReadBufCursor): Poll<Result<Unit, Error>> where T : Read {
    when (val matchVal = this.pre.also { this.pre = null }) {
        null -> {}
        else -> {
            val prefix = matchVal
            // If there are no remaining bytes, let the bytes get dropped.
            if (!prefix.isEmpty()) {
                val copyLen = minOf(prefix.len(), buf.remaining())
                // Note: There should be a way to do following two lines cleaner...
                buf.putSlice(prefix[0 until copyLen])
                prefix.advance(copyLen)
                // Put back what's left
                if (!prefix.isEmpty()) {
                    this.pre = prefix
                }
                return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
            }
        }
    }
    return Pin.new(this.inner).pollRead(cx, buf)
}

public class RewindReadAdapter<T>(
    public val value: Rewind<T>,
) : Read where T : Read {
    public override fun pollRead(cx: Context, buf: ReadBufCursor): Poll<Result<Unit, Error>> = this.value.pollRead(cx, buf)
}

public fun <T> Rewind<T>.asRead(): Read where T : Read = RewindReadAdapter<T>(this)

public fun <T> Rewind<T>.pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>> where T : Write = Pin.new(this.inner).pollWrite(cx, buf)

public fun <T> Rewind<T>.pollWriteVectored(cx: Context, bufs: List<IoSlice>): Poll<Result<Int, Error>> where T : Write = Pin.new(this.inner).pollWriteVectored(cx, bufs)

public fun <T> Rewind<T>.pollFlush(cx: Context): Poll<Result<Unit, Error>> where T : Write = Pin.new(this.inner).pollFlush(cx)

public fun <T> Rewind<T>.pollShutdown(cx: Context): Poll<Result<Unit, Error>> where T : Write = Pin.new(this.inner).pollShutdown(cx)

public fun <T> Rewind<T>.isWriteVectored(): Boolean where T : Write = this.inner.isWriteVectored()

public class RewindWriteAdapter<T>(
    public val value: Rewind<T>,
) : Write where T : Write {
    public override fun pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>> = this.value.pollWrite(cx, buf)

    public override fun pollWriteVectored(cx: Context, bufs: List<IoSlice>): Poll<Result<Int, Error>> = this.value.pollWriteVectored(cx, bufs)

    public override fun pollFlush(cx: Context): Poll<Result<Unit, Error>> = this.value.pollFlush(cx)

    public override fun pollShutdown(cx: Context): Poll<Result<Unit, Error>> = this.value.pollShutdown(cx)

    public override fun isWriteVectored(): Boolean = this.value.isWriteVectored()
}

public fun <T> Rewind<T>.asWrite(): Write where T : Write = RewindWriteAdapter<T>(this)
