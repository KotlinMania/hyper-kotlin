// port-lint: source common/io/compat.rs
package io.github.kotlinmania.hyper.common.io.compat

import io.github.kotlinmania.hyper.rt.io.Read
import io.github.kotlinmania.hyper.rt.io.Write
import io.github.kotlinmania.hyper.rt.io.pollFlush
import io.github.kotlinmania.hyper.rt.io.pollRead
import io.github.kotlinmania.hyper.rt.io.pollShutdown
import io.github.kotlinmania.hyper.rt.io.pollWrite
import io.github.kotlinmania.hyper.rt.io.pollWriteVectored
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.ioslice.IoSlice
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.tokio.io.ReadBuf

/**
 * This adapts from `hyper` IO traits to the ones in Tokio.
 *
 * This is currently used by `h2`, and by hyper internal unit tests.
 */
public open class Compat<T>(
    public var value: T,
) {
    public var field0: T
        get() = value
        set(v) {
            value = v
        }

    override fun toString(): String = "Compat(value=$value)"

    public open fun p(): Pin<T> {
        // SAFETY: The simplest of projections. This is just
        // a wrapper, we don't do anything that would undo the projection.
        return this.mapUncheckedMut({ me -> me.value })
    }

    public companion object {
        public fun <T> new(io: T): Compat<T> = Compat(io)
    }
}

/**
 * `pollRead` fn implementation for `Compat<T>`.
 */
public fun <T> Compat<T>.pollRead(cx: Context, tbuf: ReadBuf): Poll<Result<Unit, Error>> where T : Read {
    val init = tbuf.initialized().len()
    val filled = tbuf.filled().size
    // SAFETY:
    // 1. `tbuf.innerMut()` returns a raw pointer/mutable slice which we wrap into
    // a `rt.ReadBuf` that is layout-compatible with the source `tokio.io.ReadBuf`.
    // 2. We explicitly restore the `init` and `filled` states from the original buffer
    // to maintain the invariant that the new `ReadBuf` tracks the same progress.
    // 3. The underlying memory remains valid and uniquely accessible via `tbuf` for
    // the duration of this poll operation.
    val (newInit, newFilled) =
        run {
            val buf = io.github.kotlinmania.hyper.rt.io.ReadBuf.uninit(tbuf.innerMut())
            buf.setInit(init)
            buf.setFilled(filled)
            run {
                val matchVal = this.p().pollRead(cx, buf.unfilled())
                when {
                    matchVal is Poll.Ready && matchVal.value is Result.Ok -> Pair(buf.initLen(), buf.len())
                    else -> {
                        val other = matchVal
                        return other
                    }
                }
            }
        }
    val nInit = newInit - init
    // SAFETY:
    // 1. `tbuf.assumeInit(nInit)` is safe because `rt.Read.pollRead`
    // guarantees that the bytes written into the buffer were initialized.
    // 2. `tbuf.setFilled(newFilled)` is safe because `newFilled` is derived
    // directly from the buffer state after the successful read operation.
    run {
        tbuf.assumeInit(nInit)
        tbuf.setFilled(newFilled)
    }
    return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
}

public fun <T> Compat<T>.pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>> where T : Write = this.p().pollWrite(cx, buf)

public fun <T> Compat<T>.pollFlush(cx: Context): Poll<Result<Unit, Error>> where T : Write = this.p().pollFlush(cx)

public fun <T> Compat<T>.pollShutdown(cx: Context): Poll<Result<Unit, Error>> where T : Write = this.p().pollShutdown(cx)

public fun <T> Compat<T>.isWriteVectored(): Boolean where T : Write = this.value.isWriteVectored()

public fun <T> Compat<T>.pollWriteVectored(cx: Context, bufs: List<IoSlice>): Poll<Result<Int, Error>> where T : Write = this.p().pollWriteVectored(cx, bufs)
