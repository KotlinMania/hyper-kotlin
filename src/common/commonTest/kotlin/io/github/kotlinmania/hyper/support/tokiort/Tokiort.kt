// port-lint: tests tests/support/tokiort.rs
package io.github.kotlinmania.hyper.support.tokiort

import io.github.kotlinmania.hyper.rt.io.Read
import io.github.kotlinmania.hyper.rt.io.ReadBufCursor
import io.github.kotlinmania.hyper.rt.timer.Sleep
import io.github.kotlinmania.hyper.rt.timer.Timer
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.ioslice.IoSlice
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.rustlang.std.time.Instant
import io.github.kotlinmania.serdejson.read.pollRead
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncWrite
import io.github.kotlinmania.tokio.io.ReadBuf
import io.github.kotlinmania.tokio.io.pollFlush
import io.github.kotlinmania.tokio.io.pollRead
import io.github.kotlinmania.tokio.io.pollShutdown
import io.github.kotlinmania.tokio.io.pollWrite
import io.github.kotlinmania.tokio.io.pollWriteVectored
import io.github.kotlinmania.tokio.task.spawn

// Various runtimes for hyper

/**
 * An Executor that uses the tokio runtime.
 */
public open class TokioExecutor {
    public open fun clone(): TokioExecutor = TokioExecutor()

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<TokioExecutor> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "TokioExecutor",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    TokioExecutor()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<TokioExecutor> = TYPE_LAYOUT
    }
}

public fun <Output, F> TokioExecutor.execute(fut: F) where F : Future<Output> {
    spawn(fut)
}

/**
 * A Timer that uses the tokio runtime.
 */
public open class TokioTimer : Timer {
    public open fun clone(): TokioTimer = TokioTimer()

    override fun toString(): String = "TokioTimer()"

    public open fun sleep(duration: Duration): Pin<Sleep> = Box.pin(TokioSleep(inner = io.github.kotlinmania.tokio.time.sleep(duration)))

    public open fun sleepUntil(deadline: Instant): Pin<Sleep> = Box.pin(TokioSleep(inner = io.github.kotlinmania.tokio.time.sleepUntil(deadline.into())))

    public open fun now(): Instant = io.github.kotlinmania.tokio.time.Instant.now().into()

    public open fun reset(sleep: Pin<Sleep>, newDeadline: Instant) {
        when (val matchVal = sleep.asMut().downcastMutPin<TokioSleep>()) {
            null -> {}
            else -> {
                val sleep1 = matchVal
                sleep1.reset(newDeadline)
            }
        }
    }

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<TokioTimer> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "TokioTimer",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    TokioTimer()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<TokioTimer> = TYPE_LAYOUT

        /**
         * Create a new TokioTimer
         */
        public fun new(): TokioTimer = TokioTimer()
    }
}

public fun TokioSleep.poll(cx: Context): Poll<Unit> = this.project().inner.poll(cx)

public fun TokioSleep.reset(deadline: Instant) {
    this.project().inner.asMut().reset(deadline)
}

public fun <T> TokioIo.Companion.new(inner: T): TokioIo<T> = TokioIo(inner = inner)

public fun <T> TokioIo<T>.inner(): T = this.inner

public fun <T> TokioIo<T>.pollRead(cx: Context, buf: ReadBufCursor): Poll<Result<Unit, Error>> where T : AsyncRead {
    val n =
        run {
            val tbuf = ReadBuf.uninit(buf.asMut())
            run {
                val matchVal = this.project().inner.pollRead(cx, tbuf)
                when {
                    matchVal is Poll.Ready && matchVal.value is Result.Ok -> tbuf.filled().len()
                    else -> {
                        val other = matchVal
                        return other
                    }
                }
            }
        }
    run {
        buf.advance(n)
    }
    return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
}

public fun <T> TokioIo<T>.pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>> where T : AsyncWrite = this.project().inner.pollWrite(cx, buf)

public fun <T> TokioIo<T>.pollFlush(cx: Context): Poll<Result<Unit, Error>> where T : AsyncWrite = this.project().inner.pollFlush(cx)

public fun <T> TokioIo<T>.pollShutdown(cx: Context): Poll<Result<Unit, Error>> where T : AsyncWrite = this.project().inner.pollShutdown(cx)

public fun <T> TokioIo<T>.isWriteVectored(): Boolean where T : AsyncWrite = this.inner.isWriteVectored()

public fun <T> TokioIo<T>.pollWriteVectored(cx: Context, bufs: List<IoSlice>): Poll<Result<Int, Error>> where T : AsyncWrite = this.project().inner.pollWriteVectored(cx, bufs)

public fun <T> TokioIo<T>.pollRead(cx: Context, tbuf: ReadBuf): Poll<Result<Unit, Error>> where T : Read<T> {
    // let init = tbuf.initialized().len();
    val filled = tbuf.filled().len()
    val subFilled =
        run {
            val buf = io.github.kotlinmania.hyper.rt.io.ReadBuf.uninit(tbuf.unfilledMut())
            run {
                val matchVal = this.project().inner.pollRead(cx, buf.unfilled())
                when {
                    matchVal is Poll.Ready && matchVal.value is Result.Ok -> buf.filled().len()
                    else -> {
                        val other = matchVal
                        return other
                    }
                }
            }
        }
    val nFilled = filled + subFilled
    // At least subFilled bytes had to have been initialized.
    val nInit = subFilled
    run {
        tbuf.assumeInit(nInit)
        tbuf.setFilled(nFilled)
    }
    return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
}
