// port-lint: tests common/io/compat.rs
package io.github.kotlinmania.hyper.common.io.compat

import io.github.kotlinmania.hyper.rt.io.ReadBufCursor
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.ioslice.IoSlice
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncWrite
import io.github.kotlinmania.tokio.io.ReadBuf

public fun <T> Compat<T>.pollRead(cx: Context, buf: ReadBufCursor): Poll<Result<Unit, Error>> where T : AsyncRead {
    val n =
        run {
            val tbuf = ReadBuf.uninit(buf.asMut())
            run {
                val matchVal = AsyncRead.pollRead(this.p(), cx, tbuf)
                when {
                    matchVal is Poll.Ready && matchVal.value is Result.Ok -> tbuf.filled().size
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

public fun <T> Compat<T>.pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>> where T : AsyncWrite = AsyncWrite.pollWrite(this.p(), cx, buf)

public fun <T> Compat<T>.pollFlush(cx: Context): Poll<Result<Unit, Error>> where T : AsyncWrite = AsyncWrite.pollFlush(this.p(), cx)

public fun <T> Compat<T>.pollShutdown(cx: Context): Poll<Result<Unit, Error>> where T : AsyncWrite = AsyncWrite.pollShutdown(this.p(), cx)

public fun <T> Compat<T>.isWriteVectored(): Boolean where T : AsyncWrite = this.value.isWriteVectored()

public fun <T> Compat<T>.pollWriteVectored(cx: Context, bufs: List<IoSlice>): Poll<Result<Int, Error>> where T : AsyncWrite = AsyncWrite.pollWriteVectored(this.p(), cx, bufs)
