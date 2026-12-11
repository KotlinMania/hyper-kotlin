package io.github.kotlinmania.hyper.readyonpollstream.h1server

import io.github.kotlinmania.hyper.rt.io.ReadBufCursor
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.ops.range.Bound
import io.github.kotlinmania.rustlang.core.ops.range.RangeBounds
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.std.sync.once.Once
import io.github.kotlinmania.tokio.sync.mpsc.UnboundedReceiver
import io.github.kotlinmania.tokio.sync.mpsc.error.TryRecvError
import io.github.kotlinmania.tracing.Level
import io.github.kotlinmania.tracingsubscriber.fmt

public fun initTracing() {
    val INIT: Once = Once.new()
    INIT.callOnce({
        fmt()
            .withMaxLevel(Level.INFO)
            .withTarget(true)
            .withThreadIds(true)
            .withThreadNames(true)
            .init()
    })
}

public fun StreamReadHalf.Companion.new(readRx: UnboundedReceiver<Vec<UByte, Global>>): StreamReadHalf = StreamReadHalf(readRx = readRx, readBuffer = Vec.new<UByte>(PrimitiveLayouts.U8))

public fun StreamReadHalf.pollRead(cx: Context, buf: ReadBufCursor): Poll<Result<Unit, Error>> {
    val thisRef = this.asMut().project()
    // First, try to satisfy the read request from the internal buffer
    if (!thisRef.readBuffer.isEmpty()) {
        val toRead = minOf(thisRef.readBuffer.len(), buf.remaining())
        // Copy data from internal buffer to the read buffer
        buf.putSlice(thisRef.readBuffer[0 until toRead])
        // Remove the consumed data from the internal buffer
        thisRef.readBuffer.drain(run { val rEnd: Int = toRead; object : RangeBounds<Int> { override fun startBound(): Bound<Int> = Bound.Unbounded(); override fun endBound(): Bound<Int> = Bound.Excluded(rEnd) } })
        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    }
    // If internal buffer is empty, try to get data from the channel
    return run {
        val matchVal = thisRef.readRx.asMut().getMut().tryRecv()
        when {
            matchVal is Result.Ok -> {
                val data = matchVal.okValue()
                // Copy as much data as we can fit in the buffer
                val toRead1 = minOf(data.len(), buf.remaining())
                buf.putSlice(data[0 until toRead1])
                // Store any remaining data in the internal buffer for next time
                if (toRead1 < data.len()) {
                    val remaining = data[toRead1 until data.size]
                    thisRef.readBuffer.extendFromSlice(remaining)
                }
                Poll.Ready(Result.Ok<Unit, Any?>(Unit))
            }
            matchVal is Result.Err && matchVal.errValue() == TryRecvError.Empty -> {
                when (val matchVal1 = ready(thisRef.readRx.pollRecv(cx))) {
                    null -> Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                    else -> {
                        val data1 = matchVal1
                        // Copy as much data as we can fit in the buffer
                        val toRead2 = minOf(data1.len(), buf.remaining())
                        buf.putSlice(data1[0 until toRead2])
                        // Store any remaining data in the internal buffer for next time
                        if (toRead2 < data1.len()) {
                            val remaining1 = data1[toRead2 until data1.size]
                            thisRef.readBuffer.extendFromSlice(remaining1)
                        }
                        Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                    }
                }
            }
            matchVal is Result.Err && matchVal.errValue() == TryRecvError.Disconnected -> {
                // Channel closed, return EOF
                Poll.Ready(Result.Ok<Unit, Any?>(Unit))
            }
            else -> error("unreachable")
        }
    }
}
