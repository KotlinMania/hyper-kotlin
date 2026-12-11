// port-lint: tests tests/ready_on_poll_stream.rs
package io.github.kotlinmania.hyper.readyonpollstream

import io.github.kotlinmania.hyper.h1server.fixture.Client
import io.github.kotlinmania.hyper.readyonpollstream.mod.StreamReadHalf
import io.github.kotlinmania.hyper.readyonpollstream.mod.initTracing
import io.github.kotlinmania.hyper.rt.io.Read
import io.github.kotlinmania.hyper.rt.io.ReadBufCursor
import io.github.kotlinmania.hyper.rt.io.Write
import io.github.kotlinmania.hyper.support.TestConfig
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.alloc.io.error.new
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.tokio.sync.mpsc.UnboundedReceiver
import io.github.kotlinmania.tokio.sync.mpsc.UnboundedSender
import io.github.kotlinmania.tokio.sync.mpsc.unboundedChannel
import io.github.kotlinmania.tokio.time.Sleep
import io.github.kotlinmania.tokio.time.sleep
import io.github.kotlinmania.tracing.error

public fun ReadyOnPollStream.Companion.new(readRx: UnboundedReceiver<Vec<UByte, Global>>, writeTx: UnboundedSender<Vec<UByte, Global>>): ReadyOnPollStream = ReadyOnPollStream(readHalf = StreamReadHalf.new(readRx), writeTx = writeTx, pollSinceWrite = true, flushCount = 0, pendingWrite = null)

/**
 * Create a new server stream and client pair.
 * Returns a server stream (Read+Write) and a client (rx/tx channels).
 */
public fun ReadyOnPollStream.Companion.newPair(): Pair<ReadyOnPollStream, Client> {
    val (clientTx, serverRx) = unboundedChannel()
    val (serverTx, clientRx) = unboundedChannel()
    val server = ReadyOnPollStream.new(serverRx, serverTx)
    val client = Client(rx = clientRx, tx = clientTx)
    return Pair(server, client)
}

public fun ReadyOnPollStream.pollRead(cx: Context, buf: ReadBufCursor): Poll<Result<Unit, Error>> = this.asMut().project().readHalf.pollRead(cx, buf)

public val WRITE_DELAY: Duration = Duration.fromMillis(100uL)

public fun ReadyOnPollStream.pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>> {
    when (val matchVal = this.pendingWrite) {
        null -> {}
        else -> {
            val sleep = matchVal
            val sleep1 = sleep.asMut()
            ready(Future.poll(sleep1, cx))
        }
    }
    run {
        val thisRef = this.asMut().project()
        thisRef.pendingWrite.set(Box.pin(sleep(WRITE_DELAY)))
    }
    val sleep2 = this.pendingWrite ?: error("Sleep should have just been set")
    // poll the future so that we can woken
    val sleep3 = sleep2.asMut()
    Future.poll(sleep3, cx) ?: error("Sleep always be pending on first poll")
    val thisRef1 = this.project()
    val buf1 = Vec.from(((buf).subList(0, buf.size)), PrimitiveLayouts.U8)
    val len = buf1.len()
    // Send data through the channel - this should always be ready for unbounded channels
    return run {
        val matchVal1 = thisRef1.writeTx.send(buf1)
        when (matchVal1) { is Result.Ok<*, *> -> {
            Poll.Ready(Result.Ok(len))
        }; is Result.Err<*, *> -> {
            error("ReadyStream::poll_write failed - channel closed")
            Poll.Ready(Result.Err(Error.new(ErrorKind.BrokenPipe, "Write channel closed")))
        } }
    }
}

public fun ReadyOnPollStream.pollFlush(cx: Context): Poll<Result<Unit, Error>> {
    // We require two flushes to complete each chunk, simulating a success at the end of the old
    // poll loop. After all chunks are written, we always succeed on flush to allow for finish.
    val TOTAL_CHUNKS: Int = 16
    this.flushCount += 1
    if (this.pendingWrite == null) {
        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    }
    if (this.flushCount % 2 != 0 && this.flushCount < TOTAL_CHUNKS * 2) {
        when (val matchVal = this.pendingWrite) {
            null -> {
                return Poll.Pending
            }
            else -> {
                val sleep = matchVal
                val sleep1 = sleep.asMut()
                ready(Future.poll(sleep1, cx))
            }
        }
    }
    val thisRef = this.asMut().project()
    thisRef.pendingWrite.set(null)
    return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
}

public fun ReadyOnPollStream.pollShutdown(cx: Context): Poll<Result<Unit, Error>> = Poll.Ready(Result.Ok<Unit, Any?>(Unit))

public class ReadyOnPollStreamTests {
    @kotlin.test.Test
    public fun bodyTest() {
        initTracing()
        val (server, client) = ReadyOnPollStream.newPair()
        val config = TestConfig.withTimeout(WRITE_DELAY * 2)
        run(server, client, config)
    }
}
