// port-lint: tests tests/unbuffered_stream.rs
package io.github.kotlinmania.hyper.unbufferedstream

import io.github.kotlinmania.hyper.h1server.fixture.Client
import io.github.kotlinmania.hyper.rt.io.Read
import io.github.kotlinmania.hyper.rt.io.ReadBufCursor
import io.github.kotlinmania.hyper.rt.io.Write
import io.github.kotlinmania.hyper.support.TestConfig
import io.github.kotlinmania.hyper.unbufferedstream.mod.StreamReadHalf
import io.github.kotlinmania.hyper.unbufferedstream.mod.initTracing
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.alloc.io.error.new
import io.github.kotlinmania.rustlang.alloc.io.error.other
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.tokio.sync.mpsc.UnboundedReceiver
import io.github.kotlinmania.tokio.sync.mpsc.UnboundedSender
import io.github.kotlinmania.tokio.sync.mpsc.unboundedChannel
import io.github.kotlinmania.tokio.time.Sleep
import io.github.kotlinmania.tokio.time.sleep
import io.github.kotlinmania.tracing.error

public fun UnbufferedStream.Companion.new(readRx: UnboundedReceiver<Vec<UByte, Global>>, writeTx: UnboundedSender<Vec<UByte, Global>>): UnbufferedStream = UnbufferedStream(readHalf = StreamReadHalf.new(readRx), writeTx = writeTx, pendingWrite = null, pollCnt = 0)

/**
 * Create a new server stream and client pair.
 * Returns a server stream (Read+Write) and a client (rx/tx channels).
 */
public fun UnbufferedStream.Companion.newPair(): Pair<UnbufferedStream, Client> {
    val (clientTx, serverRx) = unboundedChannel()
    val (serverTx, clientRx) = unboundedChannel()
    val server = UnbufferedStream.new(serverRx, serverTx)
    val client = Client(rx = clientRx, tx = clientTx)
    return Pair(server, client)
}

public val WRITE_DELAY: Duration = Duration.fromMillis(100uL)

public fun UnbufferedStream.pollRead(cx: Context, buf: ReadBufCursor): Poll<Result<Unit, Error>> {
    val response = this.asMut().project().readHalf.pollRead(cx, buf)
    return response
}

public fun UnbufferedStream.pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>> {
    this.pollCnt += 1
    val pollCnt = this.pollCnt
    when (val matchVal = this.pendingWrite) {
        null -> {}
        else -> {
            val sleep = matchVal
            val sleep1 = sleep.asMut()
            if (pollCnt > 4) {
                return Poll.Ready(Result.Err(Error.other("We are being hot polled!")))
            }
            ready(Future.poll(sleep1, cx))
            val thisRef = this.asMut().project()
            thisRef.pendingWrite.set(null)
            thisRef.pollCnt = 0
        }
    }
    val len = buf.size
    run {
        val thisRef1 = this.asMut().project()
        val buf1 = Vec.from(((buf).subList(0, buf.size)), PrimitiveLayouts.U8)
        // Send data through the channel - this should always be ready for unbounded channels
        val unused = when (val tryResult = thisRef1.writeTx.send(buf1)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> run {
            error("UnbufferedStream::poll_write failed - channel closed")
            return Poll.Ready(Result.Err(Error.new(ErrorKind.BrokenPipe, "Write channel closed")))
        } }
        thisRef1.pendingWrite.set(Box.pin(sleep(WRITE_DELAY)))
    }
    val sleep2 = this.pendingWrite ?: error("Sleep should have just been set")
    val sleep3 = sleep2.asMut()
    Future.poll(sleep3, cx) ?: error("Sleep always be pending on first poll")
    return Poll.Ready(Result.Ok(len))
}

public fun UnbufferedStream.pollFlush(cx: Context): Poll<Result<Unit, Error>> = Poll.Ready(Result.Ok<Unit, Any?>(Unit))

public fun UnbufferedStream.pollShutdown(cx: Context): Poll<Result<Unit, Error>> = Poll.Ready(Result.Ok<Unit, Any?>(Unit))

public class UnbufferedStreamTests {
    @kotlin.test.Test
    public fun bodyTest() {
        initTracing()
        val (server, client) = UnbufferedStream.newPair()
        val config = TestConfig.withTimeout(WRITE_DELAY * 2)
        run(server, client, config)
    }
}
