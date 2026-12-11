// port-lint: tests tests/ready_on_poll_stream.rs
package io.github.kotlinmania.hyper.tests.readyonpollstream

import io.github.kotlinmania.futuresutil.stream.Iter
import io.github.kotlinmania.httpbodyutil.StreamBody
import io.github.kotlinmania.hyper.Response
import io.github.kotlinmania.hyper.StatusCode
import io.github.kotlinmania.hyper.body.Bytes
import io.github.kotlinmania.hyper.body.Frame
import io.github.kotlinmania.hyper.error.Error
import io.github.kotlinmania.hyper.rt.io.Read
import io.github.kotlinmania.hyper.rt.io.ReadBufCursor
import io.github.kotlinmania.hyper.rt.io.Write
import io.github.kotlinmania.hyper.server.conn.http1.Builder
import io.github.kotlinmania.hyper.service.util.serviceFn
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.alloc.io.error.new
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.convert.Infallible
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.ops.range.Bound
import io.github.kotlinmania.rustlang.core.ops.range.RangeBounds
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.rustlang.std.sync.once.Once
import io.github.kotlinmania.rustlang.std.task.Ready
import io.github.kotlinmania.tokio.spawn
import io.github.kotlinmania.tokio.sync.mpsc.UnboundedReceiver
import io.github.kotlinmania.tokio.sync.mpsc.UnboundedSender
import io.github.kotlinmania.tokio.sync.mpsc.error.TryRecvError
import io.github.kotlinmania.tokio.sync.mpsc.unboundedChannel
import io.github.kotlinmania.tokio.time.Sleep
import io.github.kotlinmania.tokio.time.sleep
import io.github.kotlinmania.tracing.Level
import io.github.kotlinmania.tracing.error
import io.github.kotlinmania.tracing.info
import io.github.kotlinmania.tracingsubscriber.fmt

public fun StreamReadHalf.Companion.new(readRx: UnboundedReceiver<Vec<UByte, Global>>): StreamReadHalf {
    return StreamReadHalf(readRx = readRx, readBuffer = Vec.new())
}

public fun StreamReadHalf.pollRead(cx: Context, buf: ReadBufCursor): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> {
    var thisRef = this.asMut().project()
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

public fun initTracing() {
    val INIT: Once = Once.new()
    INIT.callOnce({
        fmt().withMaxLevel(Level.INFO).withTarget(true).withThreadIds(true).withThreadNames(true).init()
    })
}

public open class TestConfig(
    public var totalChunks: Int,
    public var chunkSize: Int,
    public var chunkTimeout: Duration,
) {
    public companion object {
        public fun withTimeout(chunkTimeout: Duration): TestConfig {
            return TestConfig(totalChunks = 16, chunkSize = 64 * 1024, chunkTimeout = chunkTimeout)
        }
    }
}

public open class Client internal constructor(rxCtorArg: UnboundedReceiver<Vec<UByte, Global>>, txCtorArg: UnboundedSender<Vec<UByte, Global>>) {
    public var rx: UnboundedReceiver<Vec<UByte, Global>> = rxCtorArg
        internal set

    public var tx: UnboundedSender<Vec<UByte, Global>> = txCtorArg
        internal set

    public companion object {
        public operator fun invoke(
            rx: UnboundedReceiver<Vec<UByte, Global>>,
            tx: UnboundedSender<Vec<UByte, Global>>,
        ): Client = Client(
            rxCtorArg = rx,
            txCtorArg = tx,
        )
    }
}

public fun <S> run(server: S, client: Client, config: TestConfig) where S : Read<S>, S : Write<S> {
    var httpBuilder = Builder.new()
    httpBuilder.maxBufSize(config.chunkSize)
    val totalChunks = config.totalChunks
    val chunkSize = config.chunkSize
    val service = serviceFn({
        val totalChunks1 = totalChunks
        val chunkSize1 = chunkSize
        run {
            info("Creating payload of {} chunks of {} KiB each ({} MiB total)...", totalChunks1, chunkSize1 / 1024, totalChunks1 * chunkSize1 / (1024 * 1024))
            val bytes = Bytes.from(Vec.fromElem(0u.toUByte(), chunkSize1, PrimitiveLayouts.U8))
            val data = Vec.fromElem(bytes.clone(), totalChunks1)
            val stream = Iter(ArrayDeque((ArrayDeque(data.asSlice())).map({ b -> Result.Ok<Any?, Infallible>(Frame.Data(b)) })))
            val body = StreamBody.new(stream)
            info("Server: Sending data response...")
            Result.Ok<Any?, Error>(Response.builder().status(StatusCode.OK).header("content-type", "application/octet-stream").header("content-length", (totalChunks1 * chunkSize1).toString()).body(body).unwrap())
        }
    })
    val serverTask = spawn(run {
        val conn = httpBuilder.serveConnection(Box.pin(server), service)
        val connResult = conn
        if (connResult is Result.Err) {
            val e = connResult.errValue()
            error("Server connection error: {}", e)
        }
        connResult
    })
    val getRequest = "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    client
        .tx.send(Vec.from((getRequest.encodeToByteArray().map { it.toUByte() }))).mapErr({ e1 ->
            io.github.kotlinmania.rustlang.core.io.error.Error.new(ErrorKind.Other, RustAllocString.from("Failed to send request: $e1"))
        })
        .unwrap()
    info("Client is reading response...")
    var bytesReceived = 0
    val allData = Vec.new()
    while (true) {
        run {
            val matchVal = timeout(config.chunkTimeout, client.rx.recv())
            when {
                matchVal is Result.Ok && matchVal.okValue() != null -> {
                    val okValueVal = matchVal.okValue()!!
                    val chunk = okValueVal
                    bytesReceived += chunk.len()
                    allData.extendFromSlice(chunk)
                }
                matchVal is Result.Ok && matchVal.okValue() == null -> {
                    break
                }
                matchVal is Result.Err -> {
                    error("Chunk timeout: chunk took longer than ${config.chunkTimeout}")
                }
                else -> error("unreachable")
            }
        }
    }
    // Clean up
    val result = serverTask.unwrap()
    result.unwrap()
    // Parse HTTP response to find body start
    // HTTP response format: "HTTP/1.1 200 OK\r\n...headers...\r\n\r\n<body>"
    val bodyStart = ((allData.windows(4).indexOfFirst({ w -> w.contentEquals("\r\n\r\n".encodeToByteArray()) }).takeIf { it >= 0 })?.let({ pos -> pos + 4 }) ?: 0)
    val bodyBytes = bytesReceived - bodyStart
    check(bodyBytes == config.totalChunks * config.chunkSize)
    info(bytesReceived, bodyBytes, "Client done receiving bytes")
}

public fun ReadyOnPollStream.Companion.new(readRx: UnboundedReceiver<Vec<UByte, Global>>, writeTx: UnboundedSender<Vec<UByte, Global>>): ReadyOnPollStream {
    return ReadyOnPollStream(readHalf = StreamReadHalf.new(readRx), writeTx = writeTx, pollSinceWrite = true, flushCount = 0, pendingWrite = null)
}

/**
 * Create a new server stream and client pair.
 * Returns a server stream (Read+Write) and a client (rx/tx channels).
 */
public fun ReadyOnPollStream.Companion.newPair(): Pair<ReadyOnPollStream, Client> {
    val (clientTx, serverRx) = unboundedChannel()
    val (serverTx, clientRx) = unboundedChannel()
    val server = ReadyOnPollStream.new(serverRx, serverTx)
    val client = fixture.Client(rx = clientRx, tx = clientTx)
    return Pair(server, client)
}

public fun ReadyOnPollStream.pollRead(cx: Context, buf: ReadBufCursor): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> {
    return this.asMut().project().readHalf.pollRead(cx, buf)
}

public val WRITE_DELAY: Duration = Duration.fromMillis(100uL)

public fun ReadyOnPollStream.pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, io.github.kotlinmania.rustlang.core.io.error.Error>> {
    when (val matchVal = this.pendingWrite.asMut()) {
        null -> {}
        else -> {
            val sleep = matchVal
            val sleep1 = sleep.asMut()
            ready(Future.poll(sleep1, cx))
        }
    }
    run {
        var thisRef = this.asMut().project()
        thisRef.pendingWrite.set(Box.pin(sleep(WRITE_DELAY)))
    }
    val sleep2 = this.pendingWrite.asMut() ?: error("Sleep should have just been set")
    // poll the future so that we can woken
    val sleep3 = sleep2.asMut()
    val localVal = Future.poll(sleep3, cx) ?: error("Sleep always be pending on first poll")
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
            Poll.Ready(Result.Err(io.github.kotlinmania.rustlang.core.io.error.Error.new(ErrorKind.BrokenPipe, "Write channel closed")))
        } }
    }
}

public fun ReadyOnPollStream.pollFlush(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> {
    // We require two flushes to complete each chunk, simulating a success at the end of the old
    // poll loop. After all chunks are written, we always succeed on flush to allow for finish.
    val TOTAL_CHUNKS: Int = 16
    this.flushCount += 1
    if (this.pendingWrite == null) {
        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    }
    if (this.flushCount % 2 != 0 && this.flushCount < TOTAL_CHUNKS * 2) {
        when (val matchVal = this.pendingWrite.asMut()) {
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
    var thisRef = this.asMut().project()
    thisRef.pendingWrite.set(null)
    return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
}

public fun ReadyOnPollStream.pollShutdown(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> {
    return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
}

public class ReadyOnPollStreamTests {
    @kotlin.test.Test
    public fun bodyTest() {
        initTracing()
        val (server, client) = ReadyOnPollStream.newPair()
        val config = fixture.TestConfig.withTimeout(WRITE_DELAY * 2)
        fixture.run(server, client, config)
    }
}
