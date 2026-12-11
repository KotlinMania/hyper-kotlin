// port-lint: tests tests/h1_server/fixture.rs
package io.github.kotlinmania.hyper.h1server.fixture

import io.github.kotlinmania.futuresutil.stream.Iter
import io.github.kotlinmania.httpbodyutil.StreamBody
import io.github.kotlinmania.hyper.StatusCode
import io.github.kotlinmania.hyper.body.Bytes
import io.github.kotlinmania.hyper.body.Frame
import io.github.kotlinmania.hyper.error.Error
import io.github.kotlinmania.hyper.ext.informational.Response
import io.github.kotlinmania.hyper.rt.io.Read
import io.github.kotlinmania.hyper.rt.io.Write
import io.github.kotlinmania.hyper.server.Builder
import io.github.kotlinmania.hyper.service.util.serviceFn
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.alloc.io.error.new
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.convert.Infallible
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.tokio.spawn
import io.github.kotlinmania.tokio.sync.mpsc.UnboundedReceiver
import io.github.kotlinmania.tokio.sync.mpsc.UnboundedSender
import io.github.kotlinmania.tokio.time.timeout
import io.github.kotlinmania.tracing.error
import io.github.kotlinmania.tracing.info

public open class TestConfig(
    public var totalChunks: Int,
    public var chunkSize: Int,
    public var chunkTimeout: Duration,
) {
    public companion object {
        public fun withTimeout(chunkTimeout: Duration): TestConfig = TestConfig(totalChunks = 16, chunkSize = 64 * 1024, chunkTimeout = chunkTimeout)
    }
}

public open class Client internal constructor(
    rxCtorArg: UnboundedReceiver<Vec<UByte, Global>>,
    txCtorArg: UnboundedSender<Vec<UByte, Global>>,
) {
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
    val httpBuilder = Builder.new()
    httpBuilder.maxBufSize(config.chunkSize)
    val totalChunks = config.totalChunks
    val chunkSize = config.chunkSize
    val service =
        serviceFn({
            val totalChunks1 = totalChunks
            val chunkSize1 = chunkSize
            run {
                info("Creating payload of {} chunks of {} KiB each ({} MiB total)...", totalChunks1, chunkSize1 / 1024, totalChunks1 * chunkSize1 / (1024 * 1024))
                val bytes = Bytes.from(Vec.fromElem(0u.toUByte(), chunkSize1, PrimitiveLayouts.U8))
                val data = Vec.fromElem(bytes.clone(), totalChunks1)
                val stream = Iter(ArrayDeque((ArrayDeque(data.asSlice())).map({ b -> Result.Ok<Any?, Infallible>(Frame.Data(b)) })))
                val body = StreamBody.new(stream)
                info("Server: Sending data response...")
                Result.Ok<Any?, Error>(Response
                    .builder()
                    .status(StatusCode.OK)
                    .header("content-type", "application/octet-stream")
                    .header("content-length", (totalChunks1 * chunkSize1).toString())
                    .body(body)
                    .unwrap())
            }
        })
    val serverTask =
        spawn(run {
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
    val bodyStart =
        (((allData
            .windows(4)).indexOfFirst({ w -> w.contentEquals("\r\n\r\n".encodeToByteArray()) }).takeIf { it >= 0 })?.let({ pos -> pos + 4 }) ?: 0)
    val bodyBytes = bytesReceived - bodyStart
    check(bodyBytes == config.totalChunks * config.chunkSize)
    info(bytesReceived, bodyBytes, "Client done receiving bytes")
}
