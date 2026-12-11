// port-lint: tests tests/h1_shutdown_while_buffered.rs
package io.github.kotlinmania.hyper.h1shutdownwhilebuffered

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.http.request.Request
import io.github.kotlinmania.http.response.Response
import io.github.kotlinmania.httpbodyutil.Full
import io.github.kotlinmania.hyper.body.incoming.Incoming
import io.github.kotlinmania.hyper.h1shutdownwhilebuffered.support.TokioIo
import io.github.kotlinmania.hyper.server.conn.http1.Builder
import io.github.kotlinmania.hyper.service.util.serviceFn
import io.github.kotlinmania.hyper.support.tokiort.new
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.mem.FieldSpec
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.rustlang.std.sync.nonpoison.mutex.Mutex
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncWrite
import io.github.kotlinmania.tokio.io.AsyncWriteExt
import io.github.kotlinmania.tokio.io.ReadBuf
import io.github.kotlinmania.tokio.net.TcpListener
import io.github.kotlinmania.tokio.net.TcpStream
import io.github.kotlinmania.tokio.spawn
import io.github.kotlinmania.tokio.time.sleep
import io.github.kotlinmania.tokio.time.timeout

public open class PendingStreamStatistics(
    public var bytesWritten: Int,
    public var totalAttempted: Int,
    public var shutdownCalledWithBuffered: Boolean,
    public var bufferedAtShutdown: Int,
) {
    override fun toString(): String = "PendingStreamStatistics(bytesWritten=$bytesWritten, totalAttempted=$totalAttempted, shutdownCalledWithBuffered=$shutdownCalledWithBuffered, bufferedAtShutdown=$bufferedAtShutdown)"

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<PendingStreamStatistics> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "PendingStreamStatistics",
                    fields = listOf(
                        FieldSpec("bytesWritten", 4L, 4L),
                        FieldSpec("totalAttempted", 4L, 4L),
                        FieldSpec("shutdownCalledWithBuffered", 1L, 1L),
                        FieldSpec("bufferedAtShutdown", 4L, 4L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    PendingStreamStatistics(
                        (PrimitiveLayouts.USIZE32).readNative(addr),
                        (PrimitiveLayouts.USIZE32).readNative(addr + 4L),
                        (PrimitiveLayouts.BOOL).readNative(addr + 8L),
                        (PrimitiveLayouts.USIZE32).readNative(addr + 12L),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.USIZE32).writeNative(addr, value.bytesWritten)
                    (PrimitiveLayouts.USIZE32).writeNative(addr + 4L, value.totalAttempted)
                    (PrimitiveLayouts.BOOL).writeNative(addr + 8L, value.shutdownCalledWithBuffered)
                    (PrimitiveLayouts.USIZE32).writeNative(addr + 12L, value.bufferedAtShutdown)
                },
            )

        public fun typeLayout(): StructTypeLayout<PendingStreamStatistics> = TYPE_LAYOUT

        public fun default(): PendingStreamStatistics = PendingStreamStatistics(0, 0, false, 0)
    }
}

// Simple struct that simply does one write and then pends perpetually
public open class PendingStream internal constructor(
    public var inner: TcpStream,
    // Keep track of how many times we entered pollWrite so as to be able to write only the first
    // time out
    public var writeCount: Int,
    // Only write this chunk size out of full buffer
    public var writeChunkSize: Int,
    statsCtorArg: Mutex<PendingStreamStatistics>,
) : AsyncRead,
    AsyncWrite {
    public var stats: Mutex<PendingStreamStatistics> = statsCtorArg
        internal set

    public open fun pollRead(cx: Context, buf: ReadBuf): Poll<Result<Unit, Error>> = Pin.new(this.inner).pollRead(cx, buf)

    public open fun pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>> {
        this.writeCount += 1
        val stats = this.stats.lock()
        (stats).deref().totalAttempted += buf.size
        if (this.writeCount == 1) {
            // First write: partial only
            val partial = minOf(buf.size, this.writeChunkSize)
            drop(stats)
            val result = Pin.new(this.inner).pollWrite(cx, ((buf).subList(0, partial)))
            if (result is Poll.Ready && result.value is Result.Ok) {
                val n = result.value.okValue()
                (this.stats.lock()).deref().bytesWritten += n
            }
            return result
        }
        // Block all further writes to simulate pending buffer
        return Poll.Pending
    }

    public open fun pollShutdown(cx: Context): Poll<Result<Unit, Error>> {
        val stats = this.stats.lock()
        val buffered = (stats).deref().totalAttempted - (stats).deref().bytesWritten
        if (buffered > 0) {
            println("\n❌BUG: shutdown() called with $buffered bytes buffered")
            (stats).deref().shutdownCalledWithBuffered = true
            (stats).deref().bufferedAtShutdown = buffered
        }
        drop(stats)
        return Pin.new(this.inner).pollShutdown(cx)
    }

    public open fun pollFlush(cx: Context): Poll<Result<Unit, Error>> {
        val stats = this.stats.lock()
        val buffered = (stats).deref().totalAttempted - (stats).deref().bytesWritten
        if (buffered > 0) {
            return Poll.Pending
        }
        drop(stats)
        return Pin.new(this.inner).pollFlush(cx)
    }

    public companion object {
        public operator fun invoke(
            inner: TcpStream,
            writeCount: Int,
            writeChunkSize: Int,
            stats: Mutex<PendingStreamStatistics>,
        ): PendingStream = PendingStream(
            inner = inner,
            writeCount = writeCount,
            writeChunkSize = writeChunkSize,
            statsCtorArg = stats,
        )

        public fun new(inner: TcpStream, writeChunkSize: Int, stats: Mutex<PendingStreamStatistics>): PendingStream = PendingStream(inner = inner, stats = stats, writeChunkSize = writeChunkSize, writeCount = 0)
    }
}

public class H1ShutdownWhileBufferedTests {
    // Test doesn't necessarily check that the connections ended successfully but mainly that shutdown
    // wasn't called with data still remaining within hyper's internal buffer
    @kotlin.test.Test
    public fun testNoPrematureShutdownWhileBuffered() {
        val listener = TcpListener.bind("127.0.0.1:0").unwrap()
        val addr = listener.localAddr().unwrap()
        val stats = Mutex.new(PendingStreamStatistics.default())
        val statsClone = stats.clone()
        val server =
            spawn(run {
                val (stream, _) = listener.accept().unwrap()
                val pendingStream = PendingStream.new(stream, 212992, statsClone)
                val io = TokioIo.new(pendingStream)
                val service =
                    serviceFn({ req: Request<Incoming> -> run {
                        // Larger Full response than writeChunkSize
                        val body = Full.new(Bytes.from(Vec.fromElem(88u.toUByte(), 500000, PrimitiveLayouts.U8)))
                        Result.Ok<Any?, io.github.kotlinmania.hyper.error.Error>(Response.new(body))
                    } })
                Builder.new().serveConnection(io, service)
            })
        // Wait for server to be ready
        sleep(Duration.fromMillis(50uL))
        // Client sends request
        spawn(run {
            val stream1 = TcpStream.connect(addr).unwrap()
            stream1.writeAll("POST / HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n".encodeToByteArray()).unwrap()
            stream1.writeAll("A\r\nHello World\r\n".encodeToByteArray()).unwrap()
            stream1.writeAll("0\r\n\r\n".encodeToByteArray()).unwrap()
            stream1.flush().unwrap()
            // keep connection open
            sleep(Duration.fromSecs(2uL))
        })
        // Wait for completion
        val result = timeout(Duration.fromMillis(900uL), server)
        val stats1 = stats.lock().unwrap()
        check(!stats1.shutdownCalledWithBuffered) { "shutdown() called with ${stats1.bufferedAtShutdown} bytes still buffered (wrote ${stats1.bytesWritten} of ${stats1.totalAttempted} bytes)" }
        if (result is Result.Ok && result.okValue() is Result.Ok) {
            val okValueVal = result.okValue()
            val connResult = okValueVal.okValue()
            connResult.ok()
        }
    }
}
