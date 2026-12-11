// port-lint: tests tests/h1_flush_before_yield.rs
@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.hyper.h1flushbeforeyield

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.hyper.body.Body
import io.github.kotlinmania.hyper.body.Frame
import io.github.kotlinmania.hyper.ext.informational.Response
import io.github.kotlinmania.hyper.h1flushbeforeyield.support.TokioIo
import io.github.kotlinmania.hyper.server.Builder
import io.github.kotlinmania.hyper.service.util.serviceFn
import io.github.kotlinmania.hyper.support.tokiort.new
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.convert.Infallible
import io.github.kotlinmania.rustlang.core.mem.FieldSpec
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.tokio.io.AsyncReadExt
import io.github.kotlinmania.tokio.io.AsyncWriteExt
import io.github.kotlinmania.tokio.net.TcpListener
import io.github.kotlinmania.tokio.net.TcpStream
import io.github.kotlinmania.tokio.spawn
import io.github.kotlinmania.tokio.time.timeout

public typealias Data = Bytes

public typealias Error = Infallible

/**
 * Yields one data frame, then pends once, then ends the stream.
 *
 * The `Pending` deliberately arranges no wake-up: it stands in for a body
 * whose readiness changes between hyper's two write polls of the same
 * `pollLoop` iteration, which is what leaves the end of the message buffered
 * by the re-check write.
 */
public open class PendOnceThenEnd(
    public var polls: UByte,
) : Body {
    public open fun pollFrame(cx: Context): Poll<Result<Frame<Bytes>, Infallible>?> {
        this.polls += 1u.toUByte()
        return when (this.polls) {
            1u.toUByte() -> Poll.Ready(Result.Ok(Frame.Data(Bytes.fromStatic("hello".encodeToByteArray().map { it.toUByte() }))))
            2u.toUByte() -> Poll.Pending
            else -> Poll.Ready(null)
        }
    }

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<PendOnceThenEnd> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "PendOnceThenEnd",
                    fields = listOf(
                        FieldSpec("polls", 1L, 1L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    PendOnceThenEnd(
                        (PrimitiveLayouts.U8).readNative(addr),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.U8).writeNative(addr, value.polls)
                },
            )

        public fun typeLayout(): StructTypeLayout<PendOnceThenEnd> = TYPE_LAYOUT

        public fun default(): PendOnceThenEnd = PendOnceThenEnd(0u)
    }
}

public class H1FlushBeforeYieldTests {
    @kotlin.test.Test
    public fun h1ServerFlushesEndOfBodyBufferedByWriteRecheck() {
        val listener = TcpListener.bind("127.0.0.1:0").unwrap()
        val addr = listener.localAddr().unwrap()
        spawn(run {
            val (socket, _) = listener.accept().unwrap()
            val service = serviceFn({ req -> Result.Ok<Any?, Infallible>(Response.new(PendOnceThenEnd.default())) })
            Builder.new().serveConnection(TokioIo.new(socket), service)
        })
        val client = TcpStream.connect(addr).unwrap()
        client.writeAll("GET / HTTP/1.1\r\nHost: localhost\r\n\r\n".encodeToByteArray()).unwrap()
        // The whole response must arrive, terminating chunk included. Before the
        // fix the body's chunk arrives but `0\r\n\r\n` never does, so this read
        // waits forever.
        val received = Vec.new<UByte>(PrimitiveLayouts.U8)
        val read =
            timeout(Duration.fromSecs(5uL), run {
                val buf1 = UByteArray(256) { 0u.toUByte() }
                while (true) {
                    val n1 = client.read(buf1).unwrap()
                    if (n1 == 0) {
                        break
                    }
                    received.extendFromSlice(((buf1).sliceArray(0 until n1)))
                    if (received.endsWith("\r\n0\r\n\r\n".encodeToByteArray())) {
                        break
                    }
                }
            })
        check(read.isOk()) { "response never completed; got ${RustAllocString.fromUtf8Lossy(received.asSlice())}" }
        val received1 = RustAllocString.fromUtf8Lossy(received.asSlice())
        check(received1.endsWith("\r\n0\r\n\r\n")) { "missing terminating chunk; got $received1" }
        check(received1.contains("hello")) { "missing body content; got $received1" }
    }
}
