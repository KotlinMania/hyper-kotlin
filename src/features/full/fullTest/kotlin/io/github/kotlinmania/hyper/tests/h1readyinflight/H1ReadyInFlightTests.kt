// port-lint: tests tests/h1_ready_in_flight.rs
package io.github.kotlinmania.hyper.tests.h1readyinflight

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.futuresutil.future.PollFn
import io.github.kotlinmania.httpbodyutil.Empty
import io.github.kotlinmania.hyper.Request
import io.github.kotlinmania.hyper.client.conn.http1
import io.github.kotlinmania.hyper.client.conn.http1.Connection
import io.github.kotlinmania.hyper.client.conn.http1.handshake
import io.github.kotlinmania.hyper.rt.io.Read
import io.github.kotlinmania.hyper.rt.io.ReadBufCursor
import io.github.kotlinmania.hyper.rt.io.Write
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.tokio.task.coop.pollProceed
import io.github.kotlinmania.tokio.task.yieldNow

/**
 * Accepts every write and never answers, so a sent request stays in flight.
 */
public open class SilentIo : Read<SilentIo>, Write<SilentIo> {
    public override fun byRef(): SilentIo = this

    public override fun pollRead(arg0: Context, arg1: ReadBufCursor): Poll<Result<Unit, Error>> {
        return Poll.Pending
    }

    public override fun pollWrite(arg0: Context, buf: List<UByte>): Poll<Result<Int, Error>> {
        return Poll.Ready(Result.Ok(buf.size))
    }

    public override fun pollFlush(arg0: Context): Poll<Result<Unit, Error>> {
        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    }

    public override fun pollShutdown(arg0: Context): Poll<Result<Unit, Error>> {
        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    }

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<SilentIo> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "SilentIo",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    SilentIo()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<SilentIo> = TYPE_LAYOUT
    }
}

/**
 * Runs the connection task once; it never finishes, as the peer never answers.
 */
internal fun pollConn(conn: Connection<SilentIo, Empty<Bytes>>, cx: Context): Poll<Unit> {
    check(Pin.new(conn).poll(cx).isPending())
    return Poll.Ready(Unit)
}

public class H1ReadyInFlightTests {
    @kotlin.test.Test
    public fun h1ConnectionIsNotReadyWhileARequestIsInFlight() {
        var (sender, conn) = handshake(SilentIo()).unwrap()
        // Idle, the connection finds its queue empty and signals it is ready.
        PollFn({ cx -> pollConn(conn, cx) })
        check(sender.isReady())
        // Kept alive: dropping the response future cancels the request.
        val response = sender.sendRequest(Request.new(Empty.new()))
        check(!sender.isReady())
        // With the coop budget exhausted, polling the queue yields `Pending` even
        // though a request is buffered
        // Readiness must not be re-signaled here
        PollFn({ cx ->
            while (true) {
                val matchVal = pollProceed(cx)
                if (matchVal !is Poll.Ready) break
                val (restore) = matchVal
                restore.madeProgress()
            }
            pollConn(conn, cx)
            check(sender.pollReady(cx).isPending()) { "dispatcher should not report ready while a request is still buffered" }
            check(!sender.isReady())
            Poll.Ready(Unit)
        })
        yieldNow()
        // With a fresh budget it takes and writes the request, which then waits
        // for a response that never comes.
        PollFn({ cx -> pollConn(conn, cx) })
        check(!sender.isReady()) { "connection reports ready with a request in flight" }
    }
}
