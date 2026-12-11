// port-lint: tests proto/h1/dispatch.rs
package io.github.kotlinmania.hyper.proto.h1.dispatch

import io.github.kotlinmania.futuresutil.future.pollFn
import io.github.kotlinmania.http.request.Request
import io.github.kotlinmania.http.request.builder
import io.github.kotlinmania.hyper.DecodedLength
import io.github.kotlinmania.hyper.client.dispatch.channel
import io.github.kotlinmania.hyper.common.io.Compat
import io.github.kotlinmania.hyper.common.task.nowOrNever
import io.github.kotlinmania.hyper.proto.Dispatched
import io.github.kotlinmania.hyper.proto.h1.conn.Conn
import io.github.kotlinmania.prettyenvlogger.tryInit
import io.github.kotlinmania.rustlang.alloc.io.error.new
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.cell.Cell
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.ReadBuf
import io.github.kotlinmania.tokio.io.join
import io.github.kotlinmania.tokio.sync.mpsc.unboundedChannel
import io.github.kotlinmania.tokio.task.yieldNow
import io.github.kotlinmania.tokio.time.timeout
import io.github.kotlinmania.tokiotest.io.Builder
import io.github.kotlinmania.tokiotest.macros.assertReady
import io.github.kotlinmania.tokiotest.macros.assertReadyOk
import io.github.kotlinmania.tokiotest.task.spawn
import io.github.kotlinmania.hyper.body.incoming.Incoming as IncomingBody

internal fun clientCloseDrainsPendingRequests(reset: Boolean, shouldShutdown: Boolean) {
    ClientCloseDrainsPendingRequestsScope.run(reset, shouldShutdown)
}

public class DispatchInlineTests {
    @kotlin.test.Test
    public fun clientCloseDrainsPendingRequestsOnReset() {
        clientCloseDrainsPendingRequests(true, true)
    }

    @kotlin.test.Test
    public fun clientCloseDrainsPendingRequestsOnEof() {
        clientCloseDrainsPendingRequests(false, true)
    }

    @kotlin.test.Test
    public fun clientCloseDrainsPendingRequestsWithoutShutdown() {
        clientCloseDrainsPendingRequests(false, false)
    }

    @kotlin.test.Test
    public fun clientReadBytesBeforeWritingRequest() {
        tryInit()
        spawn(Unit).enter({ cx, _ ->
            var (io, handle) = Builder.new().buildWithHandle()
            // Block at 0 for now, but we will release this response before
            // the request is ready to write later...
            var (tx, rx) = channel()
            val conn = Conn.new(Compat.new(io))
            var dispatcher = Dispatcher.new(Client.new(rx), conn)
            // First poll is needed to allow tx to send...
            check(Pin.new(dispatcher).poll(cx).isPending())
            // Unblock our IO, which has a response before we've sent request!
            //
            handle.read("HTTP/1.1 200 OK\r\n\r\n".encodeToByteArray())
            var resRx = tx.trySend(Request.new(IncomingBody.empty())).unwrap()
            assertReadyOk(Pin.new(dispatcher).poll(cx))
            val err = assertReadyOk(Pin.new(resRx).poll(cx)).expectErr("callback should send error")
            run {
                val matchVal = Pair(err.error.isCanceled(), err.message.asRef())
                when {
                    matchVal.first == true && matchVal.second != null -> Unit
                    else -> error("expected Canceled, got $err")
                }
            }
        })
    }

    @kotlin.test.Test
    public fun clientFlushingIsNotReadyForNextRequest() {
        tryInit()
        val (io, handle) =
            Builder
                .new()
                .write("POST / HTTP/1.1\r\ncontent-length: 4\r\n\r\n".encodeToByteArray())
                .read("HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n".encodeToByteArray())
                .wait(Duration.fromSecs(2uL))
                .buildWithHandle()
        var (tx, rx) = channel()
        val conn = Conn.new(Compat.new(io))
        conn.setWriteStrategyQueue()
        val dispatcher = Dispatcher.new(Client.new(rx), conn)
        io.github.kotlinmania.tokio.spawn(dispatcher)
        val body1 = run {
            var (tx1, body) = IncomingBody.newChannel(DecodedLength.new(4), false)
            tx1.trySendData("reee").unwrap()
            body
        }
        val req =
            Request
                .builder()
                .method("POST")
                .body(body1)
                .unwrap()
        val res = tx.trySend(req).unwrap().expect("response")
        drop(res)
        check(!tx.isReady())
    }

    @kotlin.test.Test
    public fun clientBodyShorterThanContentLengthErrors() {
        tryInit()
        val (io, handle) =
            Builder
                .new()
                .write("POST / HTTP/1.1\r\ncontent-length: 10\r\n\r\nhello".encodeToByteArray())
                .wait(Duration.fromSecs(2uL))
                .buildWithHandle()
        var (tx, rx) = channel()
        val conn = Conn.new(Compat.new(io))
        val dispatcher = Dispatcher.new(Client.new(rx), conn)
        io.github.kotlinmania.tokio.spawn(dispatcher)
        // The body ends with its only chunk, so it takes the writeBodyAndEnd path.
        val body1 = run {
            var (tx1, body) = IncomingBody.newChannel(DecodedLength.new(5), false)
            tx1.trySendData("hello").unwrap()
            body
        }
        val req =
            Request
                .builder()
                .method("POST")
                .header("content-length", "10")
                .body(body1)
                .unwrap()
        val err = timeout(Duration.fromSecs(1uL), tx.trySend(req).unwrap()).expect("request should not hang").expect("callback dropped").expectErr("short body should error")
        check(err.error().isBodyWriteAborted()) { "${err.error()}" }
    }

    @kotlin.test.Test
    public fun bodyEmptyChunksIgnored() {
        tryInit()
        val io = Builder.new().wait(Duration.fromSecs(5uL)).build()
        var (tx, rx) = channel()
        val conn = Conn.new(Compat.new(io))
        val dispatcher = spawn(Dispatcher.new(Client.new(rx), conn))
        // First poll is needed to allow tx to send...
        check(dispatcher.poll().isPending())
        val body1 = run {
            var (tx1, body) = IncomingBody.channel()
            tx1.trySendData("").unwrap()
            body
        }
        tx.trySend(Request.new(body1)).unwrap()
        // Ensure conn.writeBody wasn't called with the empty chunk.
        // If it is, it will trigger an assertion.
        check(dispatcher.poll().isPending())
    }
}

private object ClientCloseDrainsPendingRequestsScope {
    public sealed class ReadState {
        public data object Pending : ReadState()
        public data object Response : ReadState()
        public data object Close : ReadState()
        public data object Done : ReadState()

        private fun kmDiscriminant(): Int =
            when (this) {
                Pending -> 0
                Response -> 1
                Close -> 2
                Done -> 3
            }

        public fun toByte(): Byte = kmDiscriminant().toByte()

        public fun toUByte(): UByte = kmDiscriminant().toUByte()

        public fun toShort(): Short = kmDiscriminant().toShort()

        public fun toUShort(): UShort = kmDiscriminant().toUShort()

        public fun toInt(): Int = kmDiscriminant()

        public fun toUInt(): UInt = kmDiscriminant().toUInt()

        public fun toLong(): Long = kmDiscriminant().toLong()

        public fun toULong(): ULong = kmDiscriminant().toULong()
    }

    // Unlike Tokio IO, this reader does not consume cooperative budget, so
    // the close is observed while the dispatch channel is forced to yield.
    public open class ClosingReader internal constructor(
        stateCtorArg: Cell<ReadState>,
        public var reset: Boolean,
    ) : AsyncRead {
        public var state: Cell<ReadState> = stateCtorArg
            internal set

        public open fun pollRead(cx: Context, buf: ReadBuf): Poll<Result<Unit, Error>> =
            when (this.state.get()) {
                ReadState.Pending -> Poll.Pending
                ReadState.Response -> {
                    buf.putSlice("HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n".encodeToByteArray())
                    this.state.set(ReadState.Pending)
                    Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                }
                ReadState.Close -> {
                    this.state.set(ReadState.Done)
                    if (this.reset) {
                        Poll.Ready(Result.Err(Error.new(ErrorKind.ConnectionReset, "reset")))
                    } else {
                        Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                    }
                }
                ReadState.Done -> error("closed IO must not be polled again")
            }

        public companion object {
            public operator fun invoke(
                state: Cell<ReadState>,
                reset: Boolean,
            ): ClosingReader = ClosingReader(
                stateCtorArg = state,
                reset = reset,
            )
        }
    }

    internal fun run(reset: Boolean, shouldShutdown: Boolean) {
        val state = Cell.new(ReadState.Pending)
        val io = Compat.new(join(ClosingReader(state = state.clone(), reset = reset), Vec.new()))
        var (tx, rx) = channel()
        val conn = Conn.new(io)
        val dispatcher = Dispatcher.new(Client.new(rx), conn)
        // Complete an exchange to put the connection into idle keep-alive.
        val first = spawn(tx.trySend(Request.new(IncomingBody.empty())).unwrap())
        spawn(Unit).enter({ cx, _ ->
            check(Pin.new(dispatcher).poll(cx).isPending())
            state.set(ReadState.Response)
            check(Pin.new(dispatcher).poll(cx).isPending())
        })
        assertReadyOk(first.poll()).unwrap()
        check(tx.isReady())
        state.set(ReadState.Close)
        val req =
            Request
                .builder()
                .uri("/not-sent")
                .body(IncomingBody.empty())
                .unwrap()
        val promise = tx.trySend(req).unwrap()
        var dispatcher1 =
            spawn(pollFn({ cx ->
                dispatcher.pollCatch(cx, shouldShutdown)
            }))
        // Exhaust Tokio's cooperative budget so even a closed channel returns
        // Pending when polled. This deterministically exercises the same drain
        // path as a send that has reserved a slot but not yet published it.
        var (budgetTx, budgetRx) = unboundedChannel()
        while (true) {
            budgetTx.send(Unit).unwrap()
            if (nowOrNever(budgetRx.recv()) == null) {
                break
            }
        }
        check(dispatcher1.poll().isPending()) { "must finish draining before exiting" }
        check(tx.isClosed()) { "must reject new requests while draining" }
        // The dispatcher must retain its original result while the drain is
        // pending, rather than polling the closed connection again.
        yieldNow()
        check(dispatcher1.isWoken())
        val result = assertReady(dispatcher1.poll())
        if (reset) {
            val err = result.err().expect("connection reset error")
            check(err.findSource<Error>().unwrap().kind() == ErrorKind.ConnectionReset)
        } else {
            check(when {
                result is Result.Ok && result.okValue() == Dispatched.Shutdown -> true
                else -> false
            })
        }
        // Keep both the sender and dispatcher alive: cancellation must not
        // depend on either one's destructor running.
        val promise1 = spawn(promise)
        val err1 = assertReadyOk(promise1.poll()).unwrapErr()
        check(err1.error().isCanceled())
        check(err1.takeMessage().unwrap().uri() == "/not-sent")
        check(tx.isClosed())
    }
}
