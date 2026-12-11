// port-lint: source proto/h1/dispatch.rs
package io.github.kotlinmania.hyper.proto.h1.dispatch

import io.github.kotlinmania.bytes.buf.bufimpl.Buf
import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.futurescore.Ready
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.http.request.Request
import io.github.kotlinmania.httpbody.Body
import io.github.kotlinmania.hyper.DecodedLength
import io.github.kotlinmania.hyper.Pending
import io.github.kotlinmania.hyper.client.dispatch.Sender
import io.github.kotlinmania.hyper.common.task.yieldNow
import io.github.kotlinmania.hyper.error.Error
import io.github.kotlinmania.hyper.proto.BodyLength
import io.github.kotlinmania.hyper.proto.Dispatched
import io.github.kotlinmania.hyper.proto.MessageHead
import io.github.kotlinmania.hyper.proto.h1.Encode
import io.github.kotlinmania.hyper.proto.h1.Http1Transaction
import io.github.kotlinmania.hyper.proto.h1.Wants
import io.github.kotlinmania.hyper.proto.h1.conn.Conn
import io.github.kotlinmania.hyper.proto.h1.encode.Encoder
import io.github.kotlinmania.hyper.rt.io.Read
import io.github.kotlinmania.hyper.rt.io.Write
import io.github.kotlinmania.hyper.upgrade.OnUpgrade
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.allocateNativeCell
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.ptr.MutRef
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.poll.mapErr
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.tracing.debug
import io.github.kotlinmania.tracing.error
import io.github.kotlinmania.tracing.trace
import io.github.kotlinmania.hyper.body.incoming.Incoming as IncomingBody

public open class Dispatcher<D, Bs : Body, I, T> internal constructor(
    connCtorArg: Conn<I, Data, T>,
    public var dispatch: D,
    public var bodyTx: SenderDropGuard,
    bodyRxCtorArg: Pin<Bs?>,
    public var isClosing: Boolean,
    pendingResultCtorArg: io.github.kotlinmania.hyper.error.Result<Dispatched>?,
) {
    public var conn: Conn<I, Data, T> = connCtorArg
        internal set

    public var bodyRx: Pin<Bs?> = bodyRxCtorArg
        internal set

    public var pendingResult: io.github.kotlinmania.hyper.error.Result<Dispatched>? = pendingResultCtorArg
        internal set

    public companion object {
        public operator fun <D, Bs : Body, I, T> invoke(
            conn: Conn<I, Data, T>,
            dispatch: D,
            bodyTx: SenderDropGuard,
            bodyRx: Pin<Bs?>,
            isClosing: Boolean,
            pendingResult: io.github.kotlinmania.hyper.error.Result<Dispatched>?,
        ): Dispatcher<D, Bs, I, T> = Dispatcher<D, Bs, I, T>(
            connCtorArg = conn,
            dispatch = dispatch,
            bodyTx = bodyTx,
            bodyRxCtorArg = bodyRx,
            isClosing = isClosing,
            pendingResultCtorArg = pendingResult,
        )

        public fun <PollError, Incoming, Outgoing, D, Bs, I, T> new(dispatch: D, conn: Conn<I, Data, T>): Dispatcher<D, Bs, I, T> where Bs : Body, D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : Read, I : Write, T : Http1Transaction<Incoming, Outgoing> = Dispatcher(conn = conn, dispatch = dispatch, bodyTx = SenderDropGuard.none(), bodyRx = Box.pin(null), isClosing = false, pendingResult = null)
    }
}

public interface Dispatch<PollItem, PollBody, PollError, RecvItem> {
    public fun pollMsg(cx: Context): Poll<Result<Pair<PollItem, PollBody>, PollError>?>

    public fun recvMsg(msg: io.github.kotlinmania.hyper.error.Result<Pair<RecvItem, IncomingBody>>): io.github.kotlinmania.hyper.error.Result<Unit>

    public fun pollReady(cx: Context): Poll<Result<Unit, Unit>>

    public fun shouldPoll(): Boolean

    public fun pollClose(cx: Context): Poll<Unit> = Poll.Ready(Unit)
}

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.intoInner(): Triple<I, Bytes, D> where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : Read, I : Write, T : Http1Transaction<Incoming, Outgoing>, Bs : Body {
    val (io, buf) = this.conn.intoInner()
    return Triple(io, buf, this.dispatch)
}

/**
 * Run this dispatcher until HTTP says this connection is done,
 * but don't call `Write.shutdown` on the underlying IO.
 *
 * This is useful for old-style HTTP upgrades, but ignores
 * newer-style upgrade API.
 */
public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.pollWithoutShutdown(cx: Context, newBodyErrorFn: (String) -> Any?): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : Read, I : Write, T : Http1Transaction<Incoming, Outgoing>, Bs : Body =
    Pin.new(this).pollCatch(cx, false, newBodyErrorFn).mapOk({ ds ->
        if (ds is Dispatched.Upgrade) {
            val (pending) = ds
            pending.manual()
        }
    })

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.pollCatch(cx: Context, shouldShutdown: Boolean, newBodyErrorFn: (String) -> Any?): Poll<io.github.kotlinmania.hyper.error.Result<Dispatched>> where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : Read, I : Write, T : Http1Transaction<Incoming, Outgoing>, Bs : Body {
    if (this.pendingResult == null) {
        val result =
            ready(this.pollInner(cx, shouldShutdown)).orElse(
                closure@{ e ->
                    // Be sure to alert a streaming body of the failure with a
                    // more specific error than the drop guard would provide.
                    when (val matchVal = this.bodyTx.take()) {
                        null -> {}
                        else -> {
                            val body = matchVal
                            body.sendError(newBodyErrorFn("connection error"))
                        }
                    }
                    // An error means we're shutting down either way.
                    // We just try to give the error to the user,
                    // and close the connection with an Ok. If we
                    // cannot give it to the user, then return the Err.
                    when (val tryResult = this.dispatch.recvMsg(Result.Err<Pair<RecvItem, IncomingBody>, Error>(e))) {
                        is Result.Ok<*, *> -> tryResult.okValue()
                        is Result.Err<*, *> -> return@closure Result.Err(tryResult.errValue())
                    }
                    Result.Ok(Dispatched.Shutdown)
                },
            )
        // An upgrade hands off the connection rather than shutting it down.
        // Preserve the sender's readiness until the dispatcher is dropped.
        if (
            when {
                result is Result.Ok && result.okValue() is Dispatched.Upgrade -> true
                else -> false
            }
        ) {
            return Poll.Ready(result)
        }
        this.pendingResult = result
    }
    // Closing a channel does not prevent an already-started send from
    // publishing later. Drain it before completing so a caller holding
    // the sender while awaiting its response cannot strand a callback.
    ready(this.dispatch.pollClose(cx))
    return Poll.Ready((this.pendingResult.also { this.pendingResult = null } ?: error("closing result missing")))
}

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.pollInner(cx: Context, shouldShutdown: Boolean, shouldReadFirstTFn: () -> Boolean, updateDateTFn: () -> Unit, newShutdownErrorFn: (Any?) -> Any?): Poll<io.github.kotlinmania.hyper.error.Result<Dispatched>> where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : Read, I : Write, T : Http1Transaction<Incoming, Outgoing>, Bs : Body {
    updateDateTFn()
    when (val tryResult = ready(this.pollLoop(cx, shouldReadFirstTFn))) {
        is Result.Ok<*, *> -> tryResult.okValue()
        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
    }
    return if (this.isDone(shouldReadFirstTFn)) {
        when (val matchVal = this.conn.pendingUpgrade()) {
            null -> {
                if (shouldShutdown) {
                    when (val tryResult = ready(this.conn.pollShutdown(cx)).mapErr({ newShutdownErrorFn(it) })) {
                        is Result.Ok<*, *> -> tryResult.okValue()
                        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                    }
                }
            }
            else -> {
                val pending = matchVal
                when (val tryResult = this.conn.takeError()) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                }
                return Poll.Ready(Result.Ok(Dispatched.Upgrade(pending)))
            }
        }
        when (val tryResult = this.conn.takeError()) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
        }
        Poll.Ready(Result.Ok(Dispatched.Shutdown))
    } else {
        Poll.Pending
    }
}

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.pollLoop(cx: Context, logTVal: String = "", encodeTFn: (Encode<Outgoing>, Vec<UByte, Global>) -> io.github.kotlinmania.hyper.error.Result<Encoder>, isClientTFn: () -> Boolean, isServerTFn: () -> Boolean, isSwitchingProtocolsTFn: (MessageHead<Outgoing>) -> Boolean, shouldCancelUpgradeTFn: (MessageHead<Outgoing>, Method?) -> Boolean, shouldErrorOnParseEofTFn: () -> Boolean, shouldReadFirstTFn: () -> Boolean, defaultOutgoingFn: () -> Outgoing, newBodyErrorFn: (Any?) -> Any?, newBodyWriteErrorFn: (Any?) -> Poll<io.github.kotlinmania.hyper.error.Result<Unit>>, newUserBodyErrorFn: (Any?) -> Poll<io.github.kotlinmania.hyper.error.Result<Unit>>, newUserServiceErrorFn: (Any?) -> Any?): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : Read, I : Write, T : Http1Transaction<Incoming, Outgoing>, Bs : Body {
    // Limit the looping on this connection, in case it is ready far too
    // often, so that other futures don't starve.
    //
    // 16 was chosen arbitrarily, as that is number of pipelined requests
    // benchmarks often use. Perhaps it should be a config option instead.
    for (unused in 0 until 16) {
        when (val tryResult = this.pollRead(cx, logTVal, isClientTFn, shouldErrorOnParseEofTFn, shouldReadFirstTFn, newBodyErrorFn)) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
            else -> error("Unexpected Result variant: $tryResult")
        }
        val writeReady = when (val tryResult = this.pollWrite(cx, encodeTFn, isServerTFn, isSwitchingProtocolsTFn, shouldCancelUpgradeTFn, shouldReadFirstTFn, defaultOutgoingFn, newUserBodyErrorFn, newUserServiceErrorFn)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()); else -> error("Unexpected Result variant: $tryResult") }.isReady()
        val flushReady = when (val tryResult = this.pollFlush(cx, logTVal, shouldReadFirstTFn, newBodyWriteErrorFn)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()); else -> error("Unexpected Result variant: $tryResult") }.isReady()
        // If we can write more body and the connection is ready, we should
        // write again. If we return `Ready(Ok(())` here, we will yield
        // without a guaranteed wake-up from the write side of the connection.
        // This would lead to a deadlock if we also don't expect reads.
        val wantsWriteAgain = this.canWriteAgain() && (writeReady || flushReady)
        // This could happen if reading paused before blocking on IO,
        // such as getting to the end of a framed message, but then
        // writing/flushing set the state back to Init. In that case,
        // if the read buffer still had bytes, we'd want to try pollRead
        // again, or else we wouldn't ever be woken up again.
        //
        // Using this instead of task.current() and notify() inside
        // the Conn is noticeably faster in pipelined benchmarks.
        val wantsReadAgain = this.conn.wantsReadAgain()
        // If we cannot write or read again, we yield and rely on the
        // wake-up from the connection futures.
        if (!(wantsWriteAgain || wantsReadAgain)) {
            return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        }
        // If we are continuing only because "wantsWriteAgain", re-check whether a second
        // write poll can make progress. `pollFlush` can be ready even when there is no
        // buffered data and the request body is still pending, so relying on the previous
        // readiness can hot-loop.
        if (!wantsReadAgain && wantsWriteAgain) {
            // Write was previously pending, but may have become ready since polling flush, so
            // we need to check it again. If it is still pending, it is safe to yield and rely
            // on wake-up from the connection futures.
            if (when (val tryResult = this.pollWrite(cx, encodeTFn, isServerTFn, isSwitchingProtocolsTFn, shouldCancelUpgradeTFn, shouldReadFirstTFn, defaultOutgoingFn, newUserBodyErrorFn, newUserServiceErrorFn)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()); else -> error("Unexpected Result variant: $tryResult") }.isPending()) {
                // That write can have buffered bytes before going pending: a body that
                // reached end-of-stream between the two write polls buffers the end of the
                // message here, and then the write goes pending on the *next* message.
                // Yielding without flushing would strand those bytes in the write buffer
                // until the peer gives up, since the wake-ups we then rely on are for
                // reads. Flush what was just buffered before yielding.
                if (this.conn.hasBufferedWrite()) {
                    when (val tryResult = this.pollFlush(cx, logTVal, shouldReadFirstTFn, newBodyWriteErrorFn)) {
                        is Result.Ok<*, *> -> tryResult.okValue()
                        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                        else -> error("Unexpected Result variant: $tryResult")
                    }
                }
                return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
            }
        }
    }
    run {
        trace("poll_loop yielding (self = {:p})", this)
    }
    return yieldNow(cx).map({ never -> error("unreachable") })
}

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.pollRead(cx: Context, logTVal: String = "", isClientTFn: () -> Boolean, shouldErrorOnParseEofTFn: () -> Boolean, shouldReadFirstTFn: () -> Boolean, newBodyErrorFn: (Any?) -> Any?): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : Read, I : Write, T : Http1Transaction<Incoming, Outgoing>, Bs : Body {
    while (true) {
        if (this.isClosing) {
            return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        } else if (this.conn.canReadHead(shouldReadFirstTFn)) {
            when (val tryResult = ready(this.pollReadHead(cx, logTVal))) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
            }
        } else when (val matchVal = this.bodyTx.take()) {
            null -> {
                return this.conn.pollReadKeepAlive(cx, isClientTFn, shouldErrorOnParseEofTFn)
            }
            else -> {
                val body = matchVal
                if (this.conn.canReadBody()) {
                    run {
                        val matchVal1 = body.pollReady(cx)
                        when {
                            matchVal1 is Poll.Ready && matchVal1.value is Result.Ok -> Unit
                            matchVal1 == Poll.Pending -> {
                                this.bodyTx.set(body)
                                return Poll.Pending
                            }
                            matchVal1 is Poll.Ready && matchVal1.value is Result.Err -> {
                                run {
                                    trace("body receiver dropped before eof, draining or closing")
                                }
                                this.conn.pollDrainOrCloseRead(cx, logTVal, shouldReadFirstTFn)
                                continue
                            }
                            else -> error("unreachable")
                        }
                    }
                    run {
                        val matchVal2 = this.conn.pollReadBody(cx, logTVal, shouldReadFirstTFn)
                        when {
                            matchVal2 is Poll.Ready && matchVal2.value != null && matchVal2.value is Result.Ok -> {
                                val frame = (matchVal2.value!!).okValue()
                                if (frame.isData()) {
                                    val chunk = frame.intoData().unwrapOrElse({ error("unreachable") })
                                    run {
                                        val matchVal3 = body.trySendData(chunk)
                                        when (matchVal3) { is Result.Ok<*, *> -> {
                                            this.bodyTx.set(body)
                                        }; is Result.Err<*, *> -> {
                                            val canceled = matchVal3.errValue()
                                            if (this.conn.canReadBody()) {
                                                run {
                                                    trace("body receiver dropped before eof, closing")
                                                }
                                                this.conn.closeRead()
                                            }
                                        } }
                                    }
                                } else if (frame.isTrailers()) {
                                    val trailers = frame.intoTrailers().unwrapOrElse({ error("unreachable") })
                                    run {
                                        val matchVal4 = body.trySendTrailers(trailers)
                                        when (matchVal4) { is Result.Ok<*, *> -> {
                                            this.bodyTx.set(body)
                                        }; is Result.Err<*, *> -> {
                                            val canceled1 = matchVal4.errValue()
                                            if (this.conn.canReadBody()) {
                                                run {
                                                    trace("body receiver dropped before eof, closing")
                                                }
                                                this.conn.closeRead()
                                            }
                                        } }
                                    }
                                } else {
                                    run {
                                        error("unexpected frame")
                                    }
                                }
                            }
                            matchVal2 is Poll.Ready && matchVal2.value == null -> {
                                // just drop, the body will close automatically
                            }
                            matchVal2 == Poll.Pending -> {
                                this.bodyTx.set(body)
                                return Poll.Pending
                            }
                            matchVal2 is Poll.Ready && matchVal2.value != null && matchVal2.value is Result.Err -> {
                                val e = (matchVal2.value!!).errValue()
                                body.sendError(newBodyErrorFn(e))
                            }
                            else -> error("unreachable")
                        }
                    }
                } else {
                    // just drop, the body will close automatically
                }
            }
        }
    }
}

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.pollReadHead(cx: Context, logTVal: String = "", defaultOutgoingFn: () -> Outgoing): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : Read, I : Write, T : Http1Transaction<Incoming, Outgoing>, Bs : Body {
    // can dispatch receive, or does it still care about other incoming message?
    when (val matchVal = ready(this.dispatch.pollReady(cx))) {
        is Result.Ok -> {}
        else -> {
            run {
                trace("dispatch no longer receiving messages")
            }
            this.close()
            return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        }
    }
    // dispatch is ready for a message, try to read one
    return when (val matchVal1 = ready(this.conn.pollReadHead(cx, logTVal, defaultOutgoingFn))) {
        is Result.Ok -> {
            val okValueVal1 = matchVal1.okValue()
            var head = okValueVal1.first
            val bodyLen = okValueVal1.second
            val wants = okValueVal1.third
            val body =
                when (bodyLen) {
                    DecodedLength.ZERO -> IncomingBody.empty()
                    else -> {
                        val other = bodyLen
                        val (tx, rx) = IncomingBody.newChannel(other, wants.contains(Wants.EXPECT))
                        this.bodyTx.set(tx)
                        rx
                    }
                }
            if (wants.contains(Wants.UPGRADE)) {
                val upgrade = this.conn.onUpgrade(logTVal)
                check(!upgrade.isNone()) { "empty upgrade" }
                check(head.extensions.get<OnUpgrade>() == null) { "OnUpgrade already set" }
                head.extensions.insert(upgrade)
            }
            when (val tryResult = this.dispatch.recvMsg(Result.Ok<Pair<RecvItem, IncomingBody>, Error>(Pair(head, body)))) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
            }
            Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        }
        is Result.Err -> {
            val err = matchVal1.errValue()
            run {
                debug("read_head error: {}", err)
            }
            when (val tryResult = this.dispatch.recvMsg(Result.Err<Pair<RecvItem, IncomingBody>, Error>(err))) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
            }
            // if here, the dispatcher gave the user the error
            // somewhere else. we still need to shutdown, but
            // not as a second error.
            this.close()
            Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        }
        null -> {
            // read eof, the write side will have been closed too unless
            // allowReadClose was set to true, in which case just do
            // nothing...
            check(this.conn.isReadClosed())
            if (this.conn.isWriteClosed()) {
                this.close()
            }
            Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        }
    }
}

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.pollWrite(cx: Context, encodeTFn: (Encode<Outgoing>, Vec<UByte, Global>) -> io.github.kotlinmania.hyper.error.Result<Encoder>, isServerTFn: () -> Boolean, isSwitchingProtocolsTFn: (MessageHead<Outgoing>) -> Boolean, shouldCancelUpgradeTFn: (MessageHead<Outgoing>, Method?) -> Boolean, shouldReadFirstTFn: () -> Boolean, defaultOutgoingFn: () -> Outgoing, newUserBodyErrorFn: (Any?) -> Poll<io.github.kotlinmania.hyper.error.Result<Unit>>, newUserServiceErrorFn: (Any?) -> Any?): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : Read, I : Write, T : Http1Transaction<Incoming, Outgoing>, Bs : Body {
    while (true) {
        if (this.isClosing) {
            return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        } else if (this.bodyRx.isNone() && this.conn.canWriteHead(shouldReadFirstTFn) && this.dispatch.shouldPoll()) {
            when (val matchVal = ready(Pin.new(this.dispatch).pollMsg(cx))) {
                null -> {
                    this.close()
                    return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                }
                else -> {
                    val msg = matchVal
                    val (head, body) = when (val tryResult = msg.mapErr({ newUserServiceErrorFn(it) })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                    val bodyType =
                        if (body.isEndStream()) {
                            this.bodyRx.set(null)
                            null
                        } else {
                            val btype =
                                body
                                    .sizeHint()
                                    .exact()
                                    .map({ BodyLength.Known(it) })
                                    .or(BodyLength.Unknown)
                            this.bodyRx.set(body)
                            btype
                        }
                    this.conn.writeHead(head, bodyType, encodeTFn, isSwitchingProtocolsTFn, shouldCancelUpgradeTFn, shouldReadFirstTFn, defaultOutgoingFn)
                }
            }
        } else if (!this.conn.canBufferBody()) {
            when (val tryResult = ready(this.pollFlush(cx, shouldReadFirstTFn))) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
            }
        } else {
            // A new scope is needed :(
            run {
                val matchVal1 = OptGuard.new(this.bodyRx.asMut()).guardMut()
                if (matchVal1.first != null) {
                    val body1 = matchVal1.first!!
                    val clearBody = matchVal1.second
                    check(!clearBody) { "opt guard defaults to keeping body" }
                    if (!this.conn.canWriteBody()) {
                        run {
                            trace("no more write body allowed, user body is_end_stream = {}", body1.isEndStream())
                        }
                        clearBody = true
                        continue
                    }
                    val item = ready(body1.asMut().pollFrame(cx))
                    if (item != null) {
                        val item1 = item
                        val frame =
                            when (val tryResult = item1.mapErr({ e ->
                                clearBody = true
                                newUserBodyErrorFn(e)
                            })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                        if (frame.isData()) {
                            val chunk = frame.intoData().unwrapOrElse({ error("unreachable") })
                            val eos = body1.isEndStream()
                            if (eos) {
                                clearBody = true
                                if (chunk.remaining() == 0) {
                                    run {
                                        trace("discarding empty chunk")
                                    }
                                    when (val tryResult = this.conn.endBody()) {
                                        is Result.Ok<*, *> -> tryResult.okValue()
                                        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                                    }
                                } else {
                                    when (val tryResult = this.conn.writeBodyAndEnd(chunk)) {
                                        is Result.Ok<*, *> -> tryResult.okValue()
                                        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                                    }
                                }
                            } else {
                                if (chunk.remaining() == 0) {
                                    run {
                                        trace("discarding empty chunk")
                                    }
                                    continue
                                }
                                this.conn.writeBody(chunk)
                            }
                        } else if (frame.isTrailers()) {
                            clearBody = true
                            this.conn.writeTrailers(frame.intoTrailers().unwrapOrElse({ error("unreachable") }), isServerTFn)
                        } else {
                            run {
                                trace("discarding unknown frame")
                            }
                        }
                    } else {
                        clearBody = true
                        when (val tryResult = this.conn.endBody()) {
                            is Result.Ok<*, *> -> tryResult.okValue()
                            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                        }
                    }
                } else {
                    // If there's no bodyRx, end the body
                    if (this.conn.canWriteBody()) {
                        when (val tryResult = this.conn.endBody()) {
                            is Result.Ok<*, *> -> tryResult.okValue()
                            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                        }
                    } else {
                        return Poll.Pending
                    }
                }
            }
        }
    }
}

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.pollFlush(cx: Context, logTVal: String = "", shouldReadFirstTFn: () -> Boolean, newBodyWriteErrorFn: (Any?) -> Poll<io.github.kotlinmania.hyper.error.Result<Unit>>): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : Read, I : Write, T : Http1Transaction<Incoming, Outgoing>, Bs : Body =
    this.conn.pollFlush(cx, logTVal, shouldReadFirstTFn).mapErr({ err ->
        run {
            debug("error writing: {}", err)
        }
        newBodyWriteErrorFn(err)
    })

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.close() where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : Read, I : Write, T : Http1Transaction<Incoming, Outgoing>, Bs : Body {
    this.isClosing = true
    this.conn.closeRead()
    this.conn.closeWrite()
}

/**
 * If there is pending data in `bodyRx`, and the connection is still in a body-writing state,
 * we can make progress writing if the connection is ready.
 */
public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.canWriteAgain(): Boolean where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : Read, I : Write, T : Http1Transaction<Incoming, Outgoing>, Bs : Body = !this.isClosing && this.bodyRx.isSome() && this.conn.canWriteBody()

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.isDone(shouldReadFirstTFn: () -> Boolean): Boolean where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : Read, I : Write, T : Http1Transaction<Incoming, Outgoing>, Bs : Body {
    if (this.isClosing) {
        return true
    }
    val readDone = this.conn.isReadClosed()
    return if (!shouldReadFirstTFn() && readDone) {
        // a client that cannot read may was well be done.
        true
    } else {
        val writeDone = this.conn.isWriteClosed() || (!this.dispatch.shouldPoll() && this.bodyRx.isNone())
        readDone && writeDone
    }
}

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.poll(cx: Context, newBodyErrorFn: (String) -> Any?): Poll<io.github.kotlinmania.hyper.error.Result<Dispatched>> where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : Read, I : Write, T : Http1Transaction<Incoming, Outgoing>, Bs : Body = this.pollCatch(cx, true, newBodyErrorFn)

// ===== impl OptGuard =====

/**
 * A drop guard to allow a mutable borrow of an Option while being able to
 * set whether the `Option` should be cleared on drop.
 */
public open class OptGuard<T>(
    public var field0: Pin<T?>,
    public var field1: Boolean,
) : AutoCloseable {
    override fun close() {
        this.drop()
    }

    public open fun guardMut(): Pair<Pin<T>?, MutRef<Boolean>> = Pair(this.field0.asMut().asPinMut(), MutRef(allocateNativeCell(this.field1, PrimitiveLayouts.BOOL).rawAddress, PrimitiveLayouts.BOOL))

    public open fun drop() {
        if (this.field1) {
            this.field0.set(null)
        }
    }

    public companion object {
        public fun <T> new(pin: Pin<T?>): OptGuard<T> = OptGuard(pin, false)
    }
}

// ===== impl SenderDropGuard =====

/**
 * A drop guard for the body `Sender`.
 *
 * If the `Dispatcher` future is dropped (e.g. the runtime driving the
 * connection is shut down) while it still owns a body `Sender`, the guard
 * sends an incomplete-message error so the receiver sees an error instead
 * of a silent, clean end-of-stream.
 */
public open class SenderDropGuard(
    public var value: Sender?,
) : AutoCloseable {
    public var field0: Sender?
        get() = value
        set(v) {
            value = v
        }

    override fun close() {
        this.drop()
    }

    public open fun set(sender: Sender) {
        this.value = sender
    }

    public open fun take(): Sender? = this.value.also { this.value = null }

    public open fun drop() {
        when (val matchVal = this.value.also { this.value = null }) {
            null -> {}
            else -> {
                val sender = matchVal
                sender.sendError(Error.newIncomplete())
            }
        }
    }

    public companion object {
        public fun none(): SenderDropGuard = SenderDropGuard(null)
    }
}
