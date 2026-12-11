// port-lint: source proto/h1/conn.rs
package io.github.kotlinmania.hyper.proto.h1.conn

import io.github.kotlinmania.bytes.buf.bufimpl.Buf
import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.futurescore.Ready
import io.github.kotlinmania.http.header.map.Entry
import io.github.kotlinmania.http.header.map.HeaderMap
import io.github.kotlinmania.http.header.name.CONNECTION
import io.github.kotlinmania.http.header.value.HeaderValue
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.http.version.Version
import io.github.kotlinmania.httparse.ParserConfig
import io.github.kotlinmania.httpbody.frame.Frame
import io.github.kotlinmania.hyper.DecodedLength
import io.github.kotlinmania.hyper.Pending
import io.github.kotlinmania.hyper.error.Error
import io.github.kotlinmania.hyper.ext.OnInformational
import io.github.kotlinmania.hyper.headers.connectionAnyClose
import io.github.kotlinmania.hyper.headers.connectionClose
import io.github.kotlinmania.hyper.headers.connectionKeepAlive
import io.github.kotlinmania.hyper.headers.teIsTrailers
import io.github.kotlinmania.hyper.pending
import io.github.kotlinmania.hyper.proto.BodyLength
import io.github.kotlinmania.hyper.proto.MessageHead
import io.github.kotlinmania.hyper.proto.h1.Encode
import io.github.kotlinmania.hyper.proto.h1.Http1Transaction
import io.github.kotlinmania.hyper.proto.h1.ParseContext
import io.github.kotlinmania.hyper.proto.h1.Wants
import io.github.kotlinmania.hyper.proto.h1.decode.Decoder
import io.github.kotlinmania.hyper.proto.h1.encode.EncodedBuf
import io.github.kotlinmania.hyper.proto.h1.encode.Encoder
import io.github.kotlinmania.hyper.proto.h1.io.Buffered
import io.github.kotlinmania.hyper.proto.h1.role.encodeHeaders
import io.github.kotlinmania.hyper.rt.io.Read
import io.github.kotlinmania.hyper.rt.io.Write
import io.github.kotlinmania.hyper.upgrade.OnUpgrade
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.fmt.builders.debugTupleNew
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.mem.kmCompareValues
import io.github.kotlinmania.rustlang.core.ops.bit.BitAndAssign
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.tracing.debug
import io.github.kotlinmania.tracing.error
import io.github.kotlinmania.tracing.trace

public val H2_PREFACE: List<UByte> = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".encodeToByteArray().map { it.toUByte() }

/**
 * This handles a connection, which will have been established over an
 * `Read + Write` (like a socket), and will likely include multiple
 * `Transaction`s over HTTP.
 *
 * The connection will determine when a message begins and ends as well as
 * determine if this connection can be kept alive after the message,
 * or if it is complete.
 */
public open class Conn<I, B, T> internal constructor(
    ioCtorArg: Buffered<I, EncodedBuf<B>>,
    public var state: State,
    markerCtorArg: PhantomData<(T) -> Unit>,
) {
    public var io: Buffered<I, EncodedBuf<B>> = ioCtorArg
        internal set

    public var marker: PhantomData<(T) -> Unit> = markerCtorArg
        internal set

    // B and T are never pinned

    public companion object {
        public operator fun <I, B, T> invoke(
            io: Buffered<I, EncodedBuf<B>>,
            state: State,
            marker: PhantomData<(T) -> Unit>,
        ): Conn<I, B, T> = Conn<I, B, T>(
            ioCtorArg = io,
            state = state,
            markerCtorArg = marker,
        )

        public fun <Incoming, Outgoing, I, B, T> new(io: I): Conn<I, B, T> where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> = Conn<I, B, T>(io = Buffered.new(io), state = State(allowHalfClose = false, cachedHeaders = null, error = null, keepAlive = KA.Busy, method = null, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h1MaxHeaderSize = null, preserveHeaderCase = false, titleCaseHeaders = false, h09Responses = false, notifyRead = false, reading = Reading.Init, writing = Writing.Init, upgrade = null, version = Version.HTTP_11, allowTrailerFields = false), marker = PhantomData())
    }
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.setWriteStrategyQueue() where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.io.setWriteStrategyQueue()
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.setMaxBufSize(max: Int) where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.io.setMaxBufSize(max)
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.setWriteStrategyFlatten() where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.io.setWriteStrategyFlatten()
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.setH1ParserConfig(parserConfig: ParserConfig) where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.state.h1ParserConfig = parserConfig
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.setTitleCaseHeaders() where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.state.titleCaseHeaders = true
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.setPreserveHeaderCase() where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.state.preserveHeaderCase = true
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.setHttp1MaxHeaders(value: Int) where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.state.h1MaxHeaders = value
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.setHttp1MaxHeaderSize(value: Int) where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.state.h1MaxHeaderSize = value
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.intoInner(): Pair<I, Bytes> where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> = this.io.intoInner()

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.pendingUpgrade(): Pending? where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> = this.state.upgrade.also { this.state.upgrade = null }

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.isReadClosed(): Boolean where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> = this.state.isReadClosed()

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.isWriteClosed(): Boolean where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> = this.state.isWriteClosed()

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.canReadHead(shouldReadFirstTFn: () -> Boolean): Boolean where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    if (
        !when (this.state.reading) {
            Reading.Init -> true
            else -> false
        }
    ) {
        return false
    }
    if (shouldReadFirstTFn()) {
        return true
    }
    return !when (this.state.writing) {
        Writing.Init -> true
        else -> false
    }
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.canReadBody(): Boolean where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> =
    when (this.state.reading) {
        is Reading.Body -> true
        is Reading.Continue -> true
        else -> false
    }

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.shouldErrorOnEof(shouldErrorOnParseEofTFn: () -> Boolean): Boolean where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    // If we're idle, it's probably just the connection closing gracefully.
    return shouldErrorOnParseEofTFn() && !this.state.isIdle()
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.hasH2Prefix(): Boolean where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    val readBuf = this.io.readBuf()
    return readBuf.size >= 24 && ((readBuf).subList(0, 24)) == H2_PREFACE
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.pollReadHead(cx: Context, parseTFn: (ParseStream) -> Result<T>, logTVal: String = "", encodeTFn: (Encode<Outgoing>, Vec<UByte, Global>) -> io.github.kotlinmania.hyper.error.Result<Encoder>, isSwitchingProtocolsTFn: (MessageHead<Outgoing>) -> Boolean, onErrorTFn: (Error) -> MessageHead<Outgoing>?, shouldCancelUpgradeTFn: (MessageHead<Outgoing>, Method?) -> Boolean, shouldErrorOnParseEofTFn: () -> Boolean, shouldReadFirstTFn: () -> Boolean, defaultOutgoingFn: () -> Outgoing): Poll<io.github.kotlinmania.hyper.error.Result<Triple<MessageHead<Incoming>, DecodedLength, Wants>>?> where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    check(this.canReadHead(shouldReadFirstTFn))
    run {
        trace("Conn::read_head")
    }
    val msg1 =
        run {
            val matchVal = this.io.parse(cx, ParseContext(cachedHeaders = this.state.cachedHeaders, reqMethod = this.state.method, h1ParserConfig = this.state.h1ParserConfig.clone(), h1MaxHeaders = this.state.h1MaxHeaders, h1MaxHeaderSize = this.state.h1MaxHeaderSize, preserveHeaderCase = this.state.preserveHeaderCase, h09Responses = this.state.h09Responses), parseTFn)
            when {
                matchVal is Poll.Ready && matchVal.value is Result.Ok -> {
                    val msg = matchVal.value.okValue()
                    msg
                }
                matchVal is Poll.Ready && matchVal.value is Result.Err -> {
                    val e = matchVal.value.errValue()
                    return this.onReadHeadError(e, encodeTFn, isSwitchingProtocolsTFn, onErrorTFn, shouldCancelUpgradeTFn, shouldErrorOnParseEofTFn, shouldReadFirstTFn, defaultOutgoingFn)
                }
                else -> {
                    return Poll.Pending
                }
            }
        }
    run {
        debug("incoming body is {}", msg1.decode)
    }
    // Prevent accepting HTTP/0.9 responses after the initial one, if any.
    this.state.h09Responses = false
    this.state.busy()
    this.state.keepAlive = this.state.keepAlive and msg1.keepAlive
    this.state.version = msg1.head.version
    var wants =
        if (msg1.wantsUpgrade) {
            Wants.UPGRADE
        } else {
            Wants.EMPTY
        }
    if (msg1.decode == DecodedLength.ZERO) {
        if (msg1.expectContinue) {
            run {
                debug("ignoring expect-continue since body is empty")
            }
        }
        this.state.reading = Reading.KeepAlive
        if (!shouldReadFirstTFn()) {
            this.tryKeepAlive(cx, logTVal, shouldReadFirstTFn)
        }
    } else if (msg1.expectContinue && (kmCompareValues(msg1.head.version, Version.HTTP_10) > 0)) {
        val h1MaxHeaderSize = this.state.h1MaxHeaderSize
        this.state.reading = Reading.Continue(Decoder.new(msg1.decode, this.state.h1MaxHeaders, h1MaxHeaderSize))
        wants = wants.add(Wants.EXPECT)
    } else {
        val h1MaxHeaderSize1 = this.state.h1MaxHeaderSize
        this.state.reading = Reading.Body(Decoder.new(msg1.decode, this.state.h1MaxHeaders, h1MaxHeaderSize1))
    }
    this.state.allowTrailerFields = teIsTrailers(msg1.head.headers)
    return Poll.Ready(Result.Ok(Triple(msg1.head, msg1.decode, wants)))
}

public fun <Incoming, Outgoing, I, B, T, Z> Conn<I, B, T>.onReadHeadError(e: Error, encodeTFn: (Encode<Outgoing>, Vec<UByte, Global>) -> io.github.kotlinmania.hyper.error.Result<Encoder>, isSwitchingProtocolsTFn: (MessageHead<Outgoing>) -> Boolean, onErrorTFn: (Error) -> MessageHead<Outgoing>?, shouldCancelUpgradeTFn: (MessageHead<Outgoing>, Method?) -> Boolean, shouldErrorOnParseEofTFn: () -> Boolean, shouldReadFirstTFn: () -> Boolean, defaultOutgoingFn: () -> Outgoing): Poll<io.github.kotlinmania.hyper.error.Result<Z>?> where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    // If we are currently waiting on a message, then an empty
    // message should be reported as an error. If not, it is just
    // the connection closing gracefully.
    val mustError = this.shouldErrorOnEof(shouldErrorOnParseEofTFn)
    this.closeRead()
    this.io.consumeLeadingLines()
    val wasMidParse = e.isParse() || !this.io.readBuf().isEmpty()
    return if (wasMidParse || mustError) {
        run {
            debug("parse error ({}) with {} bytes", e, this.io.readBuf().size)
        }
        run {
            val matchVal = this.onParseError(e, encodeTFn, isSwitchingProtocolsTFn, onErrorTFn, shouldCancelUpgradeTFn, shouldReadFirstTFn, defaultOutgoingFn)
            when (matchVal) { is Result.Ok<*, *> -> {
                Poll.Pending
            }; is Result.Err<*, *> -> {
                val e1 = matchVal.errValue()
                Poll.Ready(Result.Err(e1))
            } }
        }
    } else {
        run {
            debug("read eof")
        }
        this.closeWrite()
        Poll.Ready(null)
    }
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.pollReadBody(cx: Context, logTVal: String = "", shouldReadFirstTFn: () -> Boolean): Poll<Result<Frame<Bytes>, io.github.kotlinmania.rustlang.core.io.error.Error>?> where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    check(this.canReadBody())
    val (reading1, ret) =
        when (val matchVal = this.state.reading) {
            is Reading.Body -> {
                val (decoder) = matchVal
                run {
                    val matchVal1 = ready(decoder.decode(cx, this.io))
                    when (matchVal1) { is Result.Ok<*, *> -> {
                        val frame = matchVal1.okValue()
                        if (frame.isData()) {
                            val slice = frame.dataRef().unwrapOrElse({ error("unreachable") })
                            val (reading, maybeFrame) =
                                if (decoder.isEof()) {
                                    run {
                                        debug("incoming body completed")
                                    }
                                    Pair(Reading.KeepAlive, if (!slice.isEmpty()) {
                                        Result.Ok(frame)
                                    } else {
                                        null
                                    })
                                } else if (slice.isEmpty()) {
                                    run {
                                        error("incoming body unexpectedly ended")
                                    }
                                    // This should be unreachable, since all 3 decoders
                                    // either set eof=true or return an Err when reading
                                    // an empty slice...
                                    Pair(Reading.Closed, null)
                                } else {
                                    return Poll.Ready(Result.Ok(frame))
                                }
                            Pair(reading, Poll.Ready(maybeFrame))
                        } else if (frame.isTrailers()) {
                            run {
                                debug("incoming body completed with trailers")
                            }
                            Pair(Reading.KeepAlive, Poll.Ready(Result.Ok(frame)))
                        } else {
                            run {
                                trace("discarding unknown frame")
                            }
                            Pair(Reading.Closed, Poll.Ready(null))
                        }
                    }; is Result.Err<*, *> -> {
                        val e = matchVal1.errValue()
                        run {
                            debug("incoming body decode error: {}", e)
                        }
                        Pair(Reading.Closed, Poll.Ready(Result.Err(e)))
                    } }
                }
            }
            is Reading.Continue -> {
                val (decoder1) = matchVal
                // Write the 100 Continue if not already responded...
                if (this.state.writing == Writing.Init) {
                    run {
                        trace("automatically sending 100 Continue")
                    }
                    val response = "HTTP/1.1 100 Continue\r\n\r\n".encodeToByteArray()
                    if (this.io.canHeadersBuf()) {
                        this.io.headersBuf().extendFromSlice(response)
                    } else {
                        this.io.buffer(EncodedBuf.fromStatic<B>(response))
                    }
                }
                // And now recurse once in the Reading.Body state...
                this.state.reading = Reading.Body(decoder1.clone())
                return this.pollReadBody(cx, logTVal, shouldReadFirstTFn)
            }
            else -> error("poll_read_body invalid state: ${this.state.reading}")
        }
    this.state.reading = reading1
    this.tryKeepAlive(cx, logTVal, shouldReadFirstTFn)
    return ret
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.wantsReadAgain(): Boolean where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    val ret = this.state.notifyRead
    this.state.notifyRead = false
    return ret
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.pollReadKeepAlive(cx: Context, isClientTFn: () -> Boolean, shouldErrorOnParseEofTFn: () -> Boolean): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    check(!this.canReadHead() && !this.canReadBody())
    return if (this.isReadClosed()) {
        Poll.Pending
    } else if (this.isMidMessage()) {
        this.midMessageDetectEof(cx)
    } else {
        this.requireEmptyRead(cx, isClientTFn, shouldErrorOnParseEofTFn)
    }
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.isMidMessage(): Boolean where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> =
    !run {
        val matchVal = Pair(this.state.reading, this.state.writing)
        when {
            matchVal.first == Reading.Init && matchVal.second == Writing.Init -> true
            else -> false
        }
    }

// This will check to make sure the io object read is empty.
//
// This should only be called for Clients wanting to enter the idle
// state.
public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.requireEmptyRead(cx: Context, isClientTFn: () -> Boolean, shouldErrorOnParseEofTFn: () -> Boolean): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    check(!this.canReadHead() && !this.canReadBody() && !this.isReadClosed())
    check(!this.isMidMessage())
    check(isClientTFn())
    if (!this.io.readBuf().isEmpty()) {
        run {
            debug("received an unexpected {} bytes", this.io.readBuf().size)
        }
        return Poll.Ready(Result.Err(Error.newUnexpectedMessage()))
    }
    val numRead = when (val tryResult = ready(this.forceIoRead(cx)).mapErr(Error::newIo)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
    if (numRead == 0) {
        val ret =
            if (this.shouldErrorOnEof(shouldErrorOnParseEofTFn)) {
                run {
                    trace("found unexpected EOF on busy connection: {:?}", this.state)
                }
                Poll.Ready(Result.Err(Error.newIncomplete()))
            } else {
                run {
                    trace("found EOF on idle connection, closing")
                }
                Poll.Ready(Result.Ok<Unit, Any?>(Unit))
            }
        // order is important: shouldError needs state BEFORE closeRead
        this.state.closeRead()
        return ret
    }
    run {
        debug("received unexpected {} bytes on an idle connection", numRead)
    }
    return Poll.Ready(Result.Err(Error.newUnexpectedMessage()))
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.midMessageDetectEof(cx: Context): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    check(!this.canReadHead() && !this.canReadBody() && !this.isReadClosed())
    check(this.isMidMessage())
    if (this.state.allowHalfClose || !this.io.readBuf().isEmpty()) {
        return Poll.Pending
    }
    val numRead = when (val tryResult = ready(this.forceIoRead(cx)).mapErr(Error::newIo)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
    return if (numRead == 0) {
        run {
            trace("found unexpected EOF on busy connection: {:?}", this.state)
        }
        this.state.closeRead()
        Poll.Ready(Result.Err(Error.newIncomplete()))
    } else {
        Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    }
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.forceIoRead(cx: Context): Poll<Result<Int, io.github.kotlinmania.rustlang.core.io.error.Error>> where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    check(!this.state.isReadClosed())
    val result = ready(this.io.pollReadFromIo(cx))
    return Poll.Ready(result.mapErr({ e ->
        run {
            trace(error, e, "force_io_read; io error")
        }
        this.state.close()
        e
    }))
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.maybeNotify(cx: Context) where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    // its possible that we returned NotReady from poll() without having
    // exhausted the underlying Io. We would have done this when we
    // determined we couldn't keep reading until we knew how writing
    // would finish.
    when (this.state.reading) {
        is Reading.Continue -> {
            return
        }
        is Reading.Body -> {
            return
        }
        Reading.KeepAlive -> {
            return
        }
        Reading.Closed -> {
            return
        }
        Reading.Init -> Unit
    }
    when (this.state.writing) {
        is Writing.Body -> {
            return
        }
        Writing.Init, Writing.KeepAlive, Writing.Closed -> Unit
    }
    if (!this.io.isReadBlocked()) {
        if (this.io.readBuf().isEmpty()) {
            run {
                val matchVal2 = this.io.pollReadFromIo(cx)
                when {
                    matchVal2 is Poll.Ready && matchVal2.value is Result.Ok -> {
                        val n = matchVal2.value.okValue()
                        if (n == 0) {
                            run {
                                trace("maybe_notify; read eof")
                            }
                            if (this.state.isIdle()) {
                                this.state.close()
                            } else {
                                this.closeRead()
                            }
                            return
                        }
                    }
                    matchVal2 == Poll.Pending -> {
                        run {
                            trace("maybe_notify; read_from_io blocked")
                        }
                        return
                    }
                    matchVal2 is Poll.Ready && matchVal2.value is Result.Err -> {
                        val e = matchVal2.value.errValue()
                        run {
                            trace("maybe_notify; read_from_io error: {}", e)
                        }
                        this.state.close()
                        this.state.error = Error.newIo(e)
                    }
                    else -> error("unreachable")
                }
            }
        }
        this.state.notifyRead = true
    }
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.tryKeepAlive(cx: Context, logTVal: String = "", shouldReadFirstTFn: () -> Boolean) where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.state.tryKeepAlive<Incoming, Outgoing, T>(logTVal, shouldReadFirstTFn)
    this.maybeNotify(cx)
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.canWriteHead(shouldReadFirstTFn: () -> Boolean): Boolean where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    if (
        !shouldReadFirstTFn() &&
            when (this.state.reading) {
                Reading.Closed -> true
                else -> false
            }
    ) {
        return false
    }
    return when (this.state.writing) {
        Writing.Init -> this.io.canHeadersBuf()
        else -> false
    }
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.canWriteBody(): Boolean where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> =
    when (this.state.writing) {
        is Writing.Body -> true
        Writing.Init, Writing.KeepAlive, Writing.Closed -> false
    }

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.canBufferBody(): Boolean where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> = this.io.canBuffer()

/**
 * Whether bytes are sitting in the write buffer waiting to be flushed.
 */
public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.hasBufferedWrite(): Boolean where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> = this.io.hasBufferedWrite()

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.writeHead(head: MessageHead<Outgoing>, body: BodyLength?, encodeTFn: (Encode<Outgoing>, Vec<UByte, Global>) -> io.github.kotlinmania.hyper.error.Result<Encoder>, isSwitchingProtocolsTFn: (MessageHead<Outgoing>) -> Boolean, shouldCancelUpgradeTFn: (MessageHead<Outgoing>, Method?) -> Boolean, shouldReadFirstTFn: () -> Boolean, defaultOutgoingFn: () -> Outgoing) where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    when (val matchVal = this.encodeHead(head, body, encodeTFn, isSwitchingProtocolsTFn, shouldCancelUpgradeTFn, shouldReadFirstTFn, defaultOutgoingFn)) {
        null -> {}
        else -> {
            val encoder = matchVal
            this.state.writing = if (!encoder.isEof()) {
                Writing.Body(encoder)
            } else if (encoder.isLast()) {
                Writing.Closed
            } else {
                Writing.KeepAlive
            }
        }
    }
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.encodeHead(head: MessageHead<Outgoing>, body: BodyLength?, encodeTFn: (Encode<Outgoing>, Vec<UByte, Global>) -> io.github.kotlinmania.hyper.error.Result<Encoder>, isSwitchingProtocolsTFn: (MessageHead<Outgoing>) -> Boolean, shouldCancelUpgradeTFn: (MessageHead<Outgoing>, Method?) -> Boolean, shouldReadFirstTFn: () -> Boolean, defaultOutgoingFn: () -> Outgoing): Encoder? where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    check(this.canWriteHead(shouldReadFirstTFn))
    if (!shouldReadFirstTFn()) {
        this.state.busy()
        // A client request carrying `Connection: close` must not be pooled or
        // reused. hyper otherwise derives connection reuse from the response
        // alone, so a backend that ignores the request-side close (omits
        // `Connection: close` in its response) would leave the connection in
        // the pool. Disable keep-alive up front so the connection is evicted
        // regardless of the response.
        if (connectionAnyClose(head.headers)) {
            this.state.disableKeepAlive()
        }
    }
    if (this.state.upgrade != null && shouldCancelUpgradeTFn(head, this.state.method)) {
        this.state.upgrade = null
    }
    this.enforceVersion(head, isSwitchingProtocolsTFn, defaultOutgoingFn)
    val buf = this.io.headersBuf()
    return run {
        val matchVal = encodeHeaders<Incoming, Outgoing, T>(Encode(head = head, body = body, reqMethod = this.state.method, titleCaseHeaders = this.state.titleCaseHeaders), buf, encodeTFn)
        when (matchVal) { is Result.Ok<*, *> -> {
            val encoder = matchVal.okValue()
            check(this.state.cachedHeaders == null)
            check(head.headers.isEmpty())
            this.state.cachedHeaders = head.headers
            run {
                this.state.onInformational = head.extensions.remove<OnInformational>()
            }
            encoder
        }; is Result.Err<*, *> -> {
            val err = matchVal.errValue()
            this.state.error = err
            this.state.writing = Writing.Closed
            null
        } }
    }
}

// Fix keep-alive when Connection: keep-alive header is not present
public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.fixKeepAlive(head: MessageHead<Outgoing>, defaultOutgoingFn: () -> Outgoing) where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    val connectionEntry = head.headers.entry(CONNECTION)
    val outgoingIsKeepAlive =
        when (connectionEntry) {
            is Entry.Occupied -> {
                val (entry) = connectionEntry
                entry.iter().any({ connectionKeepAlive(it) })
            }
            is Entry.Vacant -> false
        }
    if (!outgoingIsKeepAlive) {
        run {
            val matchVal = head.version
            when {
                // If response is version 1.0 and keep-alive is not present in the response,
                // disable keep-alive so the server closes the connection
                matchVal == Version.HTTP_10 -> this.state.disableKeepAlive()
                // If response is version 1.1 and keep-alive is wanted, add
                // Connection: keep-alive header when not present
                matchVal == Version.HTTP_11 && this.state.wantsKeepAlive() -> when (connectionEntry) {
                    is Entry.Occupied -> {
                        val (entry1) = connectionEntry
                        entry1.append(HeaderValue.fromStatic("keep-alive"))
                    }
                    is Entry.Vacant -> {
                        var (entry2) = connectionEntry
                        try {
                            entry2.insert(HeaderValue.fromStatic("keep-alive"))
                        } finally {
                                                    connectionEntry.value = entry2
                        }
                    }
                }
                else -> Unit
            }
        }
    }
}

// If we know the remote speaks an older version, we try to fix up any messages
// to work with our older peer.
public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.enforceVersion(head: MessageHead<Outgoing>, isSwitchingProtocolsTFn: (MessageHead<Outgoing>) -> Boolean, defaultOutgoingFn: () -> Outgoing) where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    run {
        val matchVal = this.state.version
        when {
            matchVal == Version.HTTP_10 -> {
                // Fixes response or connection when keep-alive header is not present
                this.fixKeepAlive(head, defaultOutgoingFn)
                // If the remote only knows HTTP/1.0, we should force ourselves
                // to do only speak HTTP/1.0 as well.
                head.version = Version.HTTP_10
            }
            // A 101 hands off the connection to another protocol, so disabled
            // HTTP keep-alive must not add a close option to the upgrade response
            matchVal == Version.HTTP_11 && !isSwitchingProtocolsTFn(head) -> {
                if (this.state.keepAlive.status() == KA.Disabled) {
                    when (val matchVal1 = head.headers.entry(CONNECTION)) {
                        is Entry.Occupied -> {
                            val (entry) = matchVal1
                            if (!entry.iter().any({ connectionClose(it) })) {
                                entry.append(HeaderValue.fromStatic("close"))
                            }
                        }
                        is Entry.Vacant -> {
                            var (entry1) = matchVal1
                            try {
                                entry1.insert(HeaderValue.fromStatic("close"))
                            } finally {
                                                            matchVal1.value = entry1
                            }
                        }
                    }
                }
            }
            else -> Unit
        }
    }
    // If the remote speaks HTTP/1.1, then it *should* be fine with
    // both HTTP/1.0 and HTTP/1.1 from us. So again, we just let
    // the user's headers be.
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.writeBody(chunk: B) where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    check(this.canWriteBody() && this.canBufferBody())
    // empty chunks should be discarded at Dispatcher level
    check(chunk.remaining() != 0)
    val state =
        when (val matchVal = this.state.writing) {
            is Writing.Body -> {
                val (encoder) = matchVal
                this.io.buffer(encoder.encode(chunk))
                if (!encoder.isEof()) {
                    return
                }
                if (encoder.isLast()) {
                    Writing.Closed
                } else {
                    Writing.KeepAlive
                }
            }
            else -> error("write_body invalid state: ${this.state.writing}")
        }
    this.state.writing = state
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.writeTrailers(trailers: HeaderMap, isServerTFn: () -> Boolean) where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    if (isServerTFn() && !this.state.allowTrailerFields) {
        run {
            debug("trailers not allowed to be sent")
        }
        return
    }
    check(this.canWriteBody() && this.canBufferBody())
    when (val matchVal = this.state.writing) {
        is Writing.Body -> {
            val (encoder) = matchVal
            when (val matchVal1 = encoder.encodeTrailers(trailers, this.state.titleCaseHeaders)) {
                null -> {}
                else -> {
                    val encBuf = matchVal1
                    this.io.buffer(encBuf)
                    this.state.writing = if (encoder.isLast() || encoder.isCloseDelimited()) {
                        Writing.Closed
                    } else {
                        Writing.KeepAlive
                    }
                }
            }
        }
        else -> error("write_trailers invalid state: ${this.state.writing}")
    }
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.writeBodyAndEnd(chunk: B): io.github.kotlinmania.hyper.error.Result<Unit> where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    check(this.canWriteBody() && this.canBufferBody())
    // empty chunks should be discarded at Dispatcher level
    check(chunk.remaining() != 0)
    val state =
        when (val matchVal = this.state.writing) {
            is Writing.Body -> {
                val (encoder) = matchVal
                run {
                    val matchVal1 = encoder.encodeAndEnd(chunk, this.io.writeBuf())
                    when {
                        matchVal1 is Result.Ok && matchVal1.okValue() == true -> Writing.KeepAlive
                        matchVal1 is Result.Ok && matchVal1.okValue() == false -> Writing.Closed
                        matchVal1 is Result.Err -> {
                            val notEof = matchVal1.errValue()
                            this.state.writing = Writing.Closed
                            return Result.Err<Unit, Error>(Error.newBodyWriteAborted().with(notEof))
                        }
                        else -> error("unreachable")
                    }
                }
            }
            else -> error("write_body invalid state: ${this.state.writing}")
        }
    this.state.writing = state
    return Result.Ok<Unit, Error>(Unit)
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.endBody(): io.github.kotlinmania.hyper.error.Result<Unit> where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    check(this.canWriteBody())
    val encoder =
        when (val matchVal = this.state.writing) {
            is Writing.Body -> {
                val (enc) = matchVal
                enc
            }
            else -> {
                return Result.Ok<Unit, Error>(Unit)
            }
        }
    // end of stream, that means we should try to eof
    return run {
        val matchVal1 = encoder.end()
        when (matchVal1) { is Result.Ok<*, *> -> {
            val end = matchVal1.okValue()
            if (end != null) {
                val end1 = end
                this.io.buffer(end1)
            }
            this.state.writing = if (encoder.isLast() || encoder.isCloseDelimited()) {
                Writing.Closed
            } else {
                Writing.KeepAlive
            }
            Result.Ok<Unit, Error>(Unit)
        }; is Result.Err<*, *> -> {
            val notEof = matchVal1.errValue()
            this.state.writing = Writing.Closed
            Result.Err<Unit, Error>(Error.newBodyWriteAborted().with(notEof))
        } }
    }
}

// When we get a parse error, depending on what side we are, we might be able
// to write a response before closing the connection.
//
// - Client: there is nothing we can do
// - Server: if Response hasn't been written yet, we can send a 4xx response
public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.onParseError(err: Error, encodeTFn: (Encode<Outgoing>, Vec<UByte, Global>) -> io.github.kotlinmania.hyper.error.Result<Encoder>, isSwitchingProtocolsTFn: (MessageHead<Outgoing>) -> Boolean, onErrorTFn: (Error) -> MessageHead<Outgoing>?, shouldCancelUpgradeTFn: (MessageHead<Outgoing>, Method?) -> Boolean, shouldReadFirstTFn: () -> Boolean, defaultOutgoingFn: () -> Outgoing): io.github.kotlinmania.hyper.error.Result<Unit> where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    if (this.state.writing == Writing.Init) {
        if (this.hasH2Prefix()) {
            return Result.Err<Unit, Error>(Error.newVersionH2())
        }
        when (val matchVal = onErrorTFn(err)) {
            null -> {}
            else -> {
                val msg = matchVal
                // Drop the cached headers so as to not trigger a debug
                // assert in `writeHead`...
                this.state.cachedHeaders.also { this.state.cachedHeaders = null }
                this.writeHead(msg, null, encodeTFn, isSwitchingProtocolsTFn, shouldCancelUpgradeTFn, shouldReadFirstTFn, defaultOutgoingFn)
                this.state.error = err
                return Result.Ok<Unit, Error>(Unit)
            }
        }
    }
    // fallback is pass the error back up
    return Result.Err<Unit, Error>(err)
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.pollFlush(cx: Context, logTVal: String = "", shouldReadFirstTFn: () -> Boolean): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    when (val tryResult = ready(Pin.new(this.io).pollFlush(cx, logTVal))) {
        is Result.Ok<*, *> -> tryResult.okValue()
        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
    }
    this.tryKeepAlive(cx, logTVal, shouldReadFirstTFn)
    run {
        trace("flushed({}): {:?}", logTVal, this.state)
    }
    return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.pollShutdown(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> =
    run {
        val matchVal = ready(this.io.pollShutdown(cx))
        when (matchVal) { is Result.Ok<*, *> -> {
            run {
                trace("shut down IO complete")
            }
            Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        }; is Result.Err<*, *> -> {
            val e = matchVal.errValue()
            run {
                debug("error shutting down IO: {}", e)
            }
            Poll.Ready(Result.Err(e))
        } }
    }

/**
 * If the read side can be cheaply drained, do so. Otherwise, close.
 */
public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.pollDrainOrCloseRead(cx: Context, logTVal: String = "", shouldReadFirstTFn: () -> Boolean) where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    when (val matchVal = this.state.reading) {
        is Reading.Continue -> {
            val (decoder) = matchVal
            // skip sending the 100-continue
            // just move forward to a read, in case a tiny body was included
            this.state.reading = Reading.Body(decoder.clone())
        }
        else -> {}
    }
    this.pollReadBody(cx, logTVal, shouldReadFirstTFn)
    // If still in Reading.Body, just give up
    when (this.state.reading) {
        Reading.Init, Reading.KeepAlive -> {
            run {
                trace("body drained")
            }
        }
        else -> this.closeRead()
    }
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.closeRead() where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.state.closeRead()
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.closeWrite() where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.state.closeWrite()
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.takeError(): io.github.kotlinmania.hyper.error.Result<Unit> where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> =
    when (val matchVal = this.state.error.also { this.state.error = null }) {
        null -> {
            Result.Ok<Unit, Error>(Unit)
        }
        else -> {
            val err = matchVal
            Result.Err<Unit, Error>(err)
        }
    }

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.onUpgrade(logTVal: String = ""): OnUpgrade where I : Read, I : Write, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    run {
        trace("{}: prepare possible HTTP upgrade", logTVal)
    }
    return this.state.prepareUpgrade()
}

public fun <I, B : Buf, T> Conn<I, B, T>.fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
    run {
        debugStructNew(f, "Conn")
            .field("state", this.state)
            .field("io", this.io)
            .finish()
        Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
    }

public open class State(
    public var allowHalfClose: Boolean,
    /**
     * Re-usable `HeaderMap` to reduce allocating new ones.
     */
    public var cachedHeaders: HeaderMap?,
    /**
     * If an error occurs when there wasn't a direct way to return it
     * back to the user, this is set.
     */
    public var error: Error?,
    /**
     * Current keep-alive status.
     */
    public var keepAlive: KA,
    /**
     * If mid-message, the HTTP Method that started it.
     *
     * This is used to know things such as if the message can include
     * a body or not.
     */
    public var method: Method?,
    public var h1ParserConfig: ParserConfig,
    public var h1MaxHeaders: Int?,
    public var h1MaxHeaderSize: Int?,
    public var preserveHeaderCase: Boolean,
    public var titleCaseHeaders: Boolean,
    public var h09Responses: Boolean,
    /**
     * Set to true when the Dispatcher should poll read operations
     * again. See the `maybeNotify` method for more.
     */
    public var notifyRead: Boolean,
    /**
     * State of allowed reads.
     */
    public var reading: Reading,
    /**
     * State of allowed writes.
     */
    public var writing: Writing,
    /**
     * An expected pending HTTP upgrade.
     */
    public var upgrade: Pending?,
    /**
     * Either HTTP/1.0 or 1.1 connection.
     */
    public var version: Version,
    /**
     * Flag to track if trailer fields are allowed to be sent.
     */
    public var allowTrailerFields: Boolean,
) {
    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> {
        val builder = debugStructNew(f, "State")
        builder.field("reading", this.reading).field("writing", this.writing).field("keep_alive", this.keepAlive)
        // Only show error field if it's interesting...
        when (val matchVal = this.error) {
            null -> {}
            else -> {
                val error = matchVal
                builder.field("error", error)
            }
        }
        if (this.allowHalfClose) {
            builder.field("allow_half_close", true)
        }
        // Purposefully leaving off other fields..
        return run {
            builder.finishNonExhaustive()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }
    }

    public open fun close() {
        run {
            trace("State::close()")
        }
        this.reading = Reading.Closed
        this.writing = Writing.Closed
        this.keepAlive.disable()
    }

    public open fun closeRead() {
        run {
            trace("State::close_read()")
        }
        this.reading = Reading.Closed
        this.keepAlive.disable()
    }

    public open fun closeWrite() {
        run {
            trace("State::close_write()")
        }
        this.writing = Writing.Closed
        this.keepAlive.disable()
    }

    public open fun wantsKeepAlive(): Boolean =
        !when (this.keepAlive.status()) {
            KA.Disabled -> true
            else -> false
        }

    public open fun <Incoming, Outgoing, T : Http1Transaction<Incoming, Outgoing>> tryKeepAlive(logTVal: String = "", shouldReadFirstTFn: () -> Boolean) {
        run {
            val matchVal = Pair(this.reading, this.writing)
            when {
                matchVal.first == Reading.KeepAlive && matchVal.second == Writing.KeepAlive -> {
                    if (this.keepAlive.status() == KA.Busy) {
                        this.idle<Incoming, Outgoing, T>(shouldReadFirstTFn)
                    } else {
                        run {
                            trace("try_keep_alive({}): could keep-alive, but status = {:?}", logTVal, this.keepAlive)
                        }
                        this.close()
                    }
                }
                matchVal.first == Reading.Closed && matchVal.second == Writing.KeepAlive -> {
                    this.close()
                }
                matchVal.first == Reading.KeepAlive && matchVal.second == Writing.Closed -> {
                    this.close()
                }
                else -> Unit
            }
        }
    }

    public open fun disableKeepAlive() {
        this.keepAlive.disable()
    }

    public open fun busy() {
        if (this.keepAlive.status() == KA.Disabled) {
            return
        }
        this.keepAlive.busy()
    }

    public open fun <Incoming, Outgoing, T : Http1Transaction<Incoming, Outgoing>> idle(shouldReadFirstTFn: () -> Boolean) {
        check(!this.isIdle()) { "State::idle() called while idle" }
        this.method = null
        this.keepAlive.idle()
        if (!this.isIdle()) {
            this.close()
            return
        }
        this.reading = Reading.Init
        this.writing = Writing.Init
        // !T.shouldReadFirst() means Client.
        //
        // If Client connection has just gone idle, the Dispatcher
        // should try the poll loop one more time, so as to poll the
        // pending requests stream.
        if (!shouldReadFirstTFn()) {
            this.notifyRead = true
        }
    }

    public open fun isIdle(): Boolean =
        when (this.keepAlive.status()) {
            KA.Idle -> true
            else -> false
        }

    public open fun isReadClosed(): Boolean =
        when (this.reading) {
            Reading.Closed -> true
            else -> false
        }

    public open fun isWriteClosed(): Boolean =
        when (this.writing) {
            Writing.Closed -> true
            else -> false
        }

    public open fun prepareUpgrade(): OnUpgrade {
        val (tx, rx) = pending()
        this.upgrade = tx
        return rx
    }

    public companion object
}

public sealed class Reading {
    public data object Init : Reading()
    public data class Continue(
        public var value: Decoder,
    ) : Reading()
    public data class Body(
        public var value: Decoder,
    ) : Reading()
    public data object KeepAlive : Reading()
    public data object Closed : Reading()
}

public sealed class Writing {
    public data object Init : Writing()
    public data class Body(
        public var value: Encoder,
    ) : Writing()
    public data object KeepAlive : Writing()
    public data object Closed : Writing()

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        when (this) {
            Writing.Init -> run {
                f.append("Init")
                Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
            }
            is Writing.Body -> {
                val (enc) = this
                run {
                    debugTupleNew(f, "Body").field(enc).finish()
                    Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
                }
            }
            Writing.KeepAlive -> run {
                f.append("KeepAlive")
                Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
            }
            Writing.Closed -> run {
                f.append("Closed")
                Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
            }
        }
}

public sealed class KA : BitAndAssign<Boolean> {
    public data object Idle : KA()
    public data object Busy : KA()
    public data object Disabled : KA()

    private fun kmDiscriminant(): Int =
        when (this) {
            Idle -> 0
            Busy -> 1
            Disabled -> 2
        }

    public fun toByte(): Byte = kmDiscriminant().toByte()

    public fun toUByte(): UByte = kmDiscriminant().toUByte()

    public fun toShort(): Short = kmDiscriminant().toShort()

    public fun toUShort(): UShort = kmDiscriminant().toUShort()

    public fun toInt(): Int = kmDiscriminant()

    public fun toUInt(): UInt = kmDiscriminant().toUInt()

    public fun toLong(): Long = kmDiscriminant().toLong()

    public fun toULong(): ULong = kmDiscriminant().toULong()

    public override fun bitandAssign(rhs: Boolean) {
        var selfMut = this
        if (!rhs) {
            run {
                trace("remote disabling keep-alive")
            }
            selfMut = KA.Disabled
        }
    }

    public open fun idle() {
        var selfMut = this
        selfMut = KA.Idle
    }

    public open fun busy() {
        var selfMut = this
        selfMut = KA.Busy
    }

    public open fun disable() {
        var selfMut = this
        selfMut = KA.Disabled
    }

    public open fun status(): KA = this
}
