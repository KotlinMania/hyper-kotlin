package io.github.kotlinmania.hyper.proto.h2

import io.github.kotlinmania.bytes.buf.bufimpl.Buf
import io.github.kotlinmania.h2.share.SendStream
import io.github.kotlinmania.h2.share.sendData
import io.github.kotlinmania.h2.share.sendReset
import io.github.kotlinmania.http.header.Connection
import io.github.kotlinmania.http.header.map.Entry
import io.github.kotlinmania.http.header.map.HeaderMap
import io.github.kotlinmania.httpbody.Body
import io.github.kotlinmania.hyper.error.Error
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

internal fun stripConnectionHeaders(headers: HeaderMap, kind: MessageKind) {
    for (header in CONNECTION_HEADERS) {
        if (headers.remove(header) != null) {}
    }
    when (val matchVal = headers.entry(Connection)) {
        is Entry.Occupied -> {
            val (entry) = matchVal
            // A `Connection` header may have a comma-separated list of names of other headers that
            // are meant for only this specific connection.
            //
            // Iterate these names and remove them as headers. Connection-specific headers are
            // forbidden in HTTP2, as that information has been moved into frame types of the h2
            // protocol.
            val (_, values) = entry.removeEntryMult()
            val values1 = values.collect()
            for (header1 in values1) {
                when (val matchVal1 = header1.toStr()) {
                    is Result.Ok -> {
                        val headerContents = matchVal1.okValue()
                        for (name in headerContents.split(',')) {
                            val name1 = name.trim()
                            headers.remove(name1)
                        }
                    }
                    else -> {}
                }
            }
        }
        else -> {}
    }
}

public fun <S> PipeToSendStream.Companion.new(stream: S, tx: SendStream<SendBuf<Data>>): PipeToSendStream<S> where S : Body = PipeToSendStream(bodyTx = tx, dataDone = false, bufferedData = null, stream = stream)

public fun <S> PipeToSendStream<S>.poll(cx: Context, fromErrorFn: (Any?) -> Error, newBodyWriteErrorFn: (Error) -> Any?): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> where S : Body {
    val me = this.project()
    while (true) {
        // Register for RST_STREAM notification while we wait for the next
        // body chunk or for send capacity, so the task wakes up if the
        // peer resets the stream.
        when (val matchVal = when (val tryResult = me.bodyTx.pollReset(cx).mapErr({ newBodyWriteErrorFn(it) })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }) {
            is Poll.Ready -> {
                val (reason) = matchVal
                return Poll.Ready(Result.Err(newBodyWriteErrorFn(io.github.kotlinmania.h2.codec.Error.from(reason))))
            }
            else -> {}
        }
        // If a previously-polled chunk is still waiting for stream-level
        // send capacity, drive that to completion before touching the
        // body again.
        if (me.bufferedData != null) {
            while (me.bodyTx.capacity() == 0) {
                run {
                    val matchVal1 = ready(me.bodyTx.pollCapacity(cx))
                    when {
                        matchVal1 != null && matchVal1 is Result.Ok && matchVal1.okValue() == 0 -> {}
                        matchVal1 != null && matchVal1 is Result.Ok -> {
                            break
                        }
                        matchVal1 != null && matchVal1 is Result.Err -> {
                            val e = matchVal1.errValue()
                            return Poll.Ready(Result.Err(newBodyWriteErrorFn(e)))
                        }
                        else -> {
                            // None means the stream is no longer in a
                            // streaming state, we either finished it
                            // somehow, or the remote reset us.
                            return Poll.Ready(Result.Err(newBodyWriteErrorFn("send stream capacity unexpectedly closed")))
                        }
                    }
                }
            }
            val peeked = (me.bufferedData.take() ?: error("checked is_some above"))
            val buf = SendBuf.Buf(peeked.data)
            when (val tryResult = me.bodyTx.sendData(buf, peeked.isEos).mapErr({ newBodyWriteErrorFn(it) })) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
            }
            if (peeked.isEos) {
                return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
            }
            continue
        }
        // Poll for the next body frame *before* reserving any connection
        // flow-control capacity. Reserving capacity speculatively (even a
        // single byte) pins that capacity on the connection-level window,
        // which can deadlock a second stream when talking to peers that
        // only emit WINDOW_UPDATE once their receive window is fully
        // exhausted. See #4003.
        when (val matchVal2 = ready(me.stream.asMut().pollFrame(cx))) {
            is Result.Ok -> {
                val frame = matchVal2.okValue()
                if (frame.isData()) {
                    val chunk = frame.intoData().unwrapOrElse({ error("unreachable") })
                    val isEos = me.stream.isEndStream()
                    val len = chunk.remaining()
                    if (len == 0) {
                        // Zero-length data frames need no capacity; send
                        // them straight through so trailing empty frames
                        // (e.g. an explicit end-of-stream marker) are
                        // delivered.
                        val buf1 = SendBuf.Buf(chunk)
                        when (val tryResult = me.bodyTx.sendData(buf1, isEos).mapErr({ newBodyWriteErrorFn(it) })) {
                            is Result.Ok<*, *> -> tryResult.okValue()
                            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                        }
                        if (isEos) {
                            return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                        }
                        continue
                    }
                    // Reserve a minimal claim on the connection-level
                    // flow-control window rather than the whole chunk. The
                    // chunk is already in hand, so this still cannot pin
                    // capacity against a body that never produces data
                    // (#4003), and h2 raises the request to the buffered
                    // length inside `sendData`, so the demand eventually
                    // signalled to the peer is unchanged. Claiming the full
                    // length up front instead makes every in-flight stream a
                    // heavyweight claimant while it waits, which is costly
                    // once the streams on a connection collectively demand
                    // more than the window the peer advertises. Stash the
                    // chunk in `self` so it survives the upcoming
                    // `pollCapacity` wait even if it returns
                    // `Poll.Pending`.
                    me.bodyTx.reserveCapacity(1)
                    me.bufferedData = Peeked(data = chunk, isEos = isEos)
                } else if (frame.isTrailers()) {
                    // no more DATA, so give any capacity back
                    me.bodyTx.reserveCapacity(0)
                    when (val tryResult = me.bodyTx.sendTrailers(frame.intoTrailers().unwrapOrElse({ error("unreachable") })).mapErr({ newBodyWriteErrorFn(it) })) {
                        is Result.Ok<*, *> -> tryResult.okValue()
                        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                    }
                    return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                } else {
                    // loop again
                }
            }
            is Result.Err -> {
                val e1 = matchVal2.errValue()
                return Poll.Ready(Result.Err(me.bodyTx.onUserErr(e1)))
            }
            null -> {
                // no more frames means we're done here
                // but at this point, we haven't sent an EOS DATA, or
                // any trailers, so send an empty EOS DATA.
                return Poll.Ready(me.bodyTx.sendEosFrame())
            }
        }
    }
}

public fun <B : Buf> SendStream<SendBuf<B>>.onUserErr(err: io.github.kotlinmania.rustlang.core.error.Error): Error {
    val err1 = Error.newUserBody(err)
    this.sendReset(err1.h2Reason())
    return err1
}

public fun <B : Buf> SendStream<SendBuf<B>>.sendEosFrame(): io.github.kotlinmania.hyper.error.Result<Unit> = this.sendData(SendBuf.None(), true).mapErr(Error::newBodyWrite)
