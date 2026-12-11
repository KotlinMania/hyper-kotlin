// port-lint: source proto/h2/upgrade.rs
package io.github.kotlinmania.hyper.proto.h2.upgrade

import io.github.kotlinmania.bytes.buf.bufimpl.Buf
import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.futureschannel.mpsc
import io.github.kotlinmania.futureschannel.mpsc.channel
import io.github.kotlinmania.futureschannel.oneshot
import io.github.kotlinmania.futurescore.Ready
import io.github.kotlinmania.futurescore.Stream
import io.github.kotlinmania.h2.frame.reason.Reason
import io.github.kotlinmania.h2.share.RecvStream
import io.github.kotlinmania.h2.share.SendStream
import io.github.kotlinmania.hyper.client.dispatch.Receiver
import io.github.kotlinmania.hyper.client.dispatch.Sender
import io.github.kotlinmania.hyper.error.Error
import io.github.kotlinmania.hyper.proto.h2.SendBuf
import io.github.kotlinmania.hyper.proto.h2.ping.Recorder
import io.github.kotlinmania.hyper.rt.io.Read
import io.github.kotlinmania.hyper.rt.io.ReadBufCursor
import io.github.kotlinmania.hyper.rt.io.Write
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.alloc.io.error.new
import io.github.kotlinmania.rustlang.core.io.cursor.Cursor
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.tracing.trace

public fun <B> pair(sendStream: SendStream<SendBuf<B>>, recvStream: RecvStream, ping: Recorder): Pair<H2Upgraded, UpgradedSendStreamTask<B>> {
    val (tx, rx) = channel(1)
    val (errorTx, errorRx) = io.github.kotlinmania.futureschannel.oneshot.channel()
    return Pair(H2Upgraded(sendStream = UpgradedSendStreamBridge(tx = tx, errorRx = errorRx), recvStream = recvStream, ping = ping, buf = Bytes.new()), UpgradedSendStreamTask(h2Tx = sendStream, rx = rx, buffered = null, errorTx = errorTx))
}

public open class H2Upgraded(
    public var ping: Recorder,
    public var sendStream: UpgradedSendStreamBridge,
    public var recvStream: RecvStream,
    public var buf: Bytes,
) : Read,
    Write {
    public override fun byRef(): H2Upgraded = this

    // ===== impl H2Upgraded =====
    public override fun pollRead(cx: Context, buf: ReadBufCursor): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> {
        if (this.buf.isEmpty()) {
            this.buf = run loopBlock0@{
                while (true) {
                    run {
                        val matchVal = ready(this.recvStream.pollData(cx))
                        when {
                            matchVal == null -> {
                                return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                            }
                            matchVal != null && matchVal is Result.Ok && matchVal.okValue().isEmpty() && !this.recvStream.isEndStream() -> {}
                            matchVal != null && matchVal is Result.Ok -> {
                                val buf1 = matchVal.okValue()
                                this.ping.recordData(buf1.len())
                                return@loopBlock0 buf1
                            }
                            else -> {
                                val e = matchVal.errValue()
                                return Poll.Ready(when (e.reason()) {
                                    Reason.NO_ERROR, Reason.CANCEL -> Result.Ok<Unit, Any?>(Unit)
                                    Reason.STREAM_CLOSED -> {
                                        Result.Err(io.github.kotlinmania.rustlang.core.io.error.Error.new(ErrorKind.BrokenPipe, e))
                                    }
                                    else -> Result.Err(h2ToIoError(e))
                                })
                            }
                        }
                    }
                }
                error("unreachable")
            }
        }
        val cnt = minOf(this.buf.len(), buf.remaining())
        buf.putSlice(this.buf[0 until cnt])
        this.buf.advance(cnt)
        this.recvStream.flowControl().releaseCapacity(cnt)
        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    }

    public override fun pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, io.github.kotlinmania.rustlang.core.io.error.Error>> {
        if (buf.isEmpty()) {
            return Poll.Ready(Result.Ok(0))
        }
        run {
            val matchVal = this.sendStream.tx.pollReady(cx)
            when {
                matchVal is Poll.Ready && matchVal.value is Result.Ok -> {}
                matchVal is Poll.Ready && matchVal.value is Result.Err -> {
                    // if the task dropped, check if there was an error
                    // otherwise i guess its a broken pipe
                    return run {
                        val matchVal1 = Pin.new(this.sendStream.errorRx).poll(cx)
                        when {
                            matchVal1 is Poll.Ready && matchVal1.value is Result.Ok -> {
                                val reason = matchVal1.value.okValue()
                                Poll.Ready(Result.Err(ioError(reason)))
                            }
                            matchVal1 is Poll.Ready && matchVal1.value is Result.Err -> {
                                Poll.Ready(Result.Err(ErrorKind.BrokenPipe.into()))
                            }
                            else -> Poll.Pending
                        }
                    }
                }
                else -> {
                    return Poll.Pending
                }
            }
        }
        val n = buf.size
        return run {
            val matchVal2 = this.sendStream.tx.startSend(Cursor.new(buf.into()))
            when (matchVal2) { is Result.Ok<*, *> -> {
                Poll.Ready(Result.Ok(n))
            }; is Result.Err<*, *> -> {
                val taskDropped = matchVal2.errValue()
                // if the task dropped, check if there was an error
                // otherwise i guess its a broken pipe
                run {
                    val matchVal3 = Pin.new(this.sendStream.errorRx).poll(cx)
                    when {
                        matchVal3 is Poll.Ready && matchVal3.value is Result.Ok -> {
                            val reason1 = matchVal3.value.okValue()
                            Poll.Ready(Result.Err(ioError(reason1)))
                        }
                        matchVal3 is Poll.Ready && matchVal3.value is Result.Err -> {
                            Poll.Ready(Result.Err(ErrorKind.BrokenPipe.into()))
                        }
                        else -> Poll.Pending
                    }
                }
            } }
        }
    }

    public override fun pollFlush(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> =
        run {
            val matchVal = this.sendStream.tx.pollReady(cx)
            when {
                matchVal is Poll.Ready && matchVal.value is Result.Ok -> Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                matchVal is Poll.Ready && matchVal.value is Result.Err -> {
                    // if the task dropped, check if there was an error
                    // otherwise it was a clean close
                    run {
                        val matchVal1 = Pin.new(this.sendStream.errorRx).poll(cx)
                        when {
                            matchVal1 is Poll.Ready && matchVal1.value is Result.Ok -> {
                                val reason = matchVal1.value.okValue()
                                Poll.Ready(Result.Err(ioError(reason)))
                            }
                            matchVal1 is Poll.Ready && matchVal1.value is Result.Err -> Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                            else -> Poll.Pending
                        }
                    }
                }
                else -> Poll.Pending
            }
        }

    public override fun pollShutdown(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> {
        this.sendStream.tx.closeChannel()
        return run {
            val matchVal = Pin.new(this.sendStream.errorRx).poll(cx)
            when {
                matchVal is Poll.Ready && matchVal.value is Result.Ok -> {
                    val reason = matchVal.value.okValue()
                    Poll.Ready(Result.Err(ioError(reason)))
                }
                matchVal is Poll.Ready && matchVal.value is Result.Err -> Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                else -> Poll.Pending
            }
        }
    }

    public companion object
}

public open class UpgradedSendStreamBridge internal constructor(
    txCtorArg: io.github.kotlinmania.futureschannel.mpsc.Sender<Cursor<List<UByte>>>,
    errorRxCtorArg: io.github.kotlinmania.futureschannel.oneshot.Receiver<Error>,
) {
    public var tx: io.github.kotlinmania.futureschannel.mpsc.Sender<Cursor<List<UByte>>> = txCtorArg
        internal set

    public var errorRx: io.github.kotlinmania.futureschannel.oneshot.Receiver<Error> = errorRxCtorArg
        internal set

    public companion object {
        public operator fun invoke(
            tx: io.github.kotlinmania.futureschannel.mpsc.Sender<Cursor<List<UByte>>>,
            errorRx: io.github.kotlinmania.futureschannel.oneshot.Receiver<Error>,
        ): UpgradedSendStreamBridge = UpgradedSendStreamBridge(
            txCtorArg = tx,
            errorRxCtorArg = errorRx,
        )
    }
}

// ===== impl UpgradedSendStreamTask =====
public fun <B> UpgradedSendStreamTask<B>.tick(cx: Context): Poll<Result<Unit, Error>> where B : Buf {
    val me = this.project()
    // this is a manual `select()` over 3 "futures", so we always need
    // to be sure they are ready and/or we are waiting notification of
    // one of the sides hanging up, so the task doesn't live around
    // longer than it's meant to.
    while (true) {
        run {
            val matchVal = me.h2Tx.pollReset(cx)
            when {
                matchVal is Poll.Ready && matchVal.value is Result.Ok -> {
                    val reason = matchVal.value.okValue()
                    run {
                        trace("stream received RST_STREAM: {:?}", reason)
                    }
                    return Poll.Ready(Result.Err(Error.newBodyWrite(io.github.kotlinmania.h2.codec.Error.from(reason))))
                }
                matchVal is Poll.Ready && matchVal.value is Result.Err -> {
                    val err = matchVal.value.errValue()
                    return Poll.Ready(Result.Err(Error.newBodyWrite(err)))
                }
                else -> Unit
            }
        }
        // A write taken from the mpsc receiver waits here for h2 capacity,
        // and the next one isn't pulled until it has been handed to h2, so
        // the writer still sees h2 backpressure.
        if (me.buffered != null) {
            // pollCapacity oddly needs a loop
            while (me.h2Tx.capacity() == 0) {
                run {
                    val matchVal1 = ready(me.h2Tx.pollCapacity(cx))
                    when {
                        matchVal1 != null && matchVal1 is Result.Ok && matchVal1.okValue() == 0 -> {}
                        matchVal1 != null && matchVal1 is Result.Ok -> {
                            break
                        }
                        matchVal1 != null && matchVal1 is Result.Err -> {
                            val e = matchVal1.errValue()
                            return Poll.Ready(Result.Err(Error.newBodyWrite(e)))
                        }
                        else -> {
                            // None means the stream is no longer in a
                            // streaming state, we either finished it
                            // somehow, or the remote reset us.
                            return Poll.Ready(Result.Err(Error.newBodyWrite("send stream capacity unexpectedly closed")))
                        }
                    }
                }
            }
            val cursor = (me.buffered.take() ?: error("checked is_some above"))
            when (val tryResult = me.h2Tx.sendData(SendBuf.Cursor(cursor), false).mapErr(Error::newBodyWrite)) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
            }
            continue
        }
        run {
            val matchVal2 = me.rx.asMut().pollNext(cx)
            when {
                matchVal2 is Poll.Ready && matchVal2.value != null -> {
                    val cursor1 = matchVal2.value!!
                    // Only reserve capacity once there is something to send.
                    // Reserving while idle, even a single byte, pins that
                    // capacity on the connection-level window (#4003). As in
                    // `PipeToSendStream`, h2 raises the request to the
                    // buffered length inside `sendData`.
                    me.h2Tx.reserveCapacity(1)
                    me.buffered = cursor1
                }
                matchVal2 is Poll.Ready && matchVal2.value == null -> {
                    when (val tryResult = me.h2Tx.sendData(SendBuf.None(), true).mapErr(Error::newBodyWrite)) {
                        is Result.Ok<*, *> -> tryResult.okValue()
                        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                    }
                    return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                }
                else -> {
                    return Poll.Pending
                }
            }
        }
    }
}

public fun <B> UpgradedSendStreamTask<B>.poll(cx: Context): Poll<Unit> where B : Buf =
    run {
        val matchVal = this.asMut().tick(cx)
        when {
            matchVal is Poll.Ready && matchVal.value is Result.Ok -> Poll.Ready(Unit)
            matchVal is Poll.Ready && matchVal.value is Result.Err -> {
                val err = matchVal.value.errValue()
                when (val matchVal1 = this.errorTx.also { this.errorTx = null }) {
                    null -> {}
                    else -> {
                        val tx = matchVal1
                        tx.send(err)
                    }
                }
                Poll.Ready(Unit)
            }
            else -> Poll.Pending
        }
    }

internal fun ioError(e: Error): io.github.kotlinmania.rustlang.core.io.error.Error = io.github.kotlinmania.rustlang.core.io.error.Error.new(ErrorKind.Other, e)

internal fun h2ToIoError(e: io.github.kotlinmania.h2.codec.Error): io.github.kotlinmania.rustlang.core.io.error.Error =
    if (e.isIo()) {
        e.intoIo().expect("h2 error reported io cause without an underlying io error")
    } else {
        io.github.kotlinmania.rustlang.core.io.error.Error.new(ErrorKind.Other, e)
    }
