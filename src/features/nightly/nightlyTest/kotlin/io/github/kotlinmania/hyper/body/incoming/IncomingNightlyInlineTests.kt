// port-lint: tests body/incoming.rs
package io.github.kotlinmania.hyper.body.incoming

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.task.wake.Waker
import io.github.kotlinmania.test.Bencher
import io.github.kotlinmania.test.blackBox

internal fun benchChannelCreateAndDrop(b: Bencher) {
    b.iter({
        blackBox(Incoming.newChannel(DecodedLength.CHUNKED, false))
    })
}

internal fun benchChannelDataHandoff(b: Bencher) {
    var (tx, body) = Incoming.newChannel(DecodedLength.CHUNKED, false)
    val cx = Context.fromWaker(Waker.noop())
    b.iter({
        check(tx.pollReady(cx).isReady())
        tx.trySendData(Bytes.fromStatic("hello world".encodeToByteArray().map { it.toUByte() })).unwrap()
        val frame1 =
            run {
                val matchVal = Pin.new(body).pollFrame(cx)
                when {
                    matchVal is Poll.Ready && matchVal.value != null && matchVal.value is Result.Ok -> {
                        val frame = (matchVal.value!!).okValue()
                        frame
                    }
                    else -> {
                        val unexpected = matchVal
                        error("unexpected body poll: $unexpected")
                    }
                }
            }
        blackBox(frame1)
    })
}

internal fun benchChannelWantTransition(b: Bencher) {
    val cx = Context.fromWaker(Waker.noop())
    b.iter({
        var (tx, body) = Incoming.newChannel(DecodedLength.CHUNKED, true)
        check(tx.pollReady(cx).isPending())
        check(Pin.new(body).pollFrame(cx).isPending())
        check(tx.pollReady(cx).isReady())
        blackBox(Pair(tx, body))
    })
}
