// port-lint: tests body/chan.rs
package io.github.kotlinmania.hyper.body.chan

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.futuresutil.future.pollFn
import io.github.kotlinmania.http.header.map.HeaderMap
import io.github.kotlinmania.hyper.error.Error
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicUsize
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.fetchAdd
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.task.wake.Waker
import io.github.kotlinmania.rustlang.std.task.Wake

internal fun recv(rx: Receiver): Result<Bytes, Error>? = pollFn({ cx -> rx.pollNext(cx) })

public class ChanInlineTests {
    @kotlin.test.Test
    public fun errorQueuedBehindAcceptedData() {
        var (tx, rx) = channel(false)
        tx.trySendData(Bytes.fromStatic("data".encodeToByteArray().map { it.toUByte() })).unwrap()
        tx.sendError(Error.newIncomplete())
        drop(tx)
        check(recv(rx)!!.unwrap() == "data")
        check(recv(rx)!!.isErr())
        check(recv(rx) == null)
    }

    @kotlin.test.Test
    public fun trailersFollowDataClose() {
        var (tx, rx) = channel(false)
        val trailers = HeaderMap.new()
        trailers.insert("x-trailer", "value".parse().unwrap())
        tx.trySendTrailers(trailers).unwrap()
        drop(tx)
        check(recv(rx) == null)
        check(rx.takeTrailers()!!["x-trailer"] == "value")
    }

    @kotlin.test.Test
    public fun dropWakesOnlyAnOpenPeer() {
        DropWakesOnlyAnOpenPeerScope.run()
    }
}

private object DropWakesOnlyAnOpenPeerScope {
    public open class Count(
        public var value: AtomicUsize,
    ) : Wake {
        public var field0: AtomicUsize
            get() = value
            set(v) {
                value = v
            }

        public open fun wake() {
            this.value.fetchAdd(1, Ordering.Relaxed)
        }

        public companion object
    }

    internal fun run() {
        val count = Count(AtomicUsize.new(0))
        val waker = Waker.from(count.clone())
        val cx = Context.fromWaker(waker)
        val wakes = { count.first.load(Ordering.Relaxed) }
        // A receiver dropped after the sender does not wake the sender's stale waker.
        var (tx, rx) = channel(true)
        check(tx.pollReady(cx).isPending())
        drop(tx)
        drop(rx)
        check(wakes() == 0)
        // Nor does a sender dropped after the receiver.
        var (tx1, rx1) = channel(false)
        check(rx1.pollNext(cx).isPending())
        drop(rx1)
        drop(tx1)
        check(wakes() == 0)
        // An open peer is still woken to observe the close.
        var (tx2, rx2) = channel(true)
        check(tx2.pollReady(cx).isPending())
        drop(rx2)
        check(wakes() == 1)
        var (tx3, rx3) = channel(false)
        check(rx3.pollNext(cx).isPending())
        drop(tx3)
        check(wakes() == 2)
    }
}
