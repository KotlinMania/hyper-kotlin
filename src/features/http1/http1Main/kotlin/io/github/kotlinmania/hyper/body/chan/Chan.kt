// port-lint: source body/chan.rs
package io.github.kotlinmania.hyper.body.chan

import io.github.kotlinmania.atomicwaker.AtomicWaker
import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.http.header.map.HeaderMap
import io.github.kotlinmania.hyper.error.Error
import io.github.kotlinmania.rustlang.core.fmt.builders.debugTupleNew
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.std.sync.nonpoison.mutex.Mutex

public fun channel(wanter: Boolean): Pair<Sender, Receiver> {
    val shared = Shared(state = Mutex.new(State(item = null, pendingError = null, trailers = null, senderOpen = true, receiverOpen = true, want = !wanter)), senderWaker = AtomicWaker.new(), receiverWaker = AtomicWaker.new())
    return Pair(Sender(shared = shared, trailersSent = false), Receiver(shared = shared, terminated = false))
}

public open class Sender(
    public var shared: Shared,
    public var trailersSent: Boolean,
) : AutoCloseable {
    override fun close() {
        this.drop()
    }

    public open fun pollReady(cx: Context): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> {
        this.shared.senderWaker.register(cx.waker())
        val state = this.shared.state.lock().deref().panicIfPoisoned()
        return if (!state.receiverOpen) {
            Poll.Ready(Result.Err(Error.newClosed()))
        } else if (state.want && state.item == null && state.pendingError == null) {
            Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        } else {
            Poll.Pending
        }
    }

    public open fun trySendData(chunk: Bytes): Result<Unit, Bytes> {
        val state = this.shared.state.lock().deref().panicIfPoisoned()
        if (!state.receiverOpen || !state.want || state.item != null || state.pendingError != null) {
            return Result.Err<Unit, Bytes>(chunk)
        }
        state.item = Result.Ok<Unit, Bytes>(chunk)
        drop(state)
        this.shared.receiverWaker.wake()
        return Result.Ok<Unit, Bytes>(Unit)
    }

    public open fun trySendTrailers(trailers: HeaderMap): Result<Unit, HeaderMap?> {
        if (this.trailersSent) {
            return Result.Err<Unit, HeaderMap?>(null)
        }
        this.trailersSent = true
        val state = this.shared.state.lock().deref().panicIfPoisoned()
        if (!state.receiverOpen) {
            return Result.Err<Unit, HeaderMap?>(trailers)
        }
        state.trailers = trailers
        drop(state)
        this.shared.receiverWaker.wake()
        return Result.Ok<Unit, HeaderMap?>(Unit)
    }

    public open fun sendTrailers(trailers: HeaderMap): io.github.kotlinmania.hyper.error.Result<Unit> = this.trySendTrailers(trailers).mapErr({ Error.newClosed() })

    public open fun sendError(err: Error) {
        val state = this.shared.state.lock().deref().panicIfPoisoned()
        if (!state.receiverOpen) {
            return
        }
        if (state.item == null) {
            state.item = Result.Err(err)
        } else if (state.pendingError == null) {
            state.pendingError = err
        }
        drop(state)
        this.shared.receiverWaker.wake()
    }

    public open fun isClosed(): Boolean = !this.shared.state.lock().deref().panicIfPoisoned().receiverOpen

    public open fun drop() {
        val state = this.shared.state.lock().deref().panicIfPoisoned()
        state.senderOpen = false
        val receiverOpen = state.receiverOpen
        drop(state)
        if (receiverOpen) {
            this.shared.receiverWaker.wake()
        }
    }

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        if (this.isClosed()) {
            run {
                debugTupleNew(f, "Sender").field("Closed").finish()
                Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
            }
        } else {
            run {
                debugTupleNew(f, "Sender").field("Open").finish()
                Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
            }
        }

    public companion object
}

public open class Receiver(
    public var shared: Shared,
    public var terminated: Boolean,
) : AutoCloseable {
    override fun close() {
        this.drop()
    }

    public open fun pollNext(cx: Context): Poll<Result<Bytes, Error>?> {
        if (this.terminated) {
            return Poll.Ready(null)
        }
        this.shared.receiverWaker.register(cx.waker())
        val state = this.shared.state.lock().deref().panicIfPoisoned()
        val wakeSender =
            if (!state.want) {
                state.want = true
                true
            } else {
                false
            }
        when (val matchVal = state.item.also { state.item = null }) {
            null -> {}
            else -> {
                val item = matchVal
                drop(state)
                this.shared.senderWaker.wake()
                return Poll.Ready(item)
            }
        }
        when (val matchVal1 = state.pendingError.also { state.pendingError = null }) {
            null -> {}
            else -> {
                val err = matchVal1
                drop(state)
                if (wakeSender) {
                    this.shared.senderWaker.wake()
                }
                return Poll.Ready(Result.Err(err))
            }
        }
        val senderOpen = state.senderOpen
        drop(state)
        if (wakeSender) {
            this.shared.senderWaker.wake()
        }
        return if (senderOpen) {
            Poll.Pending
        } else {
            this.terminated = true
            Poll.Ready(null)
        }
    }

    public open fun takeTrailers(): HeaderMap? {
        check(this.terminated) { "data channel still open before trailers" }
        val state = this.shared.state.lock().deref().panicIfPoisoned()
        return state.trailers.also { state.trailers = null }
    }

    public open fun drop() {
        val state = this.shared.state.lock().deref().panicIfPoisoned()
        state.receiverOpen = false
        val senderOpen = state.senderOpen
        drop(state)
        if (senderOpen) {
            this.shared.senderWaker.wake()
        }
    }

    public companion object
}

public open class Shared internal constructor(
    stateCtorArg: Mutex<State>,
    public var senderWaker: AtomicWaker,
    public var receiverWaker: AtomicWaker,
) {
    public var state: Mutex<State> = stateCtorArg
        internal set

    public companion object {
        public operator fun invoke(
            state: Mutex<State>,
            senderWaker: AtomicWaker,
            receiverWaker: AtomicWaker,
        ): Shared = Shared(
            stateCtorArg = state,
            senderWaker = senderWaker,
            receiverWaker = receiverWaker,
        )
    }
}

public open class State internal constructor(
    itemCtorArg: Result<Bytes, Error>?,
    // An error must not displace data which was already accepted. The old
    // mpsc channel achieved this by sending the error from a cloned sender.
    public var pendingError: Error?,
    public var trailers: HeaderMap?,
    public var senderOpen: Boolean,
    public var receiverOpen: Boolean,
    public var want: Boolean,
) {
    public var item: Result<Bytes, Error>? = itemCtorArg
        internal set

    public companion object {
        public operator fun invoke(
            item: Result<Bytes, Error>?,
            pendingError: Error?,
            trailers: HeaderMap?,
            senderOpen: Boolean,
            receiverOpen: Boolean,
            want: Boolean,
        ): State = State(
            itemCtorArg = item,
            pendingError = pendingError,
            trailers = trailers,
            senderOpen = senderOpen,
            receiverOpen = receiverOpen,
            want = want,
        )
    }
}
