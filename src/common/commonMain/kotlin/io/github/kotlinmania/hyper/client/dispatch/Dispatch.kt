// port-lint: source client/dispatch.rs
package io.github.kotlinmania.hyper.client.dispatch

import io.github.kotlinmania.futurescore.Ready
import io.github.kotlinmania.hyper.error.Error
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.std.thread.functions.panicking
import io.github.kotlinmania.tokio.sync.mpsc.UnboundedReceiver
import io.github.kotlinmania.tokio.sync.mpsc.UnboundedSender
import io.github.kotlinmania.tokio.sync.mpsc.unboundedChannel
import io.github.kotlinmania.want.Giver
import io.github.kotlinmania.want.Taker
import io.github.kotlinmania.want.new

public typealias RetryPromise<T, U> = io.github.kotlinmania.tokio.sync.oneshot.Receiver<Result<U, TrySendError<T>>>

public typealias Promise<T> = io.github.kotlinmania.tokio.sync.oneshot.Receiver<Result<T, Error>>

/**
 * An error when calling `trySendRequest`.
 *
 * There is a possibility of an error occurring on a connection in-between the
 * time that a request is queued and when it is actually written to the IO
 * transport. If that happens, it is safe to return the request back to the
 * caller, as it was never fully sent.
 */
public open class TrySendError<T>(
    internal var error: Error,
    internal var message: T?,
) {
    override fun toString(): String = "TrySendError(error=$error, message=$message)"

    /**
     * Take the message from this error.
     *
     * The message will not always have been recovered. If an error occurs
     * after the message has been serialized onto the connection, it will not
     * be available here.
     */
    public open fun takeMessage(): T? = this.message.also { this.message = null }

    /**
     * Returns a reference to the recovered message.
     *
     * The message will not always have been recovered. If an error occurs
     * after the message has been serialized onto the connection, it will not
     * be available here.
     */
    public open fun message(): T? = this.message

    /**
     * Consumes this to return the inner error.
     */
    public open fun intoError(): Error = this.error

    /**
     * Returns a reference to the inner error.
     */
    public open fun error(): Error = this.error

    public companion object
}

public fun <T, U> channel(): Pair<Sender<T, U>, Receiver<T, U>> {
    val (tx, rx) = unboundedChannel()
    var (giver, taker) = new()
    // Seed with one want so the first request can be sent before the
    // receiver is polled; every request must consume a want
    taker.want()
    val tx1 = Sender(giver = giver, inner = tx)
    val rx1 = Receiver(inner = rx, taker = taker, wanting = true)
    return Pair(tx1, rx1)
}

/**
 * A bounded sender of requests and callbacks for when responses are ready.
 *
 * While the inner sender is unbounded, the Giver is used to determine
 * if the Receiver is ready for another request.
 */
public open class Sender<T, U> internal constructor(
    // Controls whether the sender is permitted to dispatch a request
    // Beyond the initial request, the Receiver only grants readiness once
    // the preceding request/response cycle has fully completed
    public var giver: Giver,
    innerCtorArg: UnboundedSender<Envelope<T, U>>,
) {
    // Capacity is enforced via the Giver
    public var inner: UnboundedSender<Envelope<T, U>> = innerCtorArg
        internal set

    public companion object {
        public operator fun <T, U> invoke(
            giver: Giver,
            inner: UnboundedSender<Envelope<T, U>>,
        ): Sender<T, U> = Sender<T, U>(
            giver = giver,
            innerCtorArg = inner,
        )
    }
}

public open class Receiver<T, U> internal constructor(
    innerCtorArg: UnboundedReceiver<Envelope<T, U>>,
    public var taker: Taker,
    // Tracks whether readiness (`want`) has already been granted for the next request
    public var wanting: Boolean,
) {
    public var inner: UnboundedReceiver<Envelope<T, U>> = innerCtorArg
        internal set

    public open fun pollRecv(cx: Context): Poll<Pair<T, Callback<T, U>>?> {
        if (!this.wanting) {
            this.taker.want()
            this.wanting = true
        }
        return when (val matchVal = this.inner.pollRecv(cx)) {
            is Poll.Ready -> {
                val (item) = matchVal
                this.wanting = false
                Poll.Ready(item.map({ env -> (env.first.take() ?: error("envelope not dropped")) }))
            }
            // Avoid re-signaling `want` here: the sender might have already claimed it
            // and enqueued a request, even if polling the channel returns `Pending`
            // due to Tokio's coop budget exhaustion or a concurrent send
            Poll.Pending -> Poll.Pending
        }
    }

    public open fun close() {
        this.taker.cancel()
        this.inner.close()
    }

    public open fun pollClose(cx: Context): Poll<Unit> {
        this.close()
        // A send that started before close may still be publishing its envelope.
        // Keep the receiver alive until all such envelopes have been canceled.
        while (Ready(this.inner.pollRecv(cx)) != null) {}
        return Poll.Ready(Unit)
    }

    public open fun drop() {
        // Notify the giver about the closure first, before dropping
        // the mpsc.Receiver.
        this.taker.cancel()
    }

    public companion object {
        public operator fun <T, U> invoke(
            inner: UnboundedReceiver<Envelope<T, U>>,
            taker: Taker,
            wanting: Boolean,
        ): Receiver<T, U> = Receiver<T, U>(
            innerCtorArg = inner,
            taker = taker,
            wanting = wanting,
        )
    }
}

public open class Envelope<T, U>(
    public var value: Pair<T, Callback<T, U>>?,
) : AutoCloseable {
    public var field0: Pair<T, Callback<T, U>>?
        get() = value
        set(v) {
            value = v
        }

    override fun close() {
        this.drop()
    }

    public open fun drop() {
        when (val matchVal = this.value.also { this.value = null }) {
            null -> {}
            else -> {
                val value = matchVal.first
                val cb = matchVal.second
                cb.send(Result.Err<U, TrySendError<T>>(TrySendError(error = Error.newCanceled().with("connection closed"), message = value)))
            }
        }
    }

    public companion object
}

public sealed class Callback<T, U> {
    public class Retry<T, U> internal constructor(valueCtorArg: io.github.kotlinmania.tokio.sync.oneshot.Sender<Result<U, TrySendError<T>>>?) : Callback<T, U>() {
        public var value: io.github.kotlinmania.tokio.sync.oneshot.Sender<Result<U, TrySendError<T>>>? = valueCtorArg
            internal set

        public operator fun component1(): io.github.kotlinmania.tokio.sync.oneshot.Sender<Result<U, TrySendError<T>>>? = this.value

        public fun copy(value: io.github.kotlinmania.tokio.sync.oneshot.Sender<Result<U, TrySendError<T>>>? = this.value): Retry<T, U> = Retry<T, U>(valueCtorArg = value)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Retry<*, *>) return false
            if (this.value != other.value) return false
            return true
        }

        override fun hashCode(): Int = (this.value?.hashCode() ?: 0)

        public companion object {
            public operator fun <T, U> invoke(
                value: io.github.kotlinmania.tokio.sync.oneshot.Sender<Result<U, TrySendError<T>>>?,
            ): Retry<T, U> = Retry<T, U>(
                valueCtorArg = value,
            )
        }
    }
    public class NoRetry<T, U> internal constructor(valueCtorArg: io.github.kotlinmania.tokio.sync.oneshot.Sender<Result<U, Error>>?) : Callback<T, U>() {
        public var value: io.github.kotlinmania.tokio.sync.oneshot.Sender<Result<U, Error>>? = valueCtorArg
            internal set

        public operator fun component1(): io.github.kotlinmania.tokio.sync.oneshot.Sender<Result<U, Error>>? = this.value

        public fun copy(value: io.github.kotlinmania.tokio.sync.oneshot.Sender<Result<U, Error>>? = this.value): NoRetry<T, U> = NoRetry<T, U>(valueCtorArg = value)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is NoRetry<*, *>) return false
            if (this.value != other.value) return false
            return true
        }

        override fun hashCode(): Int = (this.value?.hashCode() ?: 0)

        public companion object {
            public operator fun <T, U> invoke(
                value: io.github.kotlinmania.tokio.sync.oneshot.Sender<Result<U, Error>>?,
            ): NoRetry<T, U> = NoRetry<T, U>(
                valueCtorArg = value,
            )
        }
    }

    public open fun drop() {
        when (this) {
            is Callback.Retry<*, *> -> {
                var (tx) = this as Callback.Retry<T, U>
                try {
                    when (val matchVal = tx.also { tx = null }) {
                        null -> {}
                        else -> {
                            val tx1 = matchVal
                            tx1.send(Result.Err<U, TrySendError<T>>(TrySendError(error = dispatchGone(), message = null)))
                        }
                    }
                } finally {
                                    (this as Callback.Retry<T, U>).value = tx
                }
            }
            is Callback.NoRetry<*, *> -> {
                var (tx2) = this as Callback.NoRetry<T, U>
                try {
                    when (val matchVal1 = tx2.also { tx2 = null }) {
                        null -> {}
                        else -> {
                            val tx3 = matchVal1
                            tx3.send(Result.Err<U, TrySendError<T>>(dispatchGone()))
                        }
                    }
                } finally {
                                    (this as Callback.NoRetry<T, U>).value = tx2
                }
            }
        }
    }

    public open fun pollCanceled(cx: Context): Poll<Unit> =
        when {
            this is Callback.Retry<*, *> && (this as Callback.Retry<T, U>).value != null -> {
                val tx = this.value!!
                tx.pollClosed(cx)
            }
            this is Callback.NoRetry<*, *> && (this as Callback.NoRetry<T, U>).value != null -> {
                val tx1 = this.value!!
                tx1.pollClosed(cx)
            }
            else -> error("unreachable")
        }

    public open fun send(value: Result<U, TrySendError<T>>) {
        when (val matchVal = this) {
            is Callback.Retry<*, *> -> {
                var (tx) = matchVal as Callback.Retry<T, U>
                (tx.also { tx = null } ?: error("callback sender not dropped before send")).send(value)
                this = Callback.Retry(tx)
            }
            is Callback.NoRetry<*, *> -> {
                var (tx1) = matchVal as Callback.NoRetry<T, U>
                (tx1.also { tx1 = null } ?: error("callback sender not dropped before send")).send(value.mapErr({ e -> e.error }))
                this = Callback.NoRetry(tx1)
            }
        }
    }
}

internal fun dispatchGone(): Error {
    // Note(nox): What errors do we want here?
    return Error.newUserDispatchGone().with(
        if (panicking()) {
            "user code panicked"
        } else {
            "runtime dropped the dispatch task"
        },
    )
}
