// port-lint: source proto/h2/ping.rs
package io.github.kotlinmania.hyper.proto.h2.ping

import io.github.kotlinmania.h2.share.Ping
import io.github.kotlinmania.h2.share.PingPong
import io.github.kotlinmania.hyper.common.time.Time
import io.github.kotlinmania.hyper.error.Error
import io.github.kotlinmania.hyper.error.Kind
import io.github.kotlinmania.hyper.error.TimedOut
import io.github.kotlinmania.hyper.proto.h1.io.reset
import io.github.kotlinmania.hyper.rt.timer.Sleep
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.rustlang.std.sync.nonpoison.mutex.Mutex
import io.github.kotlinmania.rustlang.std.time.Instant
import io.github.kotlinmania.tracing.debug
import io.github.kotlinmania.tracing.trace

// HTTP2 Ping usage.
//
// hyper uses HTTP2 pings for two purposes:
//
// 1. Adaptive flow control using BDP
// 2. Connection keep-alive
//
// Both cases are optional.
//
// # BDP Algorithm
//
// 1. When receiving a DATA frame, if a BDP ping isn't outstanding:
//    1a. Record current time.
//    1b. Send a BDP ping.
// 2. Increment the number of received bytes.
// 3. When the BDP ping ack is received:
//    3a. Record duration from sent time.
//    3b. Merge RTT with a running average.
//    3c. Calculate bdp as bytes/rtt.
//    3d. If bdp is over 2/3 max, set new max to bdp and update windows.

public typealias WindowSize = UInt

public fun disabled(): Recorder = Recorder(shared = null)

public fun channel(pingPong: PingPong, config: Config, timer: Time): Pair<Recorder, Ponger> {
    check(config.isEnabled()) { "ping channel requires bdp or keep-alive config" }
    val bdp = config.bdpInitialWindow?.let({ wnd -> Bdp(bdp = wnd, maxBandwidth = 0.0, rtt = 0.0, pingDelay = Duration.fromMillis(100uL), stableCount = 0u) })
    val now = timer.now()
    val (bytes, nextBdpAt) =
        if (bdp != null) {
            Pair(0, now)
        } else {
            Pair(null, null)
        }
    val keepAlive = config.keepAliveInterval?.let({ interval -> KeepAlive(interval = interval, timeout = config.keepAliveTimeout, whileIdle = config.keepAliveWhileIdle, sleep = timer.sleep(interval), state = KeepAliveState.Init, timer = timer.clone()) })
    val lastReadAt = keepAlive?.let({ now })
    val shared = Mutex.new(Shared(bytes = bytes, lastReadAt = lastReadAt, isKeepAliveTimedOut = false, pingPong = pingPong, pingSentAt = null, nextBdpAt = nextBdpAt, timer = timer))
    return Pair(Recorder(shared = shared.clone()), Ponger(bdp = bdp, keepAlive = keepAlive, shared = shared))
}

public open class Config(
    public var bdpInitialWindow: WindowSize?,
    /**
     * If no frames are received in this amount of time, a PING frame is sent.
     */
    public var keepAliveInterval: Duration?,
    /**
     * After sending a keepalive PING, the connection will be closed if
     * a pong is not received in this amount of time.
     */
    public var keepAliveTimeout: Duration,
    /**
     * If true, sends pings even when there are no active streams.
     */
    public var keepAliveWhileIdle: Boolean,
) {
    public open fun clone(): Config = Config(bdpInitialWindow, keepAliveInterval, keepAliveTimeout, keepAliveWhileIdle)

    // ===== impl Config =====
    public open fun isEnabled(): Boolean = this.bdpInitialWindow != null || this.keepAliveInterval != null

    public companion object
}

public open class Recorder internal constructor(
    sharedCtorArg: Mutex<Shared>?,
) {
    public var shared: Mutex<Shared>? = sharedCtorArg
        internal set

    public open fun clone(): Recorder = Recorder(shared)

    // ===== impl Recorder =====
    public open fun recordData(len: Int) {
        val shared1 =
            when (val matchVal = this.shared) {
                null -> {
                    return
                }
                else -> {
                    val shared = matchVal
                    shared
                }
            }
        val locked = shared1.lock().deref().panicIfPoisoned()
        locked.updateLastReadAt()
        // are we ready to send another bdp ping?
        // if not, we don't need to record bytes either
        when (val matchVal1 = locked.nextBdpAt) {
            null -> {}
            else -> {
                val nextBdpAt = matchVal1
                if (locked.timer.now() < nextBdpAt) {
                    return
                } else {
                    locked.nextBdpAt = null
                }
            }
        }
        when (val matchVal2 = locked.bytes) {
            null -> {
                // no need to send bdp ping if bdp is disabled
                return
            }
            else -> {
                val bytes = matchVal2
                bytes += len
            }
        }
        if (!locked.isPingSent()) {
            locked.sendPing()
        }
    }

    public open fun recordNonData() {
        val shared1 =
            when (val matchVal = this.shared) {
                null -> {
                    return
                }
                else -> {
                    val shared = matchVal
                    shared
                }
            }
        val locked = shared1.lock().deref().panicIfPoisoned()
        locked.updateLastReadAt()
    }

    public open fun ensureNotTimedOut(): io.github.kotlinmania.hyper.error.Result<Unit> {
        when (val matchVal = this.shared) {
            null -> {}
            else -> {
                val shared = matchVal
                val locked = shared.lock().deref().panicIfPoisoned()
                if (locked.isKeepAliveTimedOut) {
                    return Result.Err(KeepAliveTimedOut().crateError())
                }
            }
        }
        // else
        return Result.Ok(Unit)
    }

    public companion object {
        public operator fun invoke(
            shared: Mutex<Shared>?,
        ): Recorder = Recorder(
            sharedCtorArg = shared,
        )
    }
}

public open class Ponger internal constructor(
    public var bdp: Bdp?,
    public var keepAlive: KeepAlive?,
    sharedCtorArg: Mutex<Shared>,
) {
    public var shared: Mutex<Shared> = sharedCtorArg
        internal set

    // ===== impl Ponger =====
    public open fun poll(cx: Context): Poll<Ponged> {
        val locked = this.shared.lock().deref().panicIfPoisoned()
        val now = locked.timer.now()
        // hoping this is fine to move within the lock
        val isIdle = this.isIdle()
        when (val matchVal = this.keepAlive) {
            null -> {}
            else -> {
                val ka = matchVal
                ka.maybeSchedule(isIdle, locked)
                ka.maybePing(cx, isIdle, locked)
            }
        }
        if (!locked.isPingSent()) {
            // Note: this doesn't register a waker...?
            return Poll.Pending
        }
        run {
            val matchVal1 = locked.pingPong.pollPong(cx)
            when {
                matchVal1 is Poll.Ready && matchVal1.value is Result.Ok -> {
                    val start = locked.pingSentAt.expect("pong received implies ping_sent_at")
                    locked.pingSentAt = null
                    val rtt = now - start
                    when (val matchVal2 = this.keepAlive) {
                        null -> {}
                        else -> {
                            val ka1 = matchVal2
                            locked.updateLastReadAt()
                            ka1.maybeSchedule(isIdle, locked)
                            ka1.maybePing(cx, isIdle, locked)
                        }
                    }
                    when (val matchVal3 = this.bdp) {
                        null -> {}
                        else -> {
                            val bdp = matchVal3
                            val bytes = locked.bytes.expect("bdp enabled implies bytes")
                            locked.bytes = 0
                            val update = bdp.calculate(bytes, rtt)
                            locked.nextBdpAt = now + bdp.pingDelay
                            if (update != null) {
                                val update1 = update
                                return Poll.Ready(Ponged.SizeUpdate(update1))
                            }
                        }
                    }
                }
                matchVal1 is Poll.Ready && matchVal1.value is Result.Err -> {
                    val e = matchVal1.value.errValue()
                    run {
                        debug("pong error: {}", e)
                    }
                }
                else -> {
                    when (val matchVal4 = this.keepAlive) {
                        null -> {}
                        else -> {
                            val ka2 = matchVal4
                            run {
                                val matchVal5 = ka2.maybeTimeout(cx)
                                if (matchVal5 is Result.Err && matchVal5.errValue() is KeepAliveTimedOut) {
                                    this.keepAlive = null
                                    locked.isKeepAliveTimedOut = true
                                    return Poll.Ready(Ponged.KeepAliveTimedOut)
                                }
                            }
                        }
                    }
                }
            }
        }
        // Note: this doesn't register a waker...?
        return Poll.Pending
    }

    public open fun isIdle(): Boolean = Arc.strongCount(this.shared) <= 2

    public companion object {
        public operator fun invoke(
            bdp: Bdp?,
            keepAlive: KeepAlive?,
            shared: Mutex<Shared>,
        ): Ponger = Ponger(
            bdp = bdp,
            keepAlive = keepAlive,
            sharedCtorArg = shared,
        )
    }
}

public open class Shared(
    public var pingPong: PingPong,
    public var pingSentAt: Instant?,
    // bdp
    /**
     * If `Some`, bdp is enabled, and this tracks how many bytes have been
     * read during the current sample.
     */
    public var bytes: Int?,
    /**
     * We delay a variable amount of time between BDP pings. This allows us
     * to send less pings as the bandwidth stabilizes.
     */
    public var nextBdpAt: Instant?,
    // keep-alive
    /**
     * If `Some`, keep-alive is enabled, and the Instant is how long ago
     * the connection read the last frame.
     */
    internal var lastReadAt: Instant?,
    public var isKeepAliveTimedOut: Boolean,
    public var timer: Time,
) {
    // ===== impl Shared =====
    public open fun sendPing() {
        run {
            val matchVal = this.pingPong.sendPing(Ping.opaque())
            when (matchVal) { is Result.Ok<*, *> -> {
                this.pingSentAt = this.timer.now()
                run {
                    trace("sent ping")
                }
            }; is Result.Err<*, *> -> {
                val err = matchVal.errValue()
                run {
                    debug("error sending ping: {}", err)
                }
            } }
        }
    }

    public open fun isPingSent(): Boolean = this.pingSentAt != null

    public open fun updateLastReadAt() {
        if (this.lastReadAt != null) {
            this.lastReadAt = this.timer.now()
        }
    }

    public open fun lastReadAt(): Instant = (this.lastReadAt ?: error("keep_alive expects last_read_at"))

    public companion object
}

public open class Bdp(
    /**
     * Current BDP in bytes.
     */
    public var bdp: UInt,
    /**
     * Largest bandwidth we've seen so far.
     */
    public var maxBandwidth: Double,
    /**
     * Round trip time in seconds.
     */
    public var rtt: Double,
    /**
     * Delay the next ping by this amount.
     *
     * This will change depending on how stable the current bandwidth is.
     */
    public var pingDelay: Duration,
    /**
     * The count of ping round trips where BDP has stayed the same.
     */
    public var stableCount: UInt,
) {
    public open fun calculate(bytes: Int, rtt: Duration): WindowSize? {
        // No need to do any math if we're at the limit.
        if (this.bdp == BDP_LIMIT) {
            this.stabilizeDelay()
            return null
        }
        // average the rtt
        val rtt1 = seconds(rtt)
        if (this.rtt == 0.0) {
            // First sample means rtt is first rtt.
            this.rtt = rtt1
        } else {
            // Weigh this rtt as 1/8 for a moving average.
            this.rtt += (rtt1 - this.rtt) * 0.125
        }
        // calculate the current bandwidth
        val bw = (bytes.toDouble()) / (this.rtt * 1.5)
        if (bw < this.maxBandwidth) {
            // not a faster bandwidth, so don't update
            this.stabilizeDelay()
            return null
        } else {
            this.maxBandwidth = bw
        }
        // if the current `bytes` sample is at least 2/3 the previous
        // bdp, increase to double the current sample.
        return if (bytes >= this.bdp.toInt() * 2 / 3) {
            this.bdp = WindowSize.tryFrom(minOf((bytes * 2), BDP_LIMIT.toInt())).unwrapOr(BDP_LIMIT)
            this.stableCount = 0u
            this.pingDelay /= 2
            this.bdp
        } else {
            this.stabilizeDelay()
            null
        }
    }

    public open fun stabilizeDelay() {
        if (this.pingDelay < Duration.fromSecs(10uL)) {
            this.stableCount += 1u
            if (this.stableCount >= 2u) {
                this.pingDelay *= 4
                this.stableCount = 0u
            }
        }
    }

    public companion object
}

public open class KeepAlive internal constructor(
    /**
     * If no frames are received in this amount of time, a PING frame is sent.
     */
    public var interval: Duration,
    /**
     * After sending a keepalive PING, the connection will be closed if
     * a pong is not received in this amount of time.
     */
    public var timeout: Duration,
    /**
     * If true, sends pings even when there are no active streams.
     */
    public var whileIdle: Boolean,
    public var state: KeepAliveState,
    sleepCtorArg: Pin<Sleep>,
    public var timer: Time,
) {
    public var sleep: Pin<Sleep> = sleepCtorArg
        internal set

    // ===== impl KeepAlive =====
    public open fun maybeSchedule(isIdle: Boolean, shared: Shared) {
        when (this.state) {
            KeepAliveState.Init -> {
                if (!this.whileIdle && isIdle) {
                    return
                }
                this.schedule(shared)
            }
            KeepAliveState.PingSent -> {
                if (shared.isPingSent()) {
                    return
                }
                this.schedule(shared)
            }
            is KeepAliveState.Scheduled -> Unit
        }
    }

    public open fun schedule(shared: Shared) {
        val interval = shared.lastReadAt() + this.interval
        this.state = KeepAliveState.Scheduled(interval)
        this.timer.reset(this.sleep, interval)
    }

    public open fun maybePing(cx: Context, isIdle: Boolean, shared: Shared) {
        when (val matchVal = this.state) {
            is KeepAliveState.Scheduled -> {
                val (at) = matchVal
                if (Pin.new(this.sleep).poll(cx).isPending()) {
                    return
                }
                // check if we've received a frame while we were scheduled
                if (shared.lastReadAt() + this.interval > at) {
                    this.state = KeepAliveState.Init
                    cx.waker().wakeByRef()
                    // schedule us again
                    return
                }
                if (!this.whileIdle && isIdle) {
                    return
                }
                run {
                    trace("keep-alive interval ({:?}) reached", this.interval)
                }
                shared.sendPing()
                this.state = KeepAliveState.PingSent
                val timeout = this.timer.now() + this.timeout
                this.timer.reset(this.sleep, timeout)
            }
            KeepAliveState.Init, KeepAliveState.PingSent -> Unit
        }
    }

    public open fun maybeTimeout(cx: Context): Result<Unit, KeepAliveTimedOut> {
        return when (this.state) {
            KeepAliveState.PingSent -> {
                if (Pin.new(this.sleep).poll(cx).isPending()) {
                    return Result.Ok<Unit, KeepAliveTimedOut>(Unit)
                }
                Result.Err<Unit, KeepAliveTimedOut>(KeepAliveTimedOut())
            }
            KeepAliveState.Init -> Result.Ok<Unit, KeepAliveTimedOut>(Unit)
            is KeepAliveState.Scheduled -> Result.Ok<Unit, KeepAliveTimedOut>(Unit)
        }
    }

    public companion object {
        public operator fun invoke(
            interval: Duration,
            timeout: Duration,
            whileIdle: Boolean,
            state: KeepAliveState,
            sleep: Pin<Sleep>,
            timer: Time,
        ): KeepAlive = KeepAlive(
            interval = interval,
            timeout = timeout,
            whileIdle = whileIdle,
            state = state,
            sleepCtorArg = sleep,
            timer = timer,
        )
    }
}

public sealed class KeepAliveState {
    public data object Init : KeepAliveState()
    public data class Scheduled(
        public var value: Instant,
    ) : KeepAliveState()
    public data object PingSent : KeepAliveState()
}

public sealed class Ponged {
    public data class SizeUpdate(
        public var value: WindowSize,
    ) : Ponged()
    public data object KeepAliveTimedOut : Ponged()
}

public open class KeepAliveTimedOut : io.github.kotlinmania.rustlang.core.error.Error {
    // ===== impl KeepAliveTimedOut =====
    public open fun crateError(): Error = Error.new(Kind.Http2).with(this)

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            f.append("keep-alive timed out")
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    public override fun source(): io.github.kotlinmania.rustlang.core.error.Error? = TimedOut()

    override fun toString(): String = StringBuilder().also { this.fmt(it) }.toString()

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<KeepAliveTimedOut> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "KeepAliveTimedOut",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    KeepAliveTimedOut()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<KeepAliveTimedOut> = TYPE_LAYOUT
    }
}

// ===== impl Bdp =====

/**
 * Any higher than this likely will be hitting the TCP flow control.
 */
public val BDP_LIMIT: WindowSize = 1024u * 1024u * 16u

internal fun seconds(dur: Duration): Double {
    val NANOS_PER_SEC: Double = 1000000000.0
    val secs = dur.asSecs().toDouble()
    return secs + (dur.subsecNanos().toDouble()) / NANOS_PER_SEC
}
