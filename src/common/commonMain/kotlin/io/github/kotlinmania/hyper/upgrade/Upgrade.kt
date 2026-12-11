// port-lint: source upgrade.rs
package io.github.kotlinmania.hyper.upgrade

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.http.request.Request
import io.github.kotlinmania.http.response.Response
import io.github.kotlinmania.hyper.common.io.rewind.Rewind
import io.github.kotlinmania.hyper.common.io.rewind.isWriteVectored
import io.github.kotlinmania.hyper.proto.h1.dispatch.poll
import io.github.kotlinmania.hyper.rt.io.Read
import io.github.kotlinmania.hyper.rt.io.ReadBufCursor
import io.github.kotlinmania.hyper.rt.io.Write
import io.github.kotlinmania.rustlang.alloc.boxed.Box
import io.github.kotlinmania.rustlang.alloc.boxed.fromRaw
import io.github.kotlinmania.rustlang.alloc.boxed.intoRaw
import io.github.kotlinmania.rustlang.alloc.boxed.new
import io.github.kotlinmania.rustlang.core.RustTypeId
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.ioslice.IoSlice
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.std.sync.nonpoison.mutex.Mutex
import io.github.kotlinmania.tokio.sync.oneshot.Receiver
import io.github.kotlinmania.rustlang.core.error.Error as StdError

// HTTP Upgrades.
//
// This module deals with managing [HTTP Upgrades][mdn] in hyper. Since
// several concepts in HTTP allow for first talking HTTP, and then converting
// to a different protocol, this module conflates them into a single API.
// Those include:
//
// - HTTP/1.1 Upgrades
// - HTTP `CONNECT`
//
// You are responsible for any other pre-requisites to establish an upgrade,
// such as sending the appropriate headers, methods, and status codes. You can
// then use [`on`][] to grab a `Future` which will resolve to the upgraded
// connection object, or an error if the upgrade fails.
//
// [mdn]: https://developer.mozilla.org/en-US/docs/Web/HTTP/ProtocolUpgradeMechanism
//
// # Client
//
// Sending an HTTP upgrade from the [`client`](client) involves setting
// either the appropriate method, if wanting to `CONNECT`, or headers such as
// `Upgrade` and `Connection`, on the `http.Request`. Once receiving the
// `http.Response` back, you must check for the specific information that the
// upgrade is agreed upon by the server (such as a `101` status code), and then
// get the `Future` from the `Response`.
//
// # Server
//
// Receiving upgrade requests in a server requires you to check the relevant
// headers in a `Request`, and if an upgrade should be done, you then send the
// corresponding headers in a response. To then wait for hyper to finish the
// upgrade, you call `on()` with the `Request`, and then can spawn a task
// awaiting it.
//
// # Example
//
// See [this example][example] showing how upgrades work with both
// Clients and Servers.
//
// [example]: https://github.com/hyperium/hyper/blob/master/examples/upgrades.rs

/**
 * An upgraded HTTP connection.
 *
 * This type holds a trait object internally of the original IO that
 * was used to speak HTTP before the upgrade. It can be used directly
 * as a [Read] or [Write] for convenience.
 *
 * Alternatively, if the exact type is known, this can be deconstructed
 * into its parts.
 */
public open class Upgraded internal constructor(
    ioCtorArg: Rewind<Io<*>>,
) : Read,
    Write {
    public var io: Rewind<Io<*>> = ioCtorArg
        internal set

    public override fun byRef(): Upgraded = this

    // ===== impl Upgraded =====

    /**
     * Tries to downcast the internal trait object to the type passed.
     *
     * On success, returns the downcasted parts.
     *
     * # Errors
     * On error, returns the `Upgraded` back.
     */
    public open fun <T> downcast(): Result<Parts<T>, Upgraded> where T : Read, T : Write {
        val (io, buf) = this.io.intoInner()
        return run {
            val matchVal = io.hyperDowncast()
            when (matchVal) { is Result.Ok<*, *> -> {
                val t = matchVal.okValue()
                Result.Ok<Parts<T>, Upgraded>(Parts(io = t, readBuf = buf))
            }; is Result.Err<*, *> -> {
                val io1 = matchVal.errValue()
                Result.Err<Parts<T>, Upgraded>(Upgraded(io = Rewind.newBuffered(io1, buf)))
            } }
        }
    }

    public override fun pollRead(cx: Context, buf: ReadBufCursor): Poll<Result<Unit, Error>> = Pin.new(this.io).pollRead(cx, buf)

    public override fun pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>> = Pin.new(this.io).pollWrite(cx, buf)

    public override fun pollWriteVectored(cx: Context, bufs: List<IoSlice>): Poll<Result<Int, Error>> = Pin.new(this.io).pollWriteVectored(cx, bufs)

    public override fun pollFlush(cx: Context): Poll<Result<Unit, Error>> = Pin.new(this.io).pollFlush(cx)

    public override fun pollShutdown(cx: Context): Poll<Result<Unit, Error>> = Pin.new(this.io).pollShutdown(cx)

    public override fun isWriteVectored(): Boolean = this.io.isWriteVectored()

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            debugStructNew(f, "Upgraded").finish()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    public companion object {
        public operator fun invoke(
            io: Rewind<Io<*>>,
        ): Upgraded = Upgraded(
            ioCtorArg = io,
        )
    }
}

/**
 * A future for a possible HTTP upgrade.
 *
 * If no upgrade was available, or it doesn't succeed, yields an `Error`.
 */
public open class OnUpgrade internal constructor(
    rxCtorArg: Mutex<Receiver<io.github.kotlinmania.hyper.error.Result<Upgraded>>>?,
) : Future<Result<Upgraded, io.github.kotlinmania.hyper.error.Error>> {
    public var rx: Mutex<Receiver<io.github.kotlinmania.hyper.error.Result<Upgraded>>>? = rxCtorArg
        internal set

    public open fun clone(): OnUpgrade = OnUpgrade(rx)

    public open fun poll(cx: Context): Poll<Result<Upgraded, io.github.kotlinmania.hyper.error.Error>> =
        when (val matchVal = this.rx) {
            null -> Poll.Ready(Result.Err(io.github.kotlinmania.hyper.error.Error.newUserNoUpgrade()))
            else -> {
                val rx = matchVal
                Pin.new(rx.lock().deref().panicIfPoisoned()).poll(cx).map({ res -> when {
                    res is Result.Ok && res.okValue() is Result.Ok -> {
                        val okValueVal = res.okValue()
                        val upgraded = okValueVal.okValue()
                        Result.Ok(upgraded)
                    }
                    res is Result.Ok && res.okValue() is Result.Err -> {
                        val okValueVal1 = res.okValue()
                        val err = okValueVal1.errValue()
                        Result.Err(err)
                    }
                    res is Result.Err -> {
                        Result.Err(io.github.kotlinmania.hyper.error.Error.newCanceled().with(UpgradeExpected()))
                    }
                    else -> error("unreachable")
                } })
            }
        }

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            debugStructNew(f, "OnUpgrade").finish()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    public companion object {
        public operator fun invoke(
            rx: Mutex<Receiver<io.github.kotlinmania.hyper.error.Result<Upgraded>>>?,
        ): OnUpgrade = OnUpgrade(
            rxCtorArg = rx,
        )

        // ===== impl OnUpgrade =====
        public fun none(): OnUpgrade = OnUpgrade(rx = null)
    }
}

/**
 * The deconstructed parts of an [Upgraded] type.
 *
 * Includes the original IO type, and a read buffer of bytes that the
 * HTTP state machine may have already read before completing an upgrade.
 */
public open class Parts<T>(
    /**
     * The original IO object used before the upgrade.
     */
    public var io: T,
    /**
     * A buffer of bytes that have been read but not processed as HTTP.
     *
     * For instance, if the `Connection` is used for an HTTP upgrade request,
     * it is possible the server sent back the first bytes of the new protocol
     * along with the response upgrade.
     *
     * You will want to check for any existing bytes if you plan to continue
     * communicating on the IO object.
     */
    public var readBuf: Bytes,
) {
    override fun toString(): String = "Parts(io=$io, readBuf=$readBuf)"

    public companion object
}

/**
 * Gets a pending HTTP upgrade from this message.
 *
 * This can be called on the following types:
 *
 * - `http.Request<B>`
 * - `http.Response<B>`
 * - `http.Request<B>`
 * - `http.Response<B>`
 */
public fun <T : CanUpgrade> on(msg: T): OnUpgrade = msg.onUpgrade()

// ===== impl UpgradeExpected =====

/**
 * Error cause returned when an upgrade was expected but canceled
 * for whatever reason.
 *
 * This likely means the actual `Conn` future wasn't polled and upgraded.
 */
public open class UpgradeExpected : StdError {
    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            f.append("upgrade expected but not completed")
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    override fun toString(): String = StringBuilder().also { this.fmt(it) }.toString()

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<UpgradeExpected> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "UpgradeExpected",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    UpgradeExpected()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<UpgradeExpected> = TYPE_LAYOUT
    }
}

// ===== impl Io =====
public interface Io<T> : Read, Write {
    public fun hyperTypeId(): RustTypeId = RustTypeId.of<T>()
}

public fun <T> T.hyperTypeId(): RustTypeId where T : Read, T : Write = RustTypeId.of<T>()

public inline fun <reified T : Read> Io<*>.hyperIs(): Boolean {
    val t = RustTypeId.of<T>()
    return this.hyperTypeId() == t
}

/**
 * downcast a Holder wrapped Type to a Holder<T>
 * implemented by raw pointer cast.
 */
public fun <T : Read> Io<*>.hyperDowncast(): Result<T, Io<*>> =
    if (this.hyperIs<T>()) {
        // Taken from `std.error.Error.downcast()`.
        // SAFETY:
        // 1. `self.__hyper_is<T>()` performs a runtime type check (typically via `TypeId`),
        // guaranteeing that the underlying concrete type is indeed `T`.
        // 2. We use `Holder.intoRaw` to obtain a pointer to the trait object, which
        // has the same memory layout as the underlying concrete type `T` at the
        // location identified by the runtime check.
        // 3. `Holder.fromRaw` is safe to call here because we are reconstructing the
        // box from the pointer that was originally created by `Holder.intoRaw`,
        // and the type `T` matches the original type of the allocated memory.
        run {
            val raw: MutPtr = Box.intoRaw(Box.new(this))
            Result.Ok<T, Io<*>>(Box.fromRaw<T>((raw).asConstPtr()).deref())
        }
    } else {
        Result.Err<T, Io<*>>(this)
    }

internal interface CanUpgrade {
    public fun onUpgrade(): OnUpgrade
}

internal fun <B> Request<B>.onUpgrade(): OnUpgrade = this.extensionsMut().remove<OnUpgrade>().unwrapOrElse(OnUpgrade::none)

internal fun <B> Response<B>.onUpgrade(): OnUpgrade = this.extensionsMut().remove<OnUpgrade>().unwrapOrElse(OnUpgrade::none)
