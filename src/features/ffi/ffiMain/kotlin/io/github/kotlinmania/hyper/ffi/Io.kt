// port-lint: source ffi/io.rs
package io.github.kotlinmania.hyper.ffi

import io.github.kotlinmania.hyper.rt.io.Read
import io.github.kotlinmania.hyper.rt.io.ReadBufCursor
import io.github.kotlinmania.hyper.rt.io.Write
import io.github.kotlinmania.rustlang.alloc.boxed.Box
import io.github.kotlinmania.rustlang.alloc.boxed.fromRaw
import io.github.kotlinmania.rustlang.alloc.boxed.intoRaw
import io.github.kotlinmania.rustlang.alloc.io.error.new
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.mem.rustDerefPtr
import io.github.kotlinmania.rustlang.core.panic.unwindsafe.AssertUnwindSafe
import io.github.kotlinmania.rustlang.core.ptr.ConstPtr
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.ptr.constptr.cast
import io.github.kotlinmania.rustlang.core.ptr.constptr.isNull
import io.github.kotlinmania.rustlang.core.ptr.mutptr.asMut
import io.github.kotlinmania.rustlang.core.ptr.mutptr.cast
import io.github.kotlinmania.rustlang.core.ptr.mutptr.isNull
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.asMutPtr
import io.github.kotlinmania.rustlang.core.slice.asPtr
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.std.process.abort

public fun interface FnCallback {
    public operator fun invoke(arg0: MutPtr, arg1: MutPtr, arg2: MutPtr, arg3: SizeT): SizeT
}

public fun interface FnCallback1 {
    public operator fun invoke(arg0: MutPtr, arg1: MutPtr, arg2: ConstPtr, arg3: SizeT): SizeT
}

/**
 * Sentinel value to return from a read or write callback that the operation
 * is pending.
 */
public val HYPER_IO_PENDING: SizeT = 0xFFFFFFFFuL

/**
 * Sentinel value to return from a read or write callback that the operation
 * has errored.
 */
public val HYPER_IO_ERROR: SizeT = 0xFFFFFFFEuL

public fun interface HyperIoReadCallback {
    public operator fun invoke(arg0: MutPtr, arg1: MutPtr, arg2: MutPtr, arg3: SizeT): SizeT
}

public fun interface HyperIoWriteCallback {
    public operator fun invoke(arg0: MutPtr, arg1: MutPtr, arg2: ConstPtr, arg3: SizeT): SizeT
}

/**
 * A read/write handle for a specific connection.
 *
 * This owns a specific TCP or TLS connection for the scope of
 * that connection. It contains a read and write callback, as well as a
 * void *userdata. Typically the userdata will point to a struct
 * containing a file descriptor and a TLS context.
 *
 * Methods:
 *
 * - hyperIoNew:          Create a new IO type used to represent a transport.
 * - hyperIoSetRead:     Set the read function for this IO transport.
 * - hyperIoSetWrite:    Set the write function for this IO transport.
 * - hyperIoSetUserdata: Set the user data pointer for this IO to some value.
 * - hyperIoFree:         Free an IO handle.
 */
public open class HyperIo internal constructor(
    public var read: HyperIoReadCallback,
    public var write: HyperIoWriteCallback,
    userdataCtorArg: MutPtr,
) : Read,
    Write {
    public var userdata: MutPtr = userdataCtorArg
        internal set

    public override fun byRef(): HyperIo = this

    public override fun pollRead(cx: Context, buf: ReadBufCursor): Poll<Result<Unit, Error>> {
        val bufPtr = buf.asMut().asMutPtr().cast()
        val bufLen = buf.remaining()
        return when (val matchVal = (this.read)(this.userdata, HyperContext.wrap(cx), bufPtr, bufLen)) {
            HYPER_IO_PENDING -> Poll.Pending
            HYPER_IO_ERROR -> Poll.Ready(Result.Err(Error.new(ErrorKind.Other, "io error")))
            else -> {
                val ok = matchVal
                // We have to trust that the user's read callback actually
                // filled in that many bytes... :(
                buf.advance(ok)
                Poll.Ready(Result.Ok<Unit, Any?>(Unit))
            }
        }
    }

    public override fun pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>> {
        val bufPtr = buf.asPtr()
        val bufLen = buf.size
        return when (val matchVal = (this.write)(this.userdata, HyperContext.wrap(cx), bufPtr, bufLen)) {
            HYPER_IO_PENDING -> Poll.Pending
            HYPER_IO_ERROR -> Poll.Ready(Result.Err(Error.new(ErrorKind.Other, "io error")))
            else -> {
                val ok = matchVal
                Poll.Ready(Result.Ok(ok))
            }
        }
    }

    public override fun pollFlush(cx: Context): Poll<Result<Unit, Error>> = Poll.Ready(Result.Ok<Unit, Any?>(Unit))

    public override fun pollShutdown(cx: Context): Poll<Result<Unit, Error>> = Poll.Ready(Result.Ok<Unit, Any?>(Unit))

    public companion object {
        public operator fun invoke(
            read: HyperIoReadCallback,
            write: HyperIoWriteCallback,
            userdata: MutPtr,
        ): HyperIo = HyperIo(
            read = read,
            write = write,
            userdataCtorArg = userdata,
        )
    }
}

/**
 * Create a new IO type used to represent a transport.
 *
 * The read and write functions of this transport should be set with
 * `hyperIoSetRead` and `hyperIoSetWrite`.
 *
 * It is expected that the underlying transport is non-blocking. When
 * a read or write callback can't make progress because there is no
 * data available yet, it should use the `hyperWaker` mechanism to
 * arrange to be called again when data is available.
 *
 * To avoid a memory leak, the IO handle must eventually be consumed by
 * `hyperIoFree` or `hyperClientconnHandshake`.
 */
public fun hyperIoNew(): MutPtr =
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe({
        Box.intoRaw(Box.new(HyperIo(read = ::readNoop, write = ::writeNoop, userdata = MutPtr(0L))))
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            MutPtr(0L)
        } }
    }

/**
 * Free an IO handle.
 *
 * This should only be used if the request isn't consumed by
 * `hyperClientconnHandshake`.
 */
public fun hyperIoFree(io: MutPtr) {
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure@{
        drop(run {
            check(!io.isNull()) { "io" + " must not be null" }
            if (io.isNull()) {
                return@closure Unit
            }
            Box.fromRaw((io).asConstPtr())
        })
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            run {
                println("panic unwind caught, aborting")
                abort()
            }
        } }
    }
}

/**
 * Set the user data pointer for this IO to some value.
 *
 * This value is passed as an argument to the read and write callbacks.
 */
public fun hyperIoSetUserdata(io: MutPtr, data: MutPtr) {
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure1@{
        run {
            check(!io.isNull()) { "io" + " must not be null" }
            if (io.isNull()) {
                return@closure1 Unit
            }
            rustDerefPtr<HyperIo>(io)
        }.userdata = data
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            run {
                println("panic unwind caught, aborting")
                abort()
            }
        } }
    }
}

/**
 * Set the read function for this IO transport.
 *
 * Data that is read from the transport should be put in the `buf` pointer,
 * up to `bufLen` bytes. The number of bytes read should be the return value.
 *
 * It is undefined behavior to try to access the bytes in the `buf` pointer,
 * unless you have already written them yourself. It is also undefined behavior
 * to return that more bytes have been written than actually set on the `buf`.
 *
 * If there is no data currently available, the callback should create a
 * `hyperWaker` from its `hyperContext` argument and register the waker
 * with whatever polling mechanism is used to signal when data is available
 * later on. The return value should be `HYPER_IO_PENDING`. See the
 * documentation for `hyperWaker`.
 *
 * If there is an irrecoverable error reading data, then `HYPER_IO_ERROR`
 * should be the return value.
 */
public fun hyperIoSetRead(io: MutPtr, func: HyperIoReadCallback) {
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure2@{
        run {
            check(!io.isNull()) { "io" + " must not be null" }
            if (io.isNull()) {
                return@closure2 Unit
            }
            rustDerefPtr<HyperIo>(io)
        }.read = func
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            run {
                println("panic unwind caught, aborting")
                abort()
            }
        } }
    }
}

/**
 * Set the write function for this IO transport.
 *
 * Data from the `buf` pointer should be written to the transport, up to
 * `bufLen` bytes. The number of bytes written should be the return value.
 *
 * If there is no data currently available, the callback should create a
 * `hyperWaker` from its `hyperContext` argument and register the waker
 * with whatever polling mechanism is used to signal when data is available
 * later on. The return value should be `HYPER_IO_PENDING`. See the documentation
 * for `hyperWaker`.
 *
 * If there is an irrecoverable error reading data, then `HYPER_IO_ERROR`
 * should be the return value.
 */
public fun hyperIoSetWrite(io: MutPtr, func: HyperIoWriteCallback) {
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure3@{
        run {
            check(!io.isNull()) { "io" + " must not be null" }
            if (io.isNull()) {
                return@closure3 Unit
            }
            rustDerefPtr<HyperIo>(io)
        }.write = func
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            run {
                println("panic unwind caught, aborting")
                abort()
            }
        } }
    }
}

/**
 * cbindgen:ignore
 */
internal fun readNoop(userdata: MutPtr, arg1: MutPtr, buf: MutPtr, bufLen: SizeT): SizeT = 0uL

/**
 * cbindgen:ignore
 */
internal fun writeNoop(userdata: MutPtr, arg1: MutPtr, buf: ConstPtr, bufLen: SizeT): SizeT = 0uL
