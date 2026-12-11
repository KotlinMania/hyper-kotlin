// port-lint: source ffi/error.rs
package io.github.kotlinmania.hyper.ffi

import io.github.kotlinmania.hyper.error.Error
import io.github.kotlinmania.hyper.error.User
import io.github.kotlinmania.rustlang.alloc.boxed.fromRaw
import io.github.kotlinmania.rustlang.core.io.cursor.Cursor
import io.github.kotlinmania.rustlang.core.io.write.Write
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.mem.linearMutSliceView
import io.github.kotlinmania.rustlang.core.mem.rustDerefPtr
import io.github.kotlinmania.rustlang.core.panic.unwindsafe.AssertUnwindSafe
import io.github.kotlinmania.rustlang.core.ptr.ConstPtr
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.ptr.constptr.isNull
import io.github.kotlinmania.rustlang.core.ptr.mutptr.isNull
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.std.process.abort
import io.github.kotlinmania.hyper.error.Kind as ErrorKind

/**
 * A more detailed error object returned by some hyper functions.
 *
 * Compare with `hyperCode`, which is a simpler error returned from
 * some hyper functions.
 *
 * Methods:
 *
 * - hyperErrorCode:  Get an equivalent hyperCode from this error.
 * - hyperErrorPrint: Print the details of this error to a buffer.
 * - hyperErrorFree:  Frees a hyperError.
 */
public open class HyperError(
    public var value: Error,
) {
    public var field0: Error
        get() = value
        set(v) {
            value = v
        }

    // ===== impl hyperError =====
    public open fun code(): HyperCode =
        run {
            val matchVal = this.value.kind()
            when {
                matchVal is ErrorKind.Parse<*> -> HyperCode.HypereInvalidPeerMessage
                matchVal == ErrorKind.IncompleteMessage -> HyperCode.HypereUnexpectedEof
                matchVal is ErrorKind.User && matchVal.value == User.AbortedByCallback -> HyperCode.HypereAbortedByCallback
                // Note: add more variants
                else -> HyperCode.HypereError
            }
        }

    public open fun printTo(dst: MutableList<UByte>): Int {
        val dst1 = Cursor.new(dst)
        // A write error doesn't matter. As much as possible will have been
        // written, and the Cursor position will know how far that is (even
        // if that is zero).
        dst1.append("${this.value}")
        return dst1.position().toInt()
    }

    public companion object
}

/**
 * A return code for many of hyper's methods.
 */
public sealed class HyperCode {
    /**
     * All is well.
     */
    public data object HypereOk : HyperCode()

    /**
     * General error, details in the `hyperError *`.
     */
    public data object HypereError : HyperCode()

    /**
     * A function argument was invalid.
     */
    public data object HypereInvalidArg : HyperCode()

    /**
     * The IO transport returned an EOF when one wasn't expected.
     *
     * This typically means an HTTP request or response was expected, but the
     * connection closed cleanly without sending (all of) it.
     */
    public data object HypereUnexpectedEof : HyperCode()

    /**
     * Aborted by a user supplied callback.
     */
    public data object HypereAbortedByCallback : HyperCode()

    /**
     * An optional hyper feature was not enabled.
     */
    public data object HypereFeatureNotEnabled : HyperCode()

    /**
     * The peer sent an HTTP message that could not be parsed.
     */
    public data object HypereInvalidPeerMessage : HyperCode()

    private fun kmDiscriminant(): Int =
        when (this) {
            HypereOk -> 0
            HypereError -> 1
            HypereInvalidArg -> 2
            HypereUnexpectedEof -> 3
            HypereAbortedByCallback -> 4
            HypereFeatureNotEnabled -> 5
            HypereInvalidPeerMessage -> 6
        }

    public fun toByte(): Byte = kmDiscriminant().toByte()

    public fun toUByte(): UByte = kmDiscriminant().toUByte()

    public fun toShort(): Short = kmDiscriminant().toShort()

    public fun toUShort(): UShort = kmDiscriminant().toUShort()

    public fun toInt(): Int = kmDiscriminant()

    public fun toUInt(): UInt = kmDiscriminant().toUInt()

    public fun toLong(): Long = kmDiscriminant().toLong()

    public fun toULong(): ULong = kmDiscriminant().toULong()
}

/**
 * Frees a `hyperError`.
 *
 * This should be used for any error once it is no longer needed.
 */
public fun hyperErrorFree(err: MutPtr) {
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure@{
        drop(run {
            check(!err.isNull()) { "err" + " must not be null" }
            if (err.isNull()) {
                return@closure Unit
            }
            Box.fromRaw((err).asConstPtr())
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
 * Get an equivalent `hyperCode` from this error.
 */
public fun hyperErrorCode(err: ConstPtr): HyperCode {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure1@{
        run {
            check(!err.isNull()) { "err" + " must not be null" }
            if (err.isNull()) {
                return@closure1 HyperCode.HypereInvalidArg
            }
            rustDerefPtr<HyperError>(err)
        }
            .code()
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
 * Print the details of this error to a buffer.
 *
 * The `dstLen` value must be the maximum length that the buffer can
 * store.
 *
 * The return value is number of bytes that were written to `dst`.
 */
public fun hyperErrorPrint(err: ConstPtr, dst: MutPtr, dstLen: SizeT): SizeT {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure2@{
        val dst1 = linearMutSliceView(dst, dstLen.toInt(), PrimitiveLayouts.U8)
        run {
            check(!err.isNull()) { "err" + " must not be null" }
            if (err.isNull()) {
                return@closure2 0
            }
            rustDerefPtr<HyperError>(err)
        }.printTo(dst1)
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
