// port-lint: source rt/io.rs
package io.github.kotlinmania.hyper.rt.io

import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.ioslice.IoSlice
import io.github.kotlinmania.rustlang.core.mem.NativeHandleTypeLayout
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.addrOf
import io.github.kotlinmania.rustlang.core.mem.constPtrFromRustCast
import io.github.kotlinmania.rustlang.core.mem.maybeuninit.MaybeUninit
import io.github.kotlinmania.rustlang.core.mem.maybeuninit.sliceAsMaybeUninitMut
import io.github.kotlinmania.rustlang.core.mem.mutPtrFromRustCast
import io.github.kotlinmania.rustlang.core.mem.rustDerefPtr
import io.github.kotlinmania.rustlang.core.num.checkedAdd
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.pin.getUncheckedMut
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.ptr.constptr.cast
import io.github.kotlinmania.rustlang.core.ptr.mutptr.asMut
import io.github.kotlinmania.rustlang.core.ptr.mutptr.cast
import io.github.kotlinmania.rustlang.core.ptr.mutptr.copyFromNonoverlapping
import io.github.kotlinmania.rustlang.core.ptr.mutptr.writeBytes
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.asMutPtr
import io.github.kotlinmania.rustlang.core.slice.asPtr
import io.github.kotlinmania.rustlang.core.slice.getUncheckedMut
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

// New IO traits? What?! Why, are you bonkers?
//
// I mean, yes, probably. But, here's the goals:
//
// 1. Supports poll-based IO operations.
// 2. Opt-in vectored IO.
// 3. Can use an optional buffer pool.
// 4. Able to add completion-based (uring) IO eventually.
//
// Frankly, the last point is the entire reason we're doing this. We want to
// have forwards-compatibility with an eventually stable io-uring runtime. We
// don't need that to work right away. But it must be possible to add in here
// without breaking hyper 1.0.
//
// While in here, if there's small tweaks to pollRead or pollWrite that would
// allow even the "slow" path to be faster, such as if someone didn't remember
// to forward along an `isCompletion` call.

/**
 * Reads bytes from a source.
 *
 * This trait is similar to `std.io.Read`, but supports asynchronous reads.
 *
 * # Implementing `Read`
 *
 * Implementations should read data into the provided [ReadBufCursor] and
 * advance the cursor to indicate how many bytes were written. The simplest
 * and safest approach is to use [ReadBufCursor.putSlice]:
 *
 * ```kotlin
 * import hyper.rt.Read
 * import hyper.rt.ReadBufCursor
 * import io.github.kotlinmania.rustlang.core.io.error.Error
 * import io.github.kotlinmania.rustlang.core.result.Result
 * import io.github.kotlinmania.rustlang.std.pin.Pin
 * import io.github.kotlinmania.rustlang.std.task.Context
 * import io.github.kotlinmania.rustlang.std.task.Poll
 *
 * open class MyReader(public var data: Vec<UByte, Global>, public var position: Int) : Read<MyReader> {
 *     public override fun pollRead(cx: Context, buf: ReadBufCursor): Poll<Result<Unit, Error>> {
 *         val remainingData = ((this.data).asSlice().subList(this.position, (this.data).len()))
 *         if (remainingData.isEmpty()) {
 *             // No more data to read, signal EOF by returning Ok without
 *             // advancing the buffer
 *             return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
 *         }
 *         // Calculate how many bytes we can write
 *         val toCopy = minOf(remainingData.size, buf.remaining().toInt())
 *         // Use putSlice to safely copy data and advance the cursor
 *         buf.putSlice(((remainingData).subList(0, toCopy)))
 *         this.position += toCopy
 *         return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
 *     }
 * }
 * ```
 *
 * For more advanced use cases where you need direct access to the buffer
 * (e.g., when interfacing with APIs that write directly to a pointer),
 * you can use the unchecked [ReadBufCursor.asMut] and [ReadBufCursor.advance]
 * methods. See their documentation for safety requirements.
 */
public interface Read {
    /**
     * Attempts to read bytes into the `buf`.
     *
     * On success, returns `Poll.Ready(Ok(()))` and places data in the
     * unfilled portion of `buf`. If no data was read (`buf.remaining()` is
     * unchanged), it implies that EOF has been reached.
     *
     * If no data is available for reading, the method returns `Poll.Pending`
     * and arranges for the current task (via `cx.waker()`) to receive a
     * notification when the object becomes readable or is closed.
     */
    public fun pollRead(cx: Context, buf: ReadBufCursor): Poll<Result<Unit, Error>>
}

/**
 * Write bytes asynchronously.
 *
 * This trait is similar to `std.io.Write`, but for asynchronous writes.
 */
public interface Write {
    /**
     * Attempt to write bytes from `buf` into the destination.
     *
     * On success, returns `Poll.Ready(Ok(numBytesWritten)))`. If
     * successful, it must be guaranteed that `n <= buf.len()`. A return value
     * of `0` means that the underlying object is no longer able to accept
     * bytes, or that the provided buffer is empty.
     *
     * If the object is not ready for writing, the method returns
     * `Poll.Pending` and arranges for the current task (via `cx.waker()`) to
     * receive a notification when the object becomes writable or is closed.
     */
    public fun pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>>

    /**
     * Attempts to flush the object.
     *
     * On success, returns `Poll.Ready(Ok(()))`.
     *
     * If flushing cannot immediately complete, this method returns
     * `Poll.Pending` and arranges for the current task (via `cx.waker()`) to
     * receive a notification when the object can make progress.
     */
    public fun pollFlush(cx: Context): Poll<Result<Unit, Error>>

    /**
     * Attempts to shut down this writer.
     */
    public fun pollShutdown(cx: Context): Poll<Result<Unit, Error>>

    /**
     * Returns whether this writer has an efficient `pollWriteVectored`
     * implementation.
     *
     * The default implementation returns `false`.
     */
    public fun isWriteVectored(): Boolean = false

    /**
     * Like `pollWrite`, except that it writes from a slice of buffers.
     */
    public fun pollWriteVectored(cx: Context, bufs: List<IoSlice>): Poll<Result<Int, Error>> {
        val buf = run { val optRecv0 = bufs.find({ b -> !b.deref().isEmpty() }); val optDefault0 = listOf<UByte>(); if (optRecv0 != null) optRecv0.let({ b -> b.deref() }) else optDefault0 }
        return this.pollWrite(cx, buf)
    }
}

/**
 * A wrapper around a byte buffer that is incrementally filled and initialized.
 *
 * This type is a sort of "double cursor". It tracks three regions in the
 * buffer: a region at the beginning of the buffer that has been logically
 * filled with data, a region that has been initialized at some point but not
 * yet logically filled, and a region at the end that may be uninitialized.
 * The filled region is guaranteed to be a subset of the initialized region.
 *
 * In summary, the contents of the buffer can be visualized as:
 *
 * ```kotlin
 * listOf(capacity)[filled or unfilled][initialized or uninitialized]
 * ```
 *
 * It is undefined behavior to de-initialize any bytes from the uninitialized
 * region, since it is merely unknown whether this region is uninitialized or
 * not, and if part of it turns out to be initialized, it must stay initialized.
 */
public open class ReadBuf internal constructor(
    rawCtorArg: MutableList<MaybeUninit<UByte>>,
    internal var filled: Int,
    public var init: Int,
) {
    public var raw: MutableList<MaybeUninit<UByte>> = rawCtorArg
        internal set

    /**
     * Get a slice of the buffer that has been filled in with bytes.
     */
    public open fun filled(): List<UByte> {
        // SAFETY: We only slice the filled part of the buffer, which is always valid
        return rustDerefPtr<List<UByte>>((constPtrFromRustCast(addrOf(((this.raw).subList(0, this.filled))))))
    }

    /**
     * Get a cursor to the unfilled portion of the buffer.
     */
    public open fun unfilled(): ReadBufCursor = ReadBufCursor(buf = this)

    public open fun remaining(): Int = this.capacity() - this.filled

    public open fun capacity(): Int = this.raw.size

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            debugStructNew(f, "ReadBuf")
                .field("filled", this.filled)
                .field("init", this.init)
                .field("capacity", this.capacity())
                .finish()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    public companion object {
        public operator fun invoke(
            raw: MutableList<MaybeUninit<UByte>>,
            filled: Int,
            init: Int,
        ): ReadBuf = ReadBuf(
            rawCtorArg = raw,
            filled = filled,
            init = init,
        )

        /**
         * Create a new `ReadBuf` with a slice of initialized bytes.
         */
        public fun new(raw: MutableList<UByte>): ReadBuf {
            val len = raw.size
            return ReadBuf(raw = sliceAsMaybeUninitMut(raw), filled = 0, init = len)
        }

        /**
         * Create a new `ReadBuf` with a slice of uninitialized bytes.
         */
        public fun uninit(raw: MutableList<MaybeUninit<UByte>>): ReadBuf = ReadBuf(raw = raw, filled = 0, init = 0)
    }
}

/**
 * The cursor part of a [ReadBuf], representing the unfilled portion.
 *
 * This is created by calling [ReadBuf.unfilled].
 *
 * `ReadBufCursor` provides safe and unchecked methods for writing data into the
 * buffer:
 *
 * - **Safe approach**: Use [`putSlice`](Self.putSlice) to copy data from
 *   a slice. This handles initialization tracking and cursor advancement
 *   automatically.
 *
 * - **Unsafe approach**: For zero-copy scenarios or when interfacing with
 *   low-level APIs, use [`asMut`](Self.asMut) to get a mutable slice
 *   of `MaybeUninit<UByte>`, then call [`advance`](Self.advance) after writing.
 *   This is more efficient but requires careful attention to safety invariants.
 *
 * # Example using safe methods
 *
 * ```kotlin
 * import hyper.rt.ReadBuf
 *
 * var backing = UByteArray(64) { 0u.toUByte() }
 * var readBuf = ReadBuf.new(backing)
 * run {
 *     var cursor = readBuf.unfilled()
 *     // putSlice handles everything safely
 *     cursor.putSlice("hello".encodeToByteArray())
 * }
 * check(readBuf.filled() == "hello".encodeToByteArray())
 * ```
 *
 * # Example using unchecked methods
 *
 * ```kotlin
 * import hyper.rt.ReadBuf
 *
 * var backing = UByteArray(64) { 0u.toUByte() }
 * var readBuf = ReadBuf.new(backing)
 * run {
 *     var cursor = readBuf.unfilled()
 *     // SAFETY: we will initialize exactly 5 bytes
 *     val slice = cursor.asMut()
 *     slice[0].write(104u.toUByte())
 *     slice[1].write(101u.toUByte())
 *     slice[2].write(108u.toUByte())
 *     slice[3].write(108u.toUByte())
 *     slice[4].write(111u.toUByte())
 *     // SAFETY: we have initialized 5 bytes
 *     cursor.advance(5)
 * }
 * check(readBuf.filled() == "hello".encodeToByteArray())
 * ```
 */
public open class ReadBufCursor(
    public var buf: ReadBuf,
) {
    override fun toString(): String = "ReadBufCursor(buf=$buf)"

    /**
     * Access the unfilled part of the buffer.
     *
     * # Safety
     *
     * The caller must not uninitialize any bytes that may have been
     * initialized before.
     */
    public open fun asMut(): MutableList<MaybeUninit<UByte>> = this.buf.raw.subList(this.buf.filled, this.buf.raw.size)

    /**
     * Advance the `filled` cursor by `n` bytes.
     *
     * # Safety
     *
     * The caller must take care that `n` more bytes have been initialized.
     *
     * # Panics
     *
     * This method will panic if advancing would cause the filled cursor to
     * overflow `Int`.
     */
    public open fun advance(n: Int) {
        this.buf.filled = (this.buf.filled.checkedAdd(n) ?: error("overflow"))
        this.buf.init = maxOf(this.buf.filled, this.buf.init)
    }

    /**
     * Returns the number of bytes that can be written from the current
     * position until the end of the buffer is reached.
     *
     * This value is equal to the length of the slice returned by `asMut()`.
     */
    public open fun remaining(): Int = this.buf.remaining()

    /**
     * Transfer bytes into `self` from `src` and advance the cursor
     * by the number of bytes written.
     *
     * # Panics
     *
     * `self` must have enough remaining capacity to contain all of `src`.
     */
    public open fun putSlice(src: List<UByte>) {
        check(this.buf.remaining() >= src.size) { "src.len() must fit in remaining()" }
        val amt = src.size
        // Cannot overflow, asserted above
        val end = this.buf.filled + amt
        // Safety: the length is asserted above
        run {
            ((this.buf.raw).subList(this.buf.filled, end)).asMutPtr().cast().copyFromNonoverlapping(src.asPtr(), amt, PrimitiveLayouts.U8)
        }
        if (this.buf.init < end) {
            this.buf.init = end
        }
        this.buf.filled = end
    }

    /**
     * Returns a mutable reference to the unfilled part of the buffer, ensuring it is fully initialized.
     */
    public open fun initializeUnfilled(): MutableList<UByte> = this.initializeUnfilledTo(this.remaining())

    /**
     * Returns a mutable reference to the first `n` bytes of the unfilled part of the buffer, ensuring it is
     * fully initialized.
     *
     * # Panics
     *
     * Panics if `self.remaining()` is less than `n`.
     */
    public open fun initializeUnfilledTo(n: Int): MutableList<UByte> {
        check(this.remaining() >= n) { "n overflows remaining" }
        // This can't overflow as the assert above would have panicked otherwise.
        val end = this.buf.filled + n
        if (this.buf.init < end) {
            // SAFETY:
            // 1. The raw pointer is not null and not dangling either as the slice outlives the
            // pointer's usage. The pointer is also properly aligned.
            // 2. Further, `end - self.buf.init` is inbounds and hence safe to write
            // to.
            run {
                ((this.buf.raw).subList(this.buf.init, end)).asMutPtr().writeBytes(0.toUByte(), end - this.buf.init, NativeHandleTypeLayout<MaybeUninit<UByte>>())
            }
            this.buf.init = end
        }
        val slice = this.buf.raw.subList(this.buf.filled, end)
        // SAFETY: `MaybeUninit<UByte>` has the same memory layout as u8 and we properly initialized
        // the slice above.
        return rustDerefPtr<MutableList<UByte>>(((mutPtrFromRustCast(slice)).let { ptrSrc -> MutPtr(ptrSrc.rawAddress, ptrSrc.rawMeta) }))
    }

    public companion object
}

public fun <P> Pin<P>.pollRead(cx: Context, buf: ReadBufCursor): Poll<Result<Unit, Error>> = pinAsDerefMut(this).pollRead(cx, buf)

public fun <P> Pin<P>.pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>> = pinAsDerefMut(this).pollWrite(cx, buf)

public fun <P> Pin<P>.pollWriteVectored(cx: Context, bufs: List<IoSlice>): Poll<Result<Int, Error>> = pinAsDerefMut(this).pollWriteVectored(cx, bufs)

public fun <P> Pin<P>.isWriteVectored(): Boolean = this.isWriteVectored()

public fun <P> Pin<P>.pollFlush(cx: Context): Poll<Result<Unit, Error>> = pinAsDerefMut(this).pollFlush(cx)

public fun <P> Pin<P>.pollShutdown(cx: Context): Poll<Result<Unit, Error>> = pinAsDerefMut(this).pollShutdown(cx)

/**
 * Polyfill for `Pin.asDerefMut()`.
 * Note: use `Pin.asDerefMut()` instead once stabilized.
 */
internal fun <P> pinAsDerefMut(pin: Pin<Pin<P>>): Pin<Target> {
    // SAFETY: we go directly from Pin<Pin<P>> to Pin<P.Target>, without moving or
    // giving out the Pin<P> in the process. See Pin.asDerefMut() for more detail.
    return pin.getUncheckedMut().asMut()
}
