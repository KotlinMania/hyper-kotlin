// port-lint: source ffi/body.rs
package io.github.kotlinmania.hyper.ffi

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.httpbody.frame.Frame
import io.github.kotlinmania.httpbodyutil.BodyExt
import io.github.kotlinmania.hyper.UserDataPointer
import io.github.kotlinmania.hyper.error.Error
import io.github.kotlinmania.rustlang.alloc.boxed.Box
import io.github.kotlinmania.rustlang.alloc.boxed.fromRaw
import io.github.kotlinmania.rustlang.alloc.boxed.intoRaw
import io.github.kotlinmania.rustlang.alloc.boxed.new
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.core.ffi.primitives.CInt
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.mem.linearSliceView
import io.github.kotlinmania.rustlang.core.mem.manuallydrop.ManuallyDrop
import io.github.kotlinmania.rustlang.core.mem.rustDerefPtr
import io.github.kotlinmania.rustlang.core.panic.unwindsafe.AssertUnwindSafe
import io.github.kotlinmania.rustlang.core.ptr.ConstPtr
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.ptr.constptr.isNull
import io.github.kotlinmania.rustlang.core.ptr.constptr.len
import io.github.kotlinmania.rustlang.core.ptr.mutptr.isNull
import io.github.kotlinmania.rustlang.core.ptr.mutptr.len
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.asPtr
import io.github.kotlinmania.rustlang.core.slice.copyFromSlice
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.std.process.abort
import io.github.kotlinmania.hyper.body.incoming.Incoming as IncomingBody

public fun interface FnCallback {
    public operator fun invoke(arg0: MutPtr, arg1: ConstPtr): CInt
}

public fun interface FnCallback1 {
    public operator fun invoke(arg0: MutPtr, arg1: MutPtr, arg2: MutPtr): CInt
}

/**
 * A streaming HTTP body.
 *
 * This is used both for sending requests (with `hyperRequestSetBody`) and
 * for receiving responses (with `hyperResponseBody`).
 *
 * For outgoing request bodies, call `hyperBodySetDataFunc` to provide the
 * data.
 *
 * For incoming response bodies, call `hyperBodyData` to get a task that will
 * yield a chunk of data each time it is polled. That task must be then be
 * added to the executor with `hyperExecutorPush`.
 *
 * Methods:
 *
 * - hyperBodyNew:           Create a new “empty” body.
 * - hyperBodySetUserdata:  Set userdata on this body, which will be passed to callback functions.
 * - hyperBodySetDataFunc: Set the data callback for this body.
 * - hyperBodyData:          Creates a task that will poll a response body for the next buffer of data.
 * - hyperBodyForeach:       Creates a task to execute the callback with each body chunk received.
 * - hyperBodyFree:          Free a body.
 */
public open class HyperBody(
    public var value: IncomingBody,
) {
    public var field0: IncomingBody
        get() = value
        set(v) {
            value = v
        }

    public companion object
}

/**
 * A buffer of bytes that is sent or received on a `hyperBody`.
 *
 * Obtain one of these in the callback of `hyperBodyForeach` or by receiving
 * a task of type `HYPER_TASK_BUF` from `hyperExecutorPoll` (after calling
 * `hyperBodyData` and pushing the resulting task).
 *
 * Methods:
 *
 * - hyperBufBytes: Get a pointer to the bytes in this buffer.
 * - hyperBufCopy:  Create a new hyperBuf * by copying the provided bytes.
 * - hyperBufFree:  Free this buffer.
 * - hyperBufLen:   Get the length of the bytes this buffer contains.
 */
public open class HyperBuf(
    public var value: Bytes,
) : AsTaskType {
    public var field0: Bytes
        get() = value
        set(v) {
            value = v
        }

    public override fun asTaskType(): HyperTaskReturnType = HyperTaskReturnType.HyperTaskBuf

    public companion object
}

public open class UserBody internal constructor(
    public var dataFunc: HyperBodyDataCallback,
    userdataCtorArg: MutPtr,
) {
    public var userdata: MutPtr = userdataCtorArg
        internal set

    // ===== impl UserBody =====
    public open fun pollData(cx: Context): Poll<io.github.kotlinmania.hyper.error.Result<Frame<Bytes>>?> {
        val out = MutPtr(0L)
        return when (val matchVal = (this.dataFunc)(this.userdata, HyperContext.wrap(cx), out)) {
            HYPER_POLL_READY -> {
                if (out.isNull()) {
                    Poll.Ready(null)
                } else {
                    val buf = Box.fromRaw((out).asConstPtr())
                    Poll.Ready(Result.Ok(Frame.Data(buf.first)))
                }
            }
            HYPER_POLL_PENDING -> Poll.Pending
            HYPER_POLL_ERROR -> {
                Poll.Ready(Result.Err(Error.newBodyWriteAborted()))
            }
            else -> {
                val unexpected = matchVal
                Poll.Ready(Result.Err(Error.newBodyWrite(RustAllocString.from("unexpected hyper_body_data_func return code $unexpected"))))
            }
        }
    }

    public companion object {
        public operator fun invoke(
            dataFunc: HyperBodyDataCallback,
            userdata: MutPtr,
        ): UserBody = UserBody(
            dataFunc = dataFunc,
            userdataCtorArg = userdata,
        )

        public fun new(): UserBody = UserBody(dataFunc = ::dataNoop, userdata = MutPtr(0L))
    }
}

// ===== Body =====
public fun interface HyperBodyForeachCallback {
    public operator fun invoke(arg0: MutPtr, arg1: ConstPtr): CInt
}

public fun interface HyperBodyDataCallback {
    public operator fun invoke(arg0: MutPtr, arg1: MutPtr, arg2: MutPtr): CInt
}

// ===== Bytes =====

/**
 * Creates a new "empty" body.
 *
 * If not configured, this body acts as an empty payload.
 *
 * To avoid a memory leak, the body must eventually be consumed by
 * `hyperBodyFree`, `hyperBodyForeach`, or `hyperRequestSetBody`.
 */
public fun hyperBodyNew(): MutPtr =
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe({
        Box.intoRaw(Box.new(HyperBody(IncomingBody.ffi())))
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            MutPtr(0L)
        } }
    }

/**
 * Free a body.
 *
 * This should only be used if the request isn't consumed by
 * `hyperBodyForeach` or `hyperRequestSetBody`.
 */
public fun hyperBodyFree(body: MutPtr) {
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure@{
        drop(run {
            check(!body.isNull()) { "body" + " must not be null" }
            if (body.isNull()) {
                return@closure Unit
            }
            Box.fromRaw((body).asConstPtr())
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
 * Creates a task that will poll a response body for the next buffer of data.
 *
 * The task may have different types depending on the outcome:
 *
 * - `HYPER_TASK_BUF`: Success, and more data was received.
 * - `HYPER_TASK_ERROR`: An error retrieving the data.
 * - `HYPER_TASK_EMPTY`: The body has finished streaming data.
 *
 * When the application receives the task from `hyperExecutorPoll`,
 * if the task type is `HYPER_TASK_BUF`, it should cast the task to
 * `hyperBuf *` and consume all the bytes in the buffer. Then
 * the application should call `hyperBodyData` again for the same
 * `hyperBody *`, to create a task for the next buffer of data.
 * Repeat until the polled task type is `HYPER_TASK_ERROR` or
 * `HYPER_TASK_EMPTY`.
 *
 * To avoid a memory leak, the task must eventually be consumed by
 * `hyperTaskFree`, or taken ownership of by `hyperExecutorPush`
 * without subsequently being given back by `hyperExecutorPoll`.
 *
 * This does not consume the `hyperBody *`, so it may be used again.
 * However, the `hyperBody *` MUST NOT be used or freed until the
 * related task is returned from `hyperExecutorPoll`.
 *
 * For a more convenient method, see also `hyperBodyForeach`.
 */
public fun hyperBodyData(body: MutPtr): MutPtr {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure1@{
        // This doesn't take ownership of the Body, so don't allow destructor
        var body1 =
            ManuallyDrop.new(run {
                check(!body.isNull()) { "body" + " must not be null" }
                if (body.isNull()) {
                    return@closure1 MutPtr(0L)
                }
                Box.fromRaw((body).asConstPtr())
            })
        Box.intoRaw(Box.new(HyperTask.boxed(while (true) {
            when (val matchVal = body1.value.frame()) {
                is Result.Ok -> {
                    val frame = matchVal.okValue()
                    when (val matchVal1 = frame.intoData()) {
                        is Result.Ok -> {
                            val data = matchVal1.okValue()
                            return@closure1 Result.Ok(HyperBuf(data))
                        }
                        else -> {
                            continue
                        }
                    }
                }
                is Result.Err -> {
                    val e = matchVal.errValue()
                    return@closure1 Result.Err(e)
                }
                null -> {
                    return@closure1 Result.Ok(null)
                }
            }
        })))
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            MutPtr(0L)
        } }
    }
}

/**
 * Creates a task to execute the callback with each body chunk received.
 *
 * To avoid a memory leak, the task must eventually be consumed by
 * `hyperTaskFree`, or taken ownership of by `hyperExecutorPush`
 * without subsequently being given back by `hyperExecutorPoll`.
 *
 * The `hyperBuf` pointer is only a borrowed reference. It cannot live outside
 * the execution of the callback. You must make a copy of the bytes to retain them.
 *
 * The callback should return `HYPER_ITER_CONTINUE` to continue iterating
 * chunks as they are received, or `HYPER_ITER_BREAK` to cancel. Each
 * invocation of the callback must consume all the bytes it is provided.
 * There is no mechanism to signal to Hyper that only a subset of bytes were
 * consumed.
 *
 * This will consume the `hyperBody *`, you shouldn't use it anymore or free it.
 */
public fun hyperBodyForeach(body: MutPtr, func: HyperBodyForeachCallback, userdata: MutPtr): MutPtr {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure2@{
        var body1 = run {
            check(!body.isNull()) { "body" + " must not be null" }
            if (body.isNull()) {
                return@closure2 MutPtr(0L)
            }
            Box.fromRaw((body).asConstPtr())
        }
        val userdata1 = UserDataPointer(userdata)
        Box.intoRaw(Box.new(HyperTask.boxed(run {
            while (true) {
                val matchVal = body1.first.frame()
                if (matchVal == null) break
                val item = matchVal
                val frame = when (val tryResult = item) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return@closure2 Result.Err(tryResult.errValue()) }
                when (val matchVal1 = frame.intoData()) {
                    is Result.Ok -> {
                        val chunk = matchVal1.okValue()
                        if (HYPER_ITER_CONTINUE != func(userdata1.value, HyperBuf(chunk))) {
                            return@closure2 Result.Err(Error.newUserAbortedByCallback())
                        }
                    }
                    else -> {}
                }
            }
            Result.Ok<Unit, Any?>(Unit)
        })))
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            MutPtr(0L)
        } }
    }
}

/**
 * Set userdata on this body, which will be passed to callback functions.
 */
public fun hyperBodySetUserdata(body: MutPtr, userdata: MutPtr) {
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure3@{
        val b = run {
            check(!body.isNull()) { "body" + " must not be null" }
            if (body.isNull()) {
                return@closure3 Unit
            }
            rustDerefPtr<HyperBody>(body)
        }
        b.value.asFfiMut().userdata = userdata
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
 * Set the outgoing data callback for this body.
 *
 * The callback is called each time hyper needs to send more data for the
 * body. It is passed the value from `hyperBodySetUserdata`.
 *
 * If there is data available, the `hyperBuf * *` argument should be set
 * to a `hyperBuf *` containing the data, and `HYPER_POLL_READY` should
 * be returned.
 *
 * Returning `HYPER_POLL_READY` while the `hyperBuf * *` argument points
 * to `NULL` will indicate the body has completed all data.
 *
 * If there is more data to send, but it isn't yet available, a
 * `hyperWaker` should be saved from the `hyperContext *` argument, and
 * `HYPER_POLL_PENDING` should be returned. You must wake the saved waker
 * to signal the task when data is available.
 *
 * If some error has occurred, you can return `HYPER_POLL_ERROR` to abort
 * the body.
 */
public fun hyperBodySetDataFunc(body: MutPtr, func: HyperBodyDataCallback) {
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure4@{
        val b = run {
            check(!body.isNull()) { "body" + " must not be null" }
            if (body.isNull()) {
                return@closure4 Unit
            }
            rustDerefPtr<HyperBody>(body)
        }
        b.value.asFfiMut().dataFunc = func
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
internal fun dataNoop(userdata: MutPtr, arg1: MutPtr, arg2: MutPtr): CInt = HYPER_POLL_READY

/**
 * Create a new `hyperBuf *` by copying the provided bytes.
 *
 * This makes an owned copy of the bytes, so the `buf` argument can be
 * freed (with `hyperBufFree`) or changed afterwards.
 *
 * To avoid a memory leak, the copy must eventually be consumed by
 * `hyperBufFree`.
 *
 * This returns `NULL` if allocating a new buffer fails.
 */
public fun hyperBufCopy(buf: ConstPtr, len: SizeT): MutPtr =
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe({
        val slice = linearSliceView(buf, len.toInt(), PrimitiveLayouts.U8)
        Box.intoRaw(Box.new(HyperBuf(Bytes.copyFromSlice(slice))))
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            MutPtr(0L)
        } }
    }

/**
 * Get a pointer to the bytes in this buffer.
 *
 * This should be used in conjunction with `hyperBufLen` to get the length
 * of the bytes data.
 *
 * This pointer is borrowed data, and not valid once the `hyperBuf` is
 * consumed/freed.
 */
public fun hyperBufBytes(buf: ConstPtr): ConstPtr =
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe({
        rustDerefPtr<HyperBuf>(buf).value.asPtr()
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            ConstPtr(0L)
        } }
    }

/**
 * Get the length of the bytes this buffer contains.
 */
public fun hyperBufLen(buf: ConstPtr): SizeT =
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe({
        rustDerefPtr<HyperBuf>(buf).value.len()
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

/**
 * Free this buffer.
 *
 * This should be used for any buffer once it is no longer needed.
 */
public fun hyperBufFree(buf: MutPtr) {
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe({
        drop(Box.fromRaw((buf).asConstPtr()))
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
