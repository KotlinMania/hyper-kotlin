// port-lint: source ffi/task.rs
package io.github.kotlinmania.hyper.ffi

import io.github.kotlinmania.futuresutil.stream.FuturesUnordered
import io.github.kotlinmania.futuresutil.stream.Stream
import io.github.kotlinmania.futuresutil.task.ArcWake
import io.github.kotlinmania.futuresutil.task.wakerRef
import io.github.kotlinmania.hyper.UserDataPointer
import io.github.kotlinmania.hyper.error.Error
import io.github.kotlinmania.hyper.proto.h1.dispatch.poll
import io.github.kotlinmania.hyper.rt.Executor
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.boxed.Box
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.alloc.rcs.arc.Weak
import io.github.kotlinmania.rustlang.alloc.rcs.arc.fromRaw
import io.github.kotlinmania.rustlang.alloc.rcs.arc.intoRaw
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.ffi.primitives.CInt
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.mem.NativeHandleTypeLayout
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.mem.rustDerefPtr
import io.github.kotlinmania.rustlang.core.mem.transmuteWithLayouts
import io.github.kotlinmania.rustlang.core.ops.range.Bound
import io.github.kotlinmania.rustlang.core.ops.range.RangeBounds
import io.github.kotlinmania.rustlang.core.panic.unwindsafe.AssertUnwindSafe
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.ptr.ConstPtr
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.ptr.constptr.cast
import io.github.kotlinmania.rustlang.core.ptr.constptr.isNull
import io.github.kotlinmania.rustlang.core.ptr.mutptr.cast
import io.github.kotlinmania.rustlang.core.ptr.mutptr.isNull
import io.github.kotlinmania.rustlang.core.ptr.mutptr.swap
import io.github.kotlinmania.rustlang.core.ptr.nonnull.NonNull
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.asPtr
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicBool
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.asPtr
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.core.sync.atomic.store
import io.github.kotlinmania.rustlang.core.sync.atomic.swap
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.task.wake.Waker
import io.github.kotlinmania.rustlang.std.process.abort
import io.github.kotlinmania.rustlang.std.sync.nonpoison.mutex.Mutex

public typealias BoxFuture<T> = Pin<Future<T>>

public typealias BoxAny = AsTaskType

/**
 * Return in a poll function to indicate it was ready.
 */
public val HYPER_POLL_READY: CInt = 0

/**
 * Return in a poll function to indicate it is still pending.
 *
 * The passed in `hyperWaker` should be registered to wake up the task at
 * some later point.
 */
public val HYPER_POLL_PENDING: CInt = 1

/**
 * Return in a poll function indicate an error.
 */
public val HYPER_POLL_ERROR: CInt = 3

/**
 * A task executor for `hyperTask`s.
 *
 * A task is a unit of work that may be blocked on IO, and can be polled to
 * make progress on that work.
 *
 * An executor can hold many tasks, included from unrelated HTTP connections.
 * An executor is single threaded. Typically you might have one executor per
 * thread. Or, for simplicity, you may choose one executor per connection.
 *
 * Progress on tasks happens only when `hyperExecutorPoll` is called, and only
 * on tasks whose corresponding `hyperWaker` has been called to indicate they
 * are ready to make progress (for instance, because the OS has indicated there
 * is more data to read or more buffer space available to write).
 *
 * Deadlock potential: `hyperExecutorPoll` must not be called from within a task's
 * callback. Doing so will result in a deadlock.
 *
 * Methods:
 *
 * - hyperExecutorNew:  Creates a new task executor.
 * - hyperExecutorPush: Push a task onto the executor.
 * - hyperExecutorPoll: Polls the executor, trying to make progress on any tasks that have notified that they are ready again.
 * - hyperExecutorFree: Frees an executor and any incomplete tasks still part of it.
 */
public open class HyperExecutor internal constructor(
    driverCtorArg: Mutex<FuturesUnordered<TaskFuture>>,
    spawnQueueCtorArg: Mutex<Vec<TaskFuture, Global>>,
    /**
     * This is used to track when a future calls `wake` while we are within
     * `hyperExecutor.pollNext`.
     */
    public var isWoken: ExecWaker,
) {
    /**
     * The executor of all task futures.
     *
     * There should never be contention on the mutex, as it is only locked
     * to drive the futures. However, we cannot guarantee proper usage from
     * `hyperExecutorPoll()`, which in C could potentially be called inside
     * one of the stored futures. The mutex isn't re-entrant, so doing so
     * would result in a deadlock, but that's better than data corruption.
     */
    public var driver: Mutex<FuturesUnordered<TaskFuture>> = driverCtorArg
        internal set

    /**
     * The queue of futures that need to be pushed into the `driver`.
     *
     * This is has a separate mutex since `spawn` could be called from inside
     * a future, which would mean the driver's mutex is already locked.
     */
    public var spawnQueue: Mutex<Vec<TaskFuture, Global>> = spawnQueueCtorArg
        internal set

    // ===== impl hyperExecutor =====
    public open fun spawn(task: HyperTask) {
        this.spawnQueue.lock().deref().panicIfPoisoned().push(TaskFuture(task = task))
    }

    public open fun pollNext(): HyperTask? {
        // Drain the queue first.
        this.drainQueue()
        val waker = wakerRef(this.isWoken)
        val cx = Context.fromWaker(waker)
        while (true) {
            run {
                // Scope the lock on the driver to ensure it is dropped before
                // calling drainQueue below.
                val driver = this.driver.lock().deref().panicIfPoisoned()
                when (val matchVal = Pin.new(driver).pollNext(cx)) {
                    is Poll.Ready -> {
                        val (value) = matchVal
                        return value
                    }
                    Poll.Pending -> {}
                }
            }
            // pollNext returned Pending.
            // Check if any of the pending tasks tried to spawn
            // some new tasks. If so, drain into the driver and loop.
            if (this.drainQueue()) {
                continue
            }
            // If the driver called `wake` while we were polling,
            // we should poll again immediately!
            if (this.isWoken.value.swap(false, Ordering.SeqCst)) {
                continue
            }
            return null
        }
    }

    /**
     * drainQueue locks both self.spawnQueue and self.driver, so it requires
     * that neither of them be locked already.
     */
    public open fun drainQueue(): Boolean {
        val queue = this.spawnQueue.lock().deref().panicIfPoisoned()
        if (queue.isEmpty()) {
            return false
        }
        val driver = this.driver.lock().deref().panicIfPoisoned()
        for (task in queue.drain(object : RangeBounds<Int> { override fun startBound(): Bound<Int> = Bound.Unbounded(); override fun endBound(): Bound<Int> = Bound.Unbounded() })) {
            driver.push(task)
        }
        return true
    }

    public companion object {
        public operator fun invoke(
            driver: Mutex<FuturesUnordered<TaskFuture>>,
            spawnQueue: Mutex<Vec<TaskFuture, Global>>,
            isWoken: ExecWaker,
        ): HyperExecutor = HyperExecutor(
            driverCtorArg = driver,
            spawnQueueCtorArg = spawnQueue,
            isWoken = isWoken,
        )

        public fun new(): HyperExecutor = HyperExecutor(driver = Mutex.new(FuturesUnordered.new()), spawnQueue = Mutex.new(Vec.new<TaskFuture>(NativeHandleTypeLayout<TaskFuture>())), isWoken = ExecWaker(AtomicBool.new(false)))

        public fun downgrade(exec: HyperExecutor): WeakExec = WeakExec(Arc.downgrade(exec))
    }
}

public open class WeakExec internal constructor(
    valueCtorArg: Weak<HyperExecutor, Global>,
) {
    public var value: Weak<HyperExecutor, Global> = valueCtorArg
        internal set

    public var field0: Weak<HyperExecutor, Global>
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): WeakExec = WeakExec(value)

    public companion object {
        public operator fun invoke(
            value: Weak<HyperExecutor, Global>,
        ): WeakExec = WeakExec(
            valueCtorArg = value,
        )

        // ===== impl WeakExec =====
        public fun new(): WeakExec = WeakExec(Weak.new())
    }
}

public open class ExecWaker(
    public var value: AtomicBool,
) : ArcWake {
    public var field0: AtomicBool
        get() = value
        set(v) {
            value = v
        }

    public companion object {
        public fun wakeByRef(me: ExecWaker) {
            me.value.store(true, Ordering.SeqCst)
        }
    }
}

/**
 * An async task.
 *
 * A task represents a chunk of work that will eventually yield exactly one
 * `hyperTaskValue`. Tasks are pushed onto an executor, and that executor is
 * responsible for calling the necessary private functions on the task to make
 * progress. In most cases those private functions will eventually cause read
 * or write callbacks on a `hyperIo` object to be called.
 *
 * Tasks are created by various functions:
 *
 * - hyperClientconnHandshake: Creates an HTTP client handshake task.
 * - hyperClientconnSend:      Creates a task to send a request on the client connection.
 * - hyperBodyData:            Creates a task that will poll a response body for the next buffer of data.
 * - hyperBodyForeach:         Creates a task to execute the callback with each body chunk received.
 *
 * Tasks then have a userdata associated with them using `hyperTaskSetUserdata`. This
 * is important, for instance, to associate a request id with a given request. When multiple
 * tasks are running on the same executor, this allows distinguishing tasks for different
 * requests.
 *
 * Tasks are then pushed onto an executor, and eventually yielded from hyperExecutorPoll:
 *
 * - hyperExecutorPush:        Push a task onto the executor.
 * - hyperExecutorPoll:        Polls the executor, trying to make progress on any tasks that have notified that they are ready again.
 *
 * Once a task is yielded from poll, retrieve its userdata, check its type,
 * and extract its value. This will require a case from void* to the appropriate type.
 *
 * Methods on hyperTask:
 *
 * - hyperTaskType:            Query the return type of this task.
 * - hyperTaskValue:           Takes the output value of this task.
 * - hyperTaskSetUserdata:    Set a user data pointer to be associated with this task.
 * - hyperTaskUserdata:        Retrieve the userdata that has been set via hyperTaskSetUserdata.
 * - hyperTaskFree:            Free a task.
 */
public open class HyperTask internal constructor(
    futureCtorArg: BoxFuture<BoxAny>,
    public var output: BoxAny?,
    public var userdata: UserDataPointer,
) {
    public var future: BoxFuture<BoxAny> = futureCtorArg
        internal set

    // ===== impl hyperTask =====
    public open fun outputType(): HyperTaskReturnType =
        when (val matchVal = this.output) {
            null -> HyperTaskReturnType.HyperTaskEmpty
            else -> {
                val value = matchVal
                value.asTaskType()
            }
        }

    public companion object {
        public operator fun invoke(
            future: BoxFuture<BoxAny>,
            output: BoxAny?,
            userdata: UserDataPointer,
        ): HyperTask = HyperTask(
            futureCtorArg = future,
            output = output,
            userdata = userdata,
        )

        public fun <Output, F> boxed(fut: F): HyperTask where F : Future<Output>, Output : IntoDynTaskType = HyperTask(future = Box.pin(fut.intoDynTaskType()), output = null, userdata = UserDataPointer(MutPtr(0L)))
    }
}

public open class TaskFuture(
    public var task: HyperTask?,
) : Future<HyperTask> {
    public open fun poll(cx: Context): Poll<HyperTask> =
        when (val matchVal = Pin.new((this.task ?: error("ffi task future polled after completion")).future).poll(cx)) {
            is Poll.Ready -> {
                val (value) = matchVal
                var task = (this.task.also { this.task = null } ?: error("ffi task future missing task after completion"))
                task.output = value
                Poll.Ready(task)
            }
            Poll.Pending -> Poll.Pending
        }

    public companion object
}

/**
 * An async context for a task that contains the related waker.
 *
 * This is provided to `hyperIo`s read and write callbacks. Currently
 * its only purpose is to provide access to the waker. See `hyperWaker`.
 *
 * Corresponding Rust type: <https://doc.rust-lang.org/std/task/struct.Context.html>
 */
public open class HyperContext(
    public var value: Context,
) {
    public var field0: Context
        get() = value
        set(v) {
            value = v
        }

    public companion object {
        // ===== impl hyperContext =====
        public fun wrap(cx: Context): HyperContext {
            // A struct with only one field has the same layout as that field.
            return transmuteWithLayouts<Context, HyperContext>(cx, NativeHandleTypeLayout<Context>(), NativeHandleTypeLayout<HyperContext>())
        }
    }
}

/**
 * A waker that is saved and used to waken a pending task.
 *
 * This is provided to `hyperIo`s read and write callbacks via `hyperContext`
 * and `hyperContextWaker`.
 *
 * When nonblocking I/O in one of those callbacks can't make progress (returns
 * `EAGAIN` or `EWOULDBLOCK`), the callback has to return to avoid blocking the
 * executor. But it also has to arrange to get called in the future when more
 * data is available. That's the role of the async context and the waker. The
 * waker can be used to tell the executor "this task is ready to make progress."
 *
 * The read or write callback, upon finding it can't make progress, must get a
 * waker from the context (`hyperContextWaker`), arrange for that waker to be
 * called in the future, and then return `HYPER_POLL_PENDING`.
 *
 * The arrangements for the waker to be called in the future are up to the
 * application, but usually it will involve one big `select(2)` loop that checks which
 * FDs are ready, and a correspondence between FDs and waker objects. For each
 * FD that is ready, the corresponding waker must be called. Then `hyperExecutorPoll`
 * must be called. That will cause the executor to attempt to make progress on each
 * woken task.
 *
 * Corresponding Rust type: <https://doc.rust-lang.org/std/task/struct.Waker.html>
 */
public open class HyperWaker(
    public var waker: Waker,
) {
    public companion object
}

/**
 * A descriptor for what type a `hyperTask` value is.
 */
public sealed class HyperTaskReturnType {
    /**
     * The value of this task is null (does not imply an error).
     */
    public data object HyperTaskEmpty : HyperTaskReturnType()

    /**
     * The value of this task is `hyperError *`.
     */
    public data object HyperTaskError : HyperTaskReturnType()

    /**
     * The value of this task is `hyperClientconn *`.
     */
    public data object HyperTaskClientconn : HyperTaskReturnType()

    /**
     * The value of this task is `hyperResponse *`.
     */
    public data object HyperTaskResponse : HyperTaskReturnType()

    /**
     * The value of this task is `hyperBuf *`.
     */
    public data object HyperTaskBuf : HyperTaskReturnType()

    private fun kmDiscriminant(): Int =
        when (this) {
            HyperTaskEmpty -> 0
            HyperTaskError -> 1
            HyperTaskClientconn -> 2
            HyperTaskResponse -> 3
            HyperTaskBuf -> 4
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

public interface AsTaskType {
    public fun asTaskType(): HyperTaskReturnType
}

public interface IntoDynTaskType {
    public fun intoDynTaskType(): BoxAny
}

public fun <Output, F> WeakExec.execute(fut: F) where F : Future<Output>, Output : AsTaskType {
    when (val matchVal = this.value.upgrade()) {
        null -> {}
        else -> {
            val exec = matchVal
            exec.spawn(HyperTask.boxed(fut))
        }
    }
}

public class WeakExecExecutorAdapter<F, Output>(
    public val value: WeakExec,
) : Executor<F> where F : Future<Output>, Output : AsTaskType {
    public override fun execute(fut: F) = this.value.execute(fut)
}

public fun <F, Output> WeakExec.asExecutor(): Executor<F> where F : Future<Output>, Output : AsTaskType = WeakExecExecutorAdapter<F, Output>(this)

// ===== impl hyperWaker =====

/**
 * Creates a new task executor.
 *
 * To avoid a memory leak, the executor must eventually be consumed by
 * `hyperExecutorFree`.
 */
public fun hyperExecutorNew(): ConstPtr =
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe({
        Arc.intoRaw(HyperExecutor.new())
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            ConstPtr(0L)
        } }
    }

/**
 * Frees an executor and any incomplete tasks still part of it.
 *
 * This should be used for any executor once it is no longer needed.
 */
public fun hyperExecutorFree(exec: ConstPtr) {
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure@{
        drop(run {
            check(!exec.isNull()) { "exec" + " must not be null" }
            if (exec.isNull()) {
                return@closure Unit
            }
            Arc.fromRaw(exec)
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
 * Push a task onto the executor.
 *
 * The executor takes ownership of the task, which must not be accessed
 * again.
 *
 * Ownership of the task will eventually be returned to the user from
 * `hyperExecutorPoll`.
 *
 * To distinguish multiple tasks running on the same executor, use
 * hyperTaskSetUserdata.
 */
public fun hyperExecutorPush(exec: ConstPtr, task: MutPtr): HyperCode {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure1@{
        val exec1 = run {
            check(!exec.isNull()) { "exec" + " must not be null" }
            if (exec.isNull()) {
                return@closure1 HyperCode.HypereInvalidArg
            }
            rustDerefPtr<HyperExecutor>(exec)
        }
        val task1 = run {
            check(!task.isNull()) { "task" + " must not be null" }
            if (task.isNull()) {
                return@closure1 HyperCode.HypereInvalidArg
            }
            Box.fromRaw((task).asConstPtr())
        }
        exec1.spawn(task1)
        HyperCode.HypereOk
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
 * Polls the executor, trying to make progress on any tasks that can do so.
 *
 * If any task from the executor is ready, returns one of them. The way
 * tasks signal being finished is internal to Hyper. The order in which tasks
 * are returned is not guaranteed. Use userdata to distinguish between tasks.
 *
 * To avoid a memory leak, the task must eventually be consumed by
 * `hyperTaskFree`.
 *
 * If there are no ready tasks, this returns `NULL`.
 */
public fun hyperExecutorPoll(exec: ConstPtr): MutPtr {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure2@{
        val exec1 = run {
            check(!exec.isNull()) { "exec" + " must not be null" }
            if (exec.isNull()) {
                return@closure2 MutPtr(0L)
            }
            rustDerefPtr<HyperExecutor>(exec)
        }
        when (val matchVal = exec1.pollNext()) {
            null -> MutPtr(0L)
            else -> {
                val task = matchVal
                Box.intoRaw(Box.new(task))
            }
        }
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
 * Free a task.
 *
 * This should only be used if the task isn't consumed by
 * `hyperClientconnHandshake` or taken ownership of by
 * `hyperExecutorPush`.
 */
public fun hyperTaskFree(task: MutPtr) {
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure3@{
        drop(run {
            check(!task.isNull()) { "task" + " must not be null" }
            if (task.isNull()) {
                return@closure3 Unit
            }
            Box.fromRaw((task).asConstPtr())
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
 * Takes the output value of this task.
 *
 * This must only be called once polling the task on an executor has finished
 * this task.
 *
 * Use `hyperTaskType` to determine the type of the `void *` return value.
 *
 * To avoid a memory leak, a non-empty return value must eventually be
 * consumed by a function appropriate for its type, one of
 * `hyperErrorFree`, `hyperClientconnFree`, `hyperResponseFree`, or
 * `hyperBufFree`.
 */
public fun hyperTaskValue(task: MutPtr): MutPtr {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure4@{
        val task1 = run {
            check(!task.isNull()) { "task" + " must not be null" }
            if (task.isNull()) {
                return@closure4 MutPtr(0L)
            }
            rustDerefPtr<HyperTask>(task)
        }
        when (val matchVal = task1.output.take()) {
            null -> {
                MutPtr(0L)
            }
            else -> {
                val value = matchVal
                val p = Box.intoRaw(Box.new(value)).cast()
                // protect from returning fake pointers to empty types
                if (p == NonNull.dangling<Any>().asPtr()) {
                    MutPtr(0L)
                } else {
                    p
                }
            }
        }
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
 * Query the return type of this task.
 */
public fun hyperTaskType(task: MutPtr): HyperTaskReturnType {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure5@{
        run {
            check(!task.isNull()) { "task" + " must not be null" }
            if (task.isNull()) {
                return@closure5 HyperTaskReturnType.HyperTaskEmpty
            }
            rustDerefPtr<HyperTask>(task)
        }
            .outputType()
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
 * Set a user data pointer to be associated with this task.
 *
 * This value will be passed to task callbacks, and can be checked later
 * with `hyperTaskUserdata`.
 *
 * This is useful for telling apart tasks for different requests that are
 * running on the same executor.
 */
public fun hyperTaskSetUserdata(task: MutPtr, userdata: MutPtr) {
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure6@{
        if (task.isNull()) {
            return@closure6
        }
        (UserDataPointer(userdata)).let { __rustFieldValue -> (task).let { targetPtr -> val targetLayout = NativeHandleTypeLayout<HyperTask>(); val currentValue = targetLayout.readNative(targetPtr.rawAddress); currentValue.userdata = __rustFieldValue; targetLayout.writeNative(targetPtr.rawAddress, currentValue) } }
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
 * Retrieve the userdata that has been set via `hyperTaskSetUserdata`.
 */
public fun hyperTaskUserdata(task: MutPtr): MutPtr {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure7@{
        run {
            check(!task.isNull()) { "task" + " must not be null" }
            if (task.isNull()) {
                return@closure7 MutPtr(0L)
            }
            rustDerefPtr<HyperTask>(task)
        }.userdata.value
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            MutPtr(0L)
        } }
    }
}

// ===== impl AsTaskType =====
public fun Unit.asTaskType(): HyperTaskReturnType = HyperTaskReturnType.HyperTaskEmpty

public fun Error.asTaskType(): HyperTaskReturnType = HyperTaskReturnType.HyperTaskError

public fun <T> T.intoDynTaskType(): BoxAny where T : AsTaskType = this

public fun <T> io.github.kotlinmania.hyper.error.Result<T>.intoDynTaskType(): BoxAny where T : IntoDynTaskType =
    when (this) { is Result.Ok<*, *> -> {
        val value = this.okValue()
        value.intoDynTaskType()
    }; is Result.Err<*, *> -> {
        val err = this.errValue()
        err
    } }

public fun <T> T?.intoDynTaskTypeNullable(): BoxAny where T : IntoDynTaskType =
    when (this) {
        null -> Unit.intoDynTaskType()
        else -> {
            val value = this!!
            value.intoDynTaskType()
        }
    }

/**
 * Creates a waker associated with the task context.
 *
 * The waker can be used to inform the task's executor that the task is
 * ready to make progress (using `hyperWakerWake`).
 *
 * Typically this only needs to be called once, but it can be called
 * multiple times, returning a new waker each time.
 *
 * To avoid a memory leak, the waker must eventually be consumed by
 * `hyperWakerFree` or `hyperWakerWake`.
 */
public fun hyperContextWaker(cx: MutPtr): MutPtr {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure8@{
        val waker =
            run {
                check(!cx.isNull()) { "cx" + " must not be null" }
                if (cx.isNull()) {
                    return@closure8 MutPtr(0L)
                }
                rustDerefPtr<HyperContext>(cx)
            }.value
                .waker()
                .clone()
        Box.intoRaw(Box.new(HyperWaker(waker = waker)))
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
 * Free a waker.
 *
 * This should only be used if the request isn't consumed by
 * `hyperWakerWake`.
 */
public fun hyperWakerFree(waker: MutPtr) {
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure9@{
        drop(run {
            check(!waker.isNull()) { "waker" + " must not be null" }
            if (waker.isNull()) {
                return@closure9 Unit
            }
            Box.fromRaw((waker).asConstPtr())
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
 * Wake up the task associated with a waker.
 *
 * This does not do work towards associated task. Instead, it signals
 * to the task's executor that the task is ready to make progress. The
 * application is responsible for calling hyperExecutorPoll, which
 * will in turn do work on all tasks that are ready to make progress.
 *
 * NOTE: This consumes the waker. You should not use or free the waker afterwards.
 */
public fun hyperWakerWake(waker: MutPtr) {
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure10@{
        val waker1 = run {
            check(!waker.isNull()) { "waker" + " must not be null" }
            if (waker.isNull()) {
                return@closure10 Unit
            }
            Box.fromRaw((waker).asConstPtr())
        }
        waker1.waker.wake()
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
