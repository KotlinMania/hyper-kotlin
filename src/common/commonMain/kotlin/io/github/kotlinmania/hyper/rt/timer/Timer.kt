// port-lint: source rt/timer.rs
package io.github.kotlinmania.hyper.rt.timer

import io.github.kotlinmania.rustlang.core.RustTypeId
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.mem.mutPtrFromRustCast
import io.github.kotlinmania.rustlang.core.mem.rustDerefPtr
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.rustlang.std.time.Instant

// Provides a timer trait with timer-like functions.
//
// Example using tokio timer:
// ```kotlin
// import hyper.rt.Sleep
// import hyper.rt.Timer
// import io.github.kotlinmania.rustlang.core.time.Duration
// import io.github.kotlinmania.rustlang.std.future.Future
// import io.github.kotlinmania.rustlang.std.pin.Pin
// import io.github.kotlinmania.rustlang.std.task.Context
// import io.github.kotlinmania.rustlang.std.task.Poll
// import io.github.kotlinmania.rustlang.std.time.Instant
// import pinprojectlite.pinProject
//
// open class TokioTimer : Timer {
//     public open fun clone(): TokioTimer = TokioTimer()
//
//     override fun toString(): String = "TokioTimer()"
//
//     public open fun sleep(duration: Duration): Pin<Sleep> {
//         return Holder.pin(TokioSleep(inner = tokio.time.sleep(duration)))
//     }
//
//     public open fun sleepUntil(deadline: Instant): Pin<Sleep> {
//         return Holder.pin(TokioSleep(inner = tokio.time.sleepUntil(deadline.into())))
//     }
//
//     public open fun reset(sleep: Pin<Sleep>, newDeadline: Instant) {
//         when (val matchVal = sleep.asMut().downcastMutPin<TokioSleep>()) {
//             null -> {}
//             else -> {
//                 val sleep1 = matchVal
//                 sleep1.reset(newDeadline.into())
//             }
//         }
//     }
// }
// fun TokioSleep.poll(cx: Context): Poll<Unit> {
//     return this.project().inner.poll(cx)
// }
// fun TokioSleep.reset(deadline: Instant) {
//     this.project().inner.asMut().reset(deadline.into())
// }
// pinProject(TokioSleep, pin, inner, tokio, time, Sleep)
// ```

/**
 * A timer which provides timer-like functions.
 */
public interface Timer {
    /**
     * Return a future that resolves in `duration` time.
     */
    public fun sleep(duration: Duration): Pin<Sleep>

    /**
     * Return a future that resolves at `deadline`.
     */
    public fun sleepUntil(deadline: Instant): Pin<Sleep>

    /**
     * Return an `Instant` representing the current time.
     *
     * The default implementation returns [Instant.now].
     */
    public fun now(): Instant = Instant.now()

    /**
     * Reset a future to resolve at `newDeadline` instead.
     */
    public fun reset(sleep: Pin<Sleep>, newDeadline: Instant) {
        var sleep1 = sleep
        sleep1 = this.sleepUntil(newDeadline)
    }
}

/**
 * A future returned by a `Timer`.
 */
public interface Sleep : Future<Unit> {
    /**
     * This method is private and can not be implemented by downstream crates.
     */
    public fun typeId(arg0: Sealed): RustTypeId = RustTypeId.of<Sleep>()
}

// This is a re-implementation of downcast methods from `std.any.Any`.

/**
 * Check whether the type is the same as `T`.
 */
public inline fun <reified T> Sleep.isMatch(): Boolean where T : Sleep = this.typeId(Sealed()) == RustTypeId.of<T>()

/**
 * Downcast a pinned `Sleep` object to its original type.
 */
public inline fun <reified T> Sleep.downcastMutPin(): Pin<T>? where T : Sleep =
    if (this.isMatch<T>()) {
        // SAFETY:
        // 1. `self.is<T>()` guarantees that the underlying object is indeed of type `T`.
        // 2. We use `Pin.intoInnerUnchecked` to gain mutable access to the underlying
        // value because we are maintaining the pinning contract.
        // 3. We convert the reference to `dynamic Sleep` to a reference to `T` via raw pointers.
        // Since we've verified the type, this is a sound downcast.
        // 4. `Pin.newUnchecked` is safe here because the original object was already pinned,
        // and by pinning the downcasted reference, we continue to uphold the pinning guarantee
        // that the object will not be moved.
        run {
            val inner = Pin.intoInnerUnchecked(this)
            Pin.newUnchecked(rustDerefPtr<Pin<T>>((mutPtrFromRustCast(inner))))
        }
    } else {
        null
    }

public open class Sealed {
    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<Sealed> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "Sealed",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    Sealed()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<Sealed> = TYPE_LAYOUT
    }
}
