// port-lint: source common/time.rs
package io.github.kotlinmania.hyper.common.time

import io.github.kotlinmania.hyper.proto.h1.io.reset
import io.github.kotlinmania.hyper.rt.timer.Sleep
import io.github.kotlinmania.hyper.rt.timer.Timer
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.std.time.Instant

/**
 * A user-provided timer to time background tasks.
 */
public sealed class Time {
    public data class Timer(
        public var value: io.github.kotlinmania.hyper.rt.timer.Timer,
    ) : Time()
    public data object Empty : Time()

    public open fun fmt(f: StringBuilder): Result<Unit, Error> =
        run {
            debugStructNew(f, "Time").finish()
            Result.Ok<Unit, Error>(Unit)
        }

    public open fun now(): Instant =
        when (this) {
            Time.Empty -> Instant.now()
            is Time.Timer -> {
                val (t) = this
                t.now()
            }
        }

    public open fun reset(sleep: Pin<Sleep>, newDeadline: Instant) {
        when (this) {
            Time.Empty -> {
                error("You must supply a timer.")
            }
            is Time.Timer -> {
                val (t) = this
                t.reset(sleep, newDeadline)
            }
        }
    }
}
