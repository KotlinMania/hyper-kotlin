// port-lint: source common/future.rs
package io.github.kotlinmania.hyper.common.future

import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

// Note: replace with `std.future.pollFn` once MSRV >= 1.64
public fun <T> pollFn(f: (Context) -> Poll<T>): PollFn<(Context) -> Poll<T>> = PollFn(f = f)

public open class PollFn<F>(
    public var f: F,
) {
    public companion object
}

public fun <T> (PollFn<(Context) -> Poll<T>>).poll(cx: Context): Poll<T> = (this.asMut().f)(cx)
