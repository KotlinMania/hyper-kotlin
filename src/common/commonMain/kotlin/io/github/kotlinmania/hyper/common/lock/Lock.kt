// port-lint: source common/lock.rs
package io.github.kotlinmania.hyper.common.lock

import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.std.sync.poison.LockResult

public interface LockResultExt<T> {
    public fun panicIfPoisoned(): T
}

public fun <T> LockResult<T>.panicIfPoisoned(): T =
    when (this) { is Result.Ok<*, *> -> {
        val inner = this.okValue()
        inner
    }; is Result.Err<*, *> -> {
        val err = this.errValue()
        error("lock poisoned by panic: $err")
    } }
