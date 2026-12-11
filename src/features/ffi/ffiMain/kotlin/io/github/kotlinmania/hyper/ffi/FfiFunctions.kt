package io.github.kotlinmania.hyper.ffi

import io.github.kotlinmania.rustlang.core.mem.asPtr
import io.github.kotlinmania.rustlang.core.panic.unwindsafe.AssertUnwindSafe
import io.github.kotlinmania.rustlang.core.ptr.ConstPtr
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.asPtr

/**
 * Returns a static ASCII (null terminated) string of the hyper version.
 */
public fun hyperVersion(): ConstPtr =
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe({
        VERSION_CSTR.encodeToByteArray().asPtr()
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            ConstPtr(0L)
        } }
    }
