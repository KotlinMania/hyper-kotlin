// port-lint: tests error.rs
package io.github.kotlinmania.hyper.error

import io.github.kotlinmania.rustlang.core.mem.NativeHandleTypeLayout
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.sizeOf

// Error and Result module.

internal fun <T> assertSendSync() {}

public class ErrorInlineTests {
    @kotlin.test.Test
    public fun errorSatisfiesSendSync() {
        assertSendSync<Error>()
    }

    @kotlin.test.Test
    public fun errorSizeOf() {
        check(sizeOf<Error>(typeLayoutT = NativeHandleTypeLayout<Error>()) == sizeOf<Int>(typeLayoutT = PrimitiveLayouts.USIZE32))
    }
}
