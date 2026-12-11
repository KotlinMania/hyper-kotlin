// port-lint: tests ffi/http_types.rs
package io.github.kotlinmania.hyper.ffi

import io.github.kotlinmania.http.version.Version
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.ffi.primitives.CInt
import io.github.kotlinmania.rustlang.core.mem.NativeHandleTypeLayout
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.asPtr
import io.github.kotlinmania.rustlang.core.mem.linearSliceView
import io.github.kotlinmania.rustlang.core.mem.withStackFrame
import io.github.kotlinmania.rustlang.core.ptr.ConstPtr
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.ptr.MutRef
import io.github.kotlinmania.rustlang.core.ptr.constptr.read
import io.github.kotlinmania.rustlang.core.ptr.mutptr.read
import io.github.kotlinmania.rustlang.core.slice.asMutPtr
import io.github.kotlinmania.rustlang.core.slice.asPtr

public fun interface FnCallback {
    public operator fun invoke(arg0: MutPtr, arg1: MutPtr)
}

public fun interface FnCallback1 {
    public operator fun invoke(arg0: MutPtr, arg1: ConstPtr, arg2: SizeT, arg3: ConstPtr, arg4: SizeT): CInt
}

public class HttpTypesInlineTests {
    @kotlin.test.Test
    public fun testHeadersForeachCasesPreserved() {
        fun concat(vec: MutPtr, name: ConstPtr, nameLen: Int, value: ConstPtr, valueLen: Int): CInt {
            run {
                val vec1 = MutRef(((MutPtr(vec.rawAddress, vec.rawMeta))).rawAddress, Vec.typeLayout(PrimitiveLayouts.U8))
                val name1 = linearSliceView(name, nameLen, PrimitiveLayouts.U8)
                val value1 = linearSliceView(value, valueLen, PrimitiveLayouts.U8)
                (vec1).read().extend(name1)
                (vec1).read().extend(": ".encodeToByteArray())
                (vec1).read().extend(value1)
                (vec1).read().extend("\r\n".encodeToByteArray())
            }
            return HYPER_ITER_CONTINUE
        }
        withStackFrame { stackFrame ->
            val localStorageL597C8 = stackFrame.alloc(NativeHandleTypeLayout<Any?>(), HyperHeaders.default())
            val name1 = "Set-CookiE".encodeToByteArray()
            val value1 = "a=b".encodeToByteArray()
            hyperHeadersAdd(localStorageL597C8.asMutPtr(), name1.asPtr(), name1.size.toULong(), value1.asPtr(), value1.size.toULong())
            val name2 = "SET-COOKIE".encodeToByteArray()
            val value2 = "c=d".encodeToByteArray()
            hyperHeadersAdd(localStorageL597C8.asMutPtr(), name2.asPtr(), name2.size.toULong(), value2.asPtr(), value2.size.toULong())
            val localStorageL619C8 = stackFrame.alloc(NativeHandleTypeLayout<Vec<UByte, Global>>(), Vec.new<UByte>(PrimitiveLayouts.U8))
            hyperHeadersForeach(localStorageL597C8.asConstPtr(), ::concat, (MutPtr(localStorageL619C8.rawAddress)).let { ptrSrc -> MutPtr(ptrSrc.rawAddress, ptrSrc.rawMeta) })
            check(localStorageL619C8.read() == "Set-CookiE: a=b\r\nSET-COOKIE: c=d\r\n".encodeToByteArray())
        }
    }
}
