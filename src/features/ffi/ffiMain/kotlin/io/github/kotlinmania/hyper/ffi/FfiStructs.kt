package io.github.kotlinmania.hyper.ffi

import io.github.kotlinmania.rustlang.core.mem.FieldSpec
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.ptr.MutPtr

public open class UserDataPointer internal constructor(
    valueCtorArg: MutPtr,
) {
    public var value: MutPtr = valueCtorArg
        internal set

    public var field0: MutPtr
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): UserDataPointer = UserDataPointer(value)

    // We don't actually know anything about this pointer, it's up to the user
    // to do the right thing.

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<UserDataPointer> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "UserDataPointer",
                    fields = listOf(
                        FieldSpec("value", 8L, 8L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    UserDataPointer(
                        (PrimitiveLayouts.mutPtrLayout(64)).readNative(addr),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.mutPtrLayout(64)).writeNative(addr, value.value)
                },
            )

        public fun typeLayout(): StructTypeLayout<UserDataPointer> = TYPE_LAYOUT

        public operator fun invoke(
            value: MutPtr,
        ): UserDataPointer = UserDataPointer(
            valueCtorArg = value,
        )
    }
}
