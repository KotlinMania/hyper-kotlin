// port-lint: source body/length.rs
package io.github.kotlinmania.hyper.body.length

import io.github.kotlinmania.hyper.error.Parse
import io.github.kotlinmania.rustlang.core.fmt.DebugTuple
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.mem.FieldSpec
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.result.Result

public open class DecodedLength(
    public var value: ULong,
) {
    public var field0: ULong
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): DecodedLength = DecodedLength(value)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is DecodedLength) return false
        if (this.value != other.value) return false
        return true
    }

    override fun hashCode(): Int = this.value.hashCode()

    /**
     * Converts to an Option<u64> representing a Known or Unknown length.
     */
    public open fun intoOpt(): ULong? =
        when (this) {
            DecodedLength.CHUNKED, DecodedLength.CLOSE_DELIMITED -> null
            else -> {
                val known = this.value
                known
            }
        }

    public open fun subIf(amt: ULong) {
        when (this) {
            DecodedLength.CHUNKED, DecodedLength.CLOSE_DELIMITED -> Unit
            else -> {
                var known = this.value
                try {
                    known -= amt
                } finally {
                    this.value = known
                }
            }
        }
    }

    public open fun fmt(f: StringBuilder): Result<Unit, Error> =
        when (this) {
            DecodedLength.CLOSE_DELIMITED -> run {
                f.append("CLOSE_DELIMITED")
                Result.Ok<Unit, Error>(Unit)
            }
            DecodedLength.CHUNKED -> run {
                f.append("CHUNKED")
                Result.Ok<Unit, Error>(Unit)
            }
            else -> {
                val n = this.value
                run {
                    DebugTuple(f, "DecodedLength").field(n).finish()
                    Result.Ok<Unit, Error>(Unit)
                }
            }
        }

    public open fun fmtDisplay(f: StringBuilder): Result<Unit, Error> =
        when (this) {
            DecodedLength.CLOSE_DELIMITED -> run {
                f.append("close-delimited")
                Result.Ok<Unit, Error>(Unit)
            }
            DecodedLength.CHUNKED -> run {
                f.append("chunked encoding")
                Result.Ok<Unit, Error>(Unit)
            }
            DecodedLength.ZERO -> run {
                f.append("empty")
                Result.Ok<Unit, Error>(Unit)
            }
            else -> {
                val n = this.value
                run {
                    f.append("content-length ($n bytes)")
                    Result.Ok<Unit, Error>(Unit)
                }
            }
        }

    override fun toString(): String = StringBuilder().also { this.fmt(it) }.toString()

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<DecodedLength> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "DecodedLength",
                    fields = listOf(
                        FieldSpec("value", 8L, 8L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    DecodedLength(
                        (PrimitiveLayouts.U64).readNative(addr),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.U64).writeNative(addr, value.value)
                },
            )

        public fun typeLayout(): StructTypeLayout<DecodedLength> = TYPE_LAYOUT

        public fun from(len: ULong?): DecodedLength =
            (len?.let({ len1 ->
                // If the length is u64.Max, oh well, just reported chunked.
                DecodedLength.checkedNew(len1).ok()
            }) ?: DecodedLength.CHUNKED)

        public val CLOSE_DELIMITED: DecodedLength
            get() = DecodedLength(ULong.MAX_VALUE)

        public val CHUNKED: DecodedLength
            get() = DecodedLength(ULong.MAX_VALUE - 1uL)

        public val ZERO: DecodedLength
            get() = DecodedLength(0uL)

        /**
         * Checks the `ULong` is within the maximum allowed for content-length.
         */
        public fun checkedNew(len: ULong): Result<DecodedLength, Parse<*>> =
            if (len <= MAX_LEN) {
                Result.Ok<DecodedLength, Parse<*>>(DecodedLength(len))
            } else {
                Result.Err<DecodedLength, Parse<*>>(Parse.TooLarge)
            }
    }
}
