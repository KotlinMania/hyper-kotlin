package io.github.kotlinmania.hyper.proto.h2

import io.github.kotlinmania.bytes.buf.bufimpl.Buf
import io.github.kotlinmania.hyper.proto.h1.io.advance
import io.github.kotlinmania.hyper.proto.h1.io.chunk
import io.github.kotlinmania.hyper.proto.h1.io.remaining
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.io.cursor.Cursor
import io.github.kotlinmania.rustlang.core.io.ioslice.IoSlice
import io.github.kotlinmania.rustlang.core.result.Result

public open class MessageKind(
    public val handle: Long = -1L,
) {
    public val ptr: Long get() = handle
}

public interface SendStreamExt {
    public fun onUserErr(err: Error): io.github.kotlinmania.hyper.error.Error

    public fun sendEosFrame(): io.github.kotlinmania.hyper.error.Result<Unit>
}

public sealed class SendBuf<B> {
    public data class Buf<B>(
        public var value: B,
    ) : SendBuf<B>()
    public class Cursor<B> internal constructor(valueCtorArg: io.github.kotlinmania.rustlang.core.io.cursor.Cursor<List<UByte>>) : SendBuf<B>() {
        public var value: io.github.kotlinmania.rustlang.core.io.cursor.Cursor<List<UByte>> = valueCtorArg
            internal set

        public operator fun component1(): io.github.kotlinmania.rustlang.core.io.cursor.Cursor<List<UByte>> = this.value

        public fun copy(value: io.github.kotlinmania.rustlang.core.io.cursor.Cursor<List<UByte>> = this.value): Cursor<B> = Cursor<B>(valueCtorArg = value)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Cursor<*>) return false
            if (this.value != other.value) return false
            return true
        }

        override fun hashCode(): Int = this.value.hashCode()

        public companion object {
            public operator fun <B> invoke(
                value: io.github.kotlinmania.rustlang.core.io.cursor.Cursor<List<UByte>>,
            ): Cursor<B> = Cursor<B>(
                valueCtorArg = value,
            )
        }
    }
    public class None<B>() : SendBuf<B>()
}

public fun <B : Buf> SendBuf<B>.remaining(): Int =
    when (this) {
        is SendBuf.Buf -> {
            val (b) = this
            b.remaining()
        }
        is SendBuf.Cursor -> {
            val (c) = this
            c.remaining()
        }
        is SendBuf.None -> 0
    }

public fun <B : Buf> SendBuf<B>.chunk(): List<UByte> =
    when (this) {
        is SendBuf.Buf -> {
            val (b) = this
            b.chunk()
        }
        is SendBuf.Cursor -> {
            val (c) = this
            c.chunk()
        }
        is SendBuf.None -> listOf()
    }

public fun <B : Buf> SendBuf<B>.advance(cnt: Int) {
    when (this) {
        is SendBuf.Buf -> {
            val (b) = this
            b.advance(cnt)
        }
        is SendBuf.Cursor -> {
            val (c) = this
            c.advance(cnt)
        }
        is SendBuf.None -> {}
    }
}

public fun <B : Buf> SendBuf<B>.chunksVectored(dst: MutableList<IoSlice>): Int =
    when (this) {
        is SendBuf.Buf -> {
            val (b) = this
            b.chunksVectored(dst)
        }
        is SendBuf.Cursor -> {
            val (c) = this
            c.chunksVectored(dst)
        }
        is SendBuf.None -> 0
    }
