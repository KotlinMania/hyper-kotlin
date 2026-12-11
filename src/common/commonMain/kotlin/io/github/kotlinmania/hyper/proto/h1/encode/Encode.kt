// port-lint: source proto/h1/encode.rs
@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.hyper.proto.h1.encode

import io.github.kotlinmania.bytes.buf.bufimpl.Buf
import io.github.kotlinmania.bytes.buf.chain.Chain
import io.github.kotlinmania.bytes.buf.take.Take
import io.github.kotlinmania.bytes.buf.take.advance
import io.github.kotlinmania.bytes.buf.take.chunk
import io.github.kotlinmania.bytes.buf.take.remaining
import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.http.header.map.HeaderMap
import io.github.kotlinmania.http.header.name.AUTHORIZATION
import io.github.kotlinmania.http.header.name.CACHE_CONTROL
import io.github.kotlinmania.http.header.name.CONTENT_ENCODING
import io.github.kotlinmania.http.header.name.CONTENT_LENGTH
import io.github.kotlinmania.http.header.name.CONTENT_RANGE
import io.github.kotlinmania.http.header.name.CONTENT_TYPE
import io.github.kotlinmania.http.header.name.HOST
import io.github.kotlinmania.http.header.name.HeaderName
import io.github.kotlinmania.http.header.name.MAX_FORWARDS
import io.github.kotlinmania.http.header.name.SET_COOKIE
import io.github.kotlinmania.http.header.name.TE
import io.github.kotlinmania.http.header.name.TRAILER
import io.github.kotlinmania.http.header.name.TRANSFER_ENCODING
import io.github.kotlinmania.hyper.proto.h1.io.WriteBuf
import io.github.kotlinmania.hyper.proto.h1.role.writeHeaders
import io.github.kotlinmania.hyper.proto.h1.role.writeHeadersTitleCase
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.cmp.Ordering
import io.github.kotlinmania.rustlang.core.convert.num.tryFrom
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.io.ioslice.IoSlice
import io.github.kotlinmania.rustlang.core.io.write.Write
import io.github.kotlinmania.rustlang.core.mem.FieldSpec
import io.github.kotlinmania.rustlang.core.mem.PrimitiveArrayLayouts
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.mem.kmCompareValues
import io.github.kotlinmania.rustlang.core.mem.sizeOf
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.tracing.debug
import io.github.kotlinmania.tracing.trace

public typealias StaticBuf = List<UByte>

/**
 * Encoders to handle different Transfer-Encodings.
 */
public open class Encoder(
    public var kind: Kind,
    internal var isLast: Boolean,
) {
    public open fun clone(): Encoder = Encoder(kind, isLast)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is Encoder) return false
        if (this.kind != other.kind) return false
        if (this.isLast != other.isLast) return false
        return true
    }

    override fun hashCode(): Int {
        var result = this.kind.hashCode()
        result = 31 * result + this.isLast.hashCode()
        return result
    }

    override fun toString(): String = "Encoder(kind=$kind, isLast=$isLast)"

    public open fun intoChunkedWithTrailingFields(trailers: Vec<HeaderName, Global>): Encoder =
        when (this.kind) {
            is Kind.Chunked -> Encoder(kind = Kind.Chunked(trailers), isLast = this.isLast)
            else -> this
        }

    public open fun isEof(): Boolean =
        run {
            val matchVal = this.kind
            when {
                matchVal is Kind.Length && matchVal.value == 0 -> true
                else -> false
            }
        }

    public open fun isLast(): Boolean = this.isLast

    public open fun isCloseDelimited(): Boolean =
        when (this.kind) {
            else -> false
        }

    public open fun isChunked(): Boolean =
        when (this.kind) {
            is Kind.Chunked -> true
            else -> false
        }

    public open fun <B> end(): Result<EncodedBuf<B>?, NotEof> =
        run {
            val matchVal = this.kind
            when {
                matchVal is Kind.Length && matchVal.value == 0 -> Result.Ok<EncodedBuf<B>?, NotEof>(null)
                matchVal is Kind.Chunked -> Result.Ok<EncodedBuf<B>?, NotEof>(EncodedBuf.fromStatic("0\r\n\r\n".encodeToByteArray()))
                matchVal is Kind.Length -> {
                    val (n) = matchVal
                    Result.Err<EncodedBuf<B>?, NotEof>(NotEof(n))
                }
                else -> error("unreachable")
            }
        }

    public open fun <B> encode(msg: B): EncodedBuf<B> where B : Buf {
        val len = msg.remaining()
        check(len > 0) { "encode() called with empty buf" }
        val kind =
            when (val matchVal = this.kind) {
                is Kind.Chunked -> {
                    run {
                        trace("encoding chunked {}B", len)
                    }
                    val buf = ChunkSize.new(len).chain(msg).chain((("\r\n".encodeToByteArray() as Any?) as List<UByte>))
                    BufKind.Chunked(buf)
                }
                is Kind.Length -> {
                    var (remaining) = matchVal
                    try {
                        run {
                            trace("sized write, len = {}", len)
                        }
                        run {
                            val matchVal1 = Int.tryFrom(remaining)
                            when {
                                // Holding more than is owed, so write only what is left.
                                matchVal1 is Result.Ok && matchVal1.okValue() < len -> {
                                    val limit = matchVal1.okValue()
                                    remaining = 0uL
                                    BufKind.Limited(msg.take(limit))
                                }
                                // Ok(_) => Owed at least what we hold, write all of it.
                                // Err(_) => Owed more than `Int` can represent, write all of it.
                                matchVal1 is Result.Ok -> {
                                    remaining -= len.toULong()
                                    BufKind.Exact(msg)
                                }
                                matchVal1 is Result.Err -> {
                                    remaining -= len.toULong()
                                    BufKind.Exact(msg)
                                }
                                else -> error("unreachable")
                            }
                        }
                    } finally {
                                        matchVal.value = remaining
                    }
                }
            }
        return EncodedBuf(kind = kind)
    }

    public open fun <B> encodeTrailers(trailers: HeaderMap, titleCaseHeaders: Boolean): EncodedBuf<B>? {
        run {
            trace("encoding trailers")
        }
        return run {
            val matchVal = this.kind
            when {
                matchVal is Kind.Chunked && matchVal.value != null -> {
                    val allowedTrailerFields = matchVal.value!!
                    val allowedSet: MutableSet<HeaderName> = allowedTrailerFields.iter().toMutableSet()
                    var curName = null
                    var allowedTrailers = HeaderMap.new()
                    for ((optName, value) in trailers) {
                        if (optName != null) {
                            val n = optName
                            curName = n
                        }
                        val name = (curName ?: error("current header name"))
                        if (allowedSet.contains(name)) {
                            if (isValidTrailerField(name)) {
                                allowedTrailers.append(name, value)
                            } else {
                                run {
                                    debug("trailer field is not valid: {}", name)
                                }
                            }
                        } else {
                            run {
                                debug("trailer header name not found in trailer header: {}", name)
                            }
                        }
                    }
                    val buf = Vec.new()
                    if (titleCaseHeaders) {
                        writeHeadersTitleCase(allowedTrailers, buf)
                    } else {
                        writeHeaders(allowedTrailers, buf)
                    }
                    if (buf.isEmpty()) {
                        return null
                    }
                    EncodedBuf(kind = BufKind.Trailers("0\r\n".encodeToByteArray().chain(Bytes.from(buf.asSlice())).chain("\r\n".encodeToByteArray())))
                }
                matchVal is Kind.Chunked && matchVal.value == null -> {
                    run {
                        debug("attempted to encode trailers, but the trailer header is not set")
                    }
                    null
                }
                else -> {
                    run {
                        debug("attempted to encode trailers for non-chunked response")
                    }
                    null
                }
            }
        }
    }

    public open fun <B> encodeAndEnd(msg: B, dst: WriteBuf<EncodedBuf<B>>): Result<Boolean, NotEof> where B : Buf {
        val len = msg.remaining()
        check(len > 0) { "encode() called with empty buf" }
        return when (val matchVal = this.kind) {
            is Kind.Chunked -> {
                run {
                    trace("encoding chunked {}B", len)
                }
                val buf = ChunkSize.new(len).chain(msg).chain((("\r\n0\r\n\r\n".encodeToByteArray() as Any?) as List<UByte>))
                dst.buffer(buf)
                Result.Ok<Boolean, NotEof>(!this.isLast)
            }
            is Kind.Length -> {
                val (remaining) = matchVal
                run {
                    trace("sized write, len = {}", len)
                }
                when (kmCompareValues((len.toULong()), remaining).let { cmpSign ->
                    when {
                        cmpSign < 0 -> Ordering.Less
                        cmpSign > 0 -> Ordering.Greater
                        else -> Ordering.Equal
                    }
                }) {
                    Ordering.Equal -> {
                        dst.buffer(msg)
                        Result.Ok<Boolean, NotEof>(!this.isLast)
                    }
                    Ordering.Greater -> {
                        dst.buffer(msg.take(remaining.toInt()))
                        Result.Ok<Boolean, NotEof>(!this.isLast)
                    }
                    Ordering.Less -> {
                        dst.buffer(msg)
                        Result.Err<Boolean, NotEof>(NotEof(remaining - len.toULong()))
                    }
                }
            }
        }
    }

    public companion object {
        public fun new(kind: Kind): Encoder = Encoder(kind = kind, isLast = false)

        public fun chunked(): Encoder = Encoder.new(Kind.Chunked(null))

        public fun length(len: ULong): Encoder = Encoder.new(Kind.Length(len))
    }
}

public open class EncodedBuf<B>(
    public var kind: BufKind<B>,
) {
    override fun toString(): String = "EncodedBuf(kind=$kind)"

    public companion object {
        public fun <B> fromStatic(buf: StaticBuf): EncodedBuf<B> = EncodedBuf(kind = BufKind.Static(buf))
    }
}

public open class NotEof(
    public var value: ULong,
) : Error {
    public var field0: ULong
        get() = value
        set(v) {
            value = v
        }

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            f.append("early end, expected ${this.value} more bytes")
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    override fun toString(): String = StringBuilder().also { this.fmt(it) }.toString()

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<NotEof> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "NotEof",
                    fields = listOf(
                        FieldSpec("value", 8L, 8L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    NotEof(
                        (PrimitiveLayouts.U64).readNative(addr),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.U64).writeNative(addr, value.value)
                },
            )

        public fun typeLayout(): StructTypeLayout<NotEof> = TYPE_LAYOUT
    }
}

public sealed class Kind {
    /**
     * An Encoder for when Transfer-Encoding includes `chunked`.
     */
    public class Chunked internal constructor(valueCtorArg: Vec<HeaderName, Global>?) : Kind() {
        public var value: Vec<HeaderName, Global>? = valueCtorArg
            internal set

        public operator fun component1(): Vec<HeaderName, Global>? = this.value

        public fun copy(value: Vec<HeaderName, Global>? = this.value): Chunked = Chunked(valueCtorArg = value)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Chunked) return false
            if (this.value != other.value) return false
            return true
        }

        override fun hashCode(): Int = (this.value?.hashCode() ?: 0)

        public companion object {
            public operator fun invoke(
                value: Vec<HeaderName, Global>?,
            ): Chunked = Chunked(
                valueCtorArg = value,
            )
        }
    }

    /**
     * An Encoder for when Content-Length is set.
     *
     * Enforces that the body is not longer than the Content-Length header.
     */
    public data class Length(
        public var value: ULong,
    ) : Kind()

    public fun rustEquals(other: Kind): Boolean = this == other
}

public sealed class BufKind<B> {
    public data class Exact<B>(
        public var value: B,
    ) : BufKind<B>()
    public data class Limited<B>(
        public var value: Take<B>,
    ) : BufKind<B>()
    public class Chunked<B> internal constructor(valueCtorArg: Chain<Chain<ChunkSize, B>, StaticBuf>) : BufKind<B>() {
        public var value: Chain<Chain<ChunkSize, B>, StaticBuf> = valueCtorArg
            internal set

        public operator fun component1(): Chain<Chain<ChunkSize, B>, StaticBuf> = this.value

        public fun copy(value: Chain<Chain<ChunkSize, B>, StaticBuf> = this.value): Chunked<B> = Chunked<B>(valueCtorArg = value)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Chunked<*>) return false
            if (this.value != other.value) return false
            return true
        }

        override fun hashCode(): Int = this.value.hashCode()

        public companion object {
            public operator fun <B> invoke(
                value: Chain<Chain<ChunkSize, B>, StaticBuf>,
            ): Chunked<B> = Chunked<B>(
                valueCtorArg = value,
            )
        }
    }
    public data class Static<B>(
        public var value: StaticBuf,
    ) : BufKind<B>()
    public class Trailers<B> internal constructor(valueCtorArg: Chain<Chain<StaticBuf, Bytes>, StaticBuf>) : BufKind<B>() {
        public var value: Chain<Chain<StaticBuf, Bytes>, StaticBuf> = valueCtorArg
            internal set

        public operator fun component1(): Chain<Chain<StaticBuf, Bytes>, StaticBuf> = this.value

        public fun copy(value: Chain<Chain<StaticBuf, Bytes>, StaticBuf> = this.value): Trailers<B> = Trailers<B>(valueCtorArg = value)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Trailers<*>) return false
            if (this.value != other.value) return false
            return true
        }

        override fun hashCode(): Int = this.value.hashCode()

        public companion object {
            public operator fun <B> invoke(
                value: Chain<Chain<StaticBuf, Bytes>, StaticBuf>,
            ): Trailers<B> = Trailers<B>(
                valueCtorArg = value,
            )
        }
    }
}

internal fun isValidTrailerField(name: HeaderName): Boolean =
    !when (name) {
        AUTHORIZATION, CACHE_CONTROL, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, HOST, MAX_FORWARDS, SET_COOKIE, TRAILER, TRANSFER_ENCODING, TE -> true
        else -> false
    }

public fun <B> EncodedBuf<B>.remaining(): Int where B : Buf =
    when (val matchVal = this.kind) {
        is BufKind.Exact -> {
            val (b) = matchVal
            b.remaining()
        }
        is BufKind.Limited -> {
            val (b1) = matchVal
            b1.remaining()
        }
        is BufKind.Chunked -> {
            val (b2) = matchVal
            b2.remaining()
        }
        is BufKind.Static -> {
            val (b3) = matchVal
            b3.remaining()
        }
        is BufKind.Trailers -> {
            val (b4) = matchVal
            b4.remaining()
        }
    }

public fun <B> EncodedBuf<B>.chunk(): List<UByte> where B : Buf =
    when (val matchVal = this.kind) {
        is BufKind.Exact -> {
            val (b) = matchVal
            b.chunk()
        }
        is BufKind.Limited -> {
            val (b1) = matchVal
            b1.chunk()
        }
        is BufKind.Chunked -> {
            val (b2) = matchVal
            b2.chunk()
        }
        is BufKind.Static -> {
            val (b3) = matchVal
            b3.chunk()
        }
        is BufKind.Trailers -> {
            val (b4) = matchVal
            b4.chunk()
        }
    }

public fun <B> EncodedBuf<B>.advance(cnt: Int) where B : Buf {
    when (val matchVal = this.kind) {
        is BufKind.Exact -> {
            val (b) = matchVal
            b.advance(cnt)
        }
        is BufKind.Limited -> {
            val (b1) = matchVal
            b1.advance(cnt)
        }
        is BufKind.Chunked -> {
            val (b2) = matchVal
            b2.advance(cnt)
        }
        is BufKind.Static -> {
            val (b3) = matchVal
            b3.advance(cnt)
        }
        is BufKind.Trailers -> {
            val (b4) = matchVal
            b4.advance(cnt)
        }
    }
}

public fun <B> EncodedBuf<B>.chunksVectored(dst: MutableList<IoSlice>): Int where B : Buf =
    when (val matchVal = this.kind) {
        is BufKind.Exact -> {
            val (b) = matchVal
            b.chunksVectored(dst)
        }
        is BufKind.Limited -> {
            val (b1) = matchVal
            b1.chunksVectored(dst)
        }
        is BufKind.Chunked -> {
            val (b2) = matchVal
            b2.chunksVectored(dst)
        }
        is BufKind.Static -> {
            val (b3) = matchVal
            b3.chunksVectored(dst)
        }
        is BufKind.Trailers -> {
            val (b4) = matchVal
            b4.chunksVectored(dst)
        }
    }

public val USIZE_BYTES: Int = sizeOf<Int>(typeLayoutT = PrimitiveLayouts.USIZE32)

// each byte will become 2 hex
public val CHUNK_SIZE_MAX_BYTES: Int = USIZE_BYTES * 2

public open class ChunkSize(
    public var bytes: UByteArray,
    public var pos: UByte,
    public var len: UByte,
) : Buf,
    Appendable {
    public open fun clone(): ChunkSize = ChunkSize(bytes, pos, len)

    public override fun append(value: CharSequence?): Appendable { this.writeStr(value?.toString() ?: "null"); return this }

    public override fun append(value: CharSequence?, startIndex: Int, endIndex: Int): Appendable { this.writeStr((value ?: "null").subSequence(startIndex, endIndex).toString()); return this }

    public override fun append(value: Char): Appendable { this.writeStr(value.toString()); return this }

    public open fun writeFmt(s: String) { this.writeStr(s) }

    public override fun remaining(): Int = (this.len - this.pos).into()

    public open fun chunk(): List<UByte> = ((this.bytes).sliceArray(this.pos.into() until this.len.into())).asList()

    public override fun advance(cnt: Int) {
        check(cnt <= this.remaining())
        this.pos += cnt.toUByte()
        // just asserted cnt fits in u8
    }

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            debugStructNew(f, "ChunkSize")
                .field("bytes", ((this.bytes).sliceArray(0 until this.len.into())))
                .field("pos", this.pos)
                .finish()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    public open fun writeStr(num: String): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> {
        (((this.bytes).sliceArray(this.len.into() until this.bytes.size))).writeAll(num.encodeToByteArray().map { it.toUByte() }).expect("&mut [u8].write() cannot error")
        check(UByte.tryFrom(num.length).isOk())
        this.len += num.length.toUByte()
        // safe because bytes is never bigger than 255
        return Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
    }

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<ChunkSize> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "ChunkSize",
                    fields = listOf(
                        FieldSpec("bytes", ((CHUNK_SIZE_MAX_BYTES + 2).toLong() * (PrimitiveLayouts.U8).strideBytes), 1L),
                        FieldSpec("pos", 1L, 1L),
                        FieldSpec("len", 1L, 1L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    ChunkSize(
                        (PrimitiveArrayLayouts.uByteArray(CHUNK_SIZE_MAX_BYTES + 2)).readNative(addr),
                        (PrimitiveLayouts.U8).readNative(addr + TYPE_LAYOUT.structLayout.offsetOf("pos")),
                        (PrimitiveLayouts.U8).readNative(addr + TYPE_LAYOUT.structLayout.offsetOf("len")),
                    )
                },
                { addr, value ->
                    (PrimitiveArrayLayouts.uByteArray(CHUNK_SIZE_MAX_BYTES + 2)).writeNative(addr, value.bytes)
                    (PrimitiveLayouts.U8).writeNative(addr + TYPE_LAYOUT.structLayout.offsetOf("pos"), value.pos)
                    (PrimitiveLayouts.U8).writeNative(addr + TYPE_LAYOUT.structLayout.offsetOf("len"), value.len)
                },
            )

        public fun typeLayout(): StructTypeLayout<ChunkSize> = TYPE_LAYOUT

        public fun new(len: Int): ChunkSize {
            val size = ChunkSize(bytes = UByteArray(CHUNK_SIZE_MAX_BYTES + 2) { 0u.toUByte() }, pos = 0u.toUByte(), len = 0u.toUByte())
            size.append("$len\r\n")
            return size
        }
    }
}

public fun <B : Buf> fromEncodedBufB(buf: B): EncodedBuf<B> = EncodedBuf(kind = BufKind.Exact(buf))

public fun <B : Buf> fromEncodedBufB(buf: Take<B>): EncodedBuf<B> = EncodedBuf(kind = BufKind.Limited(buf))

public fun <B : Buf> fromEncodedBufB(buf: Chain<Chain<ChunkSize, B>, StaticBuf>): EncodedBuf<B> = EncodedBuf(kind = BufKind.Chunked(buf))
