// port-lint: source proto/h1/role.rs
package io.github.kotlinmania.hyper.proto.h1.role

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.bytes.bytesmut.BytesMut
import io.github.kotlinmania.http.header.map.HeaderMap
import io.github.kotlinmania.http.header.name.HeaderName
import io.github.kotlinmania.http.header.value.HeaderValue
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.http.status.StatusCode
import io.github.kotlinmania.http.version.Version
import io.github.kotlinmania.httparse.Header
import io.github.kotlinmania.hyper.error.Parse
import io.github.kotlinmania.hyper.proto.h1.Encode
import io.github.kotlinmania.hyper.proto.h1.Http1Transaction
import io.github.kotlinmania.hyper.proto.h1.ParseContext
import io.github.kotlinmania.hyper.proto.h1.ParseResult
import io.github.kotlinmania.hyper.proto.h1.encode.Encoder
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.char.methods.makeAsciiUppercase
import io.github.kotlinmania.rustlang.core.mem.maybeuninit.MaybeUninit
import io.github.kotlinmania.rustlang.core.num.saturatingSub
import io.github.kotlinmania.rustlang.core.ptr.constptr.len
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.asPtr
import io.github.kotlinmania.rustlang.core.slice.chunks
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.smallvec.SmallVec
import io.github.kotlinmania.smallvec.smallvec
import io.github.kotlinmania.smallvec.smallvecInline
import io.github.kotlinmania.tracing.debug
import io.github.kotlinmania.tracing.traceSpan

// construct `HeaderValue` from a maybe shared expression.

public val DEFAULT_MAX_HEADERS: Int = 100

public val AVERAGE_HEADER_SIZE: Int = 30

public fun <Incoming, Outgoing, T> parseHeaders(bytes: BytesMut, prevLen: Int?, ctx: ParseContext, parseTFn: (ParseStream) -> Result<T>): ParseResult<Incoming> where T : Http1Transaction<Incoming, Outgoing> {
    // If the buffer is empty, don't bother entering the span, it's just noise.
    if (bytes.isEmpty()) {
        return Result.Ok(null)
    }
    run {
        run {
            val span = traceSpan("parse_headers")
            span.entered()
        }
    }
    if (prevLen != null) {
        val prevLen1 = prevLen
        if (!isCompleteFast(bytes, prevLen1)) {
            return Result.Ok(null)
        }
    }
    return parseTFn(bytes, ctx)
}

/**
 * A fast scan for the end of a message.
 * Used when there was a partial read, to skip full parsing on a
 * a slow connection.
 */
internal fun isCompleteFast(bytes: List<UByte>, prevLen: Int): Boolean {
    val start = prevLen.saturatingSub(3)
    val bytes1 = ((bytes).subList(start, (bytes).size))
    for ((i, b) in ArrayDeque(bytes1).mapIndexed { index, item -> Pair(index, item) }) {
        if (b == 13u.toUByte()) {
            if (((bytes1).subList(i + 1, (bytes1).size)).chunks(3).next().contentEquals("\n\r\n".encodeToByteArray())) {
                return true
            }
        } else if (b == 10u.toUByte() && (bytes1.getOrNull(i + 1) == 10u.toUByte() || ((bytes1).subList(i + 1, (bytes1).size)).chunks(2).next().contentEquals("\r\n".encodeToByteArray()))) {
            return true
        }
    }
    return false
}

public fun <Incoming, Outgoing, T> encodeHeaders(enc: Encode<Outgoing>, dst: Vec<UByte, Global>, encodeTFn: (Encode<Outgoing>, Vec<UByte, Global>) -> io.github.kotlinmania.hyper.error.Result<Encoder>): io.github.kotlinmania.hyper.error.Result<Encoder> where T : Http1Transaction<Incoming, Outgoing> {
    run {
        run {
            val span = traceSpan("encode_headers")
            span.entered()
        }
    }
    return encodeTFn(enc, dst)
}

public open class HeaderIndices(
    public var name: Pair<Int, Int>,
    public var value: Pair<Int, Int>,
) {
    public open fun clone(): HeaderIndices = HeaderIndices(name, value)

    public companion object
}

internal fun recordHeaderIndices(bytes: List<UByte>, headers: List<Header>, indices: MutableList<MaybeUninit<HeaderIndices>>): Result<Unit, Parse<*>> {
    val bytesPtr = bytes.asPtr().rawAddress.toInt()
    for ((header, indices1) in (headers.zip(indices))) {
        if (header.name.len() >= (1 shl 16)) {
            run {
                debug("header name larger than 64kb: {:?}", header.name)
            }
            return Result.Err<Unit, Parse<*>>(Parse.TooLarge)
        }
        val nameStart = header.name.asPtr().toInt() - bytesPtr
        val nameEnd = nameStart + header.name.len()
        val valueStart = header.value.asPtr().toInt() - bytesPtr
        val valueEnd = valueStart + header.value.len()
        indices1.write(HeaderIndices(name = Pair(nameStart, nameEnd), value = Pair(valueStart, valueEnd)))
    }
    return Result.Ok<Unit, Parse<*>>(Unit)
}

// Write header names as title case. The header name is assumed to be ASCII.
internal fun titleCase(dst: Vec<UByte, Global>, name: List<UByte>) {
    dst.reserve(name.size)
    // Ensure first character is uppercased
    var prev = 45u.toUByte()
    for (c in name) {
        if (prev == 45u.toUByte()) {
            c.makeAsciiUppercase()
        }
        dst.push(c)
        prev = c
    }
}

public fun writeHeadersTitleCase(headers: HeaderMap, dst: Vec<UByte, Global>) {
    for ((name, value) in headers) {
        titleCase(dst, name.encodeToByteArray().map { it.toUByte() })
        extend(dst, ": ".encodeToByteArray().map { it.toUByte() })
        extend(dst, value.encodeToByteArray().map { it.toUByte() })
        extend(dst, "\r\n".encodeToByteArray().map { it.toUByte() })
    }
}

public fun writeHeaders(headers: HeaderMap, dst: Vec<UByte, Global>) {
    for ((name, value) in headers) {
        extend(dst, name.encodeToByteArray().map { it.toUByte() })
        extend(dst, ": ".encodeToByteArray().map { it.toUByte() })
        extend(dst, value.encodeToByteArray().map { it.toUByte() })
        extend(dst, "\r\n".encodeToByteArray().map { it.toUByte() })
    }
}

internal fun extend(dst: Vec<UByte, Global>, data: List<UByte>) {
    dst.extendFromSlice(data)
}
