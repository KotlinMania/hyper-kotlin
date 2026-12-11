// port-lint: tests proto/h1/decode.rs
package io.github.kotlinmania.hyper.proto.h1.decode

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.bytes.bytesmut.BytesMut
import io.github.kotlinmania.hyper.proto.h1.decode.Kind.chunked
import io.github.kotlinmania.hyper.proto.h1.decode.Kind.length
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.test.Bencher
import io.github.kotlinmania.tokio.runtime.Builder
import io.github.kotlinmania.tokio.runtime.Runtime

internal fun benchChunkedBody(b: Bencher, nChunks: Int, chunk: Int) {
    val rt = newRuntime()
    val vec = Vec.new()
    for (unused in 0 until nChunks) {
        vec.extend(RustAllocString.from("$chunk\r\n").asBytes())
        vec.extend(List(chunk) { 97u.toUByte() })
        vec.extend("\r\n".encodeToByteArray())
    }
    vec.extend("0\r\n\r\n".encodeToByteArray())
    b.bytes = (nChunks * chunk).toULong()
    b.iter({
        var raw = BytesMut.from((vec).asSlice())
        var decoder = Decoder.chunked(null, null)
        rt.blockOn(
            run {
                var total = 0
                while (true) {
                    val d = decoder.decodeFut(raw).unwrap().intoData().unwrap()
                    if (d.isEmpty()) {
                        break
                    }
                    total += d.len()
                }
                check(total == nChunks * chunk)
            },
        )
    })
}

internal fun benchDecodeChunkedSmallChunks(b: Bencher) {
    benchChunkedBody(b, 100, 16)
}

internal fun benchDecodeChunked1kb(b: Bencher) {
    val LEN: Int = 1024
    val rt = newRuntime()
    val vec = Vec.new<UByte>(PrimitiveLayouts.U8)
    vec.extend(RustAllocString.from("$LEN\r\n").asBytes())
    vec.extend(List(LEN) { 0 })
    vec.extend("\r\n".encodeToByteArray())
    val content = Bytes.from(vec.asSlice())
    b.bytes = LEN.toULong()
    b.iter({
        var decoder = Decoder.chunked(null, null)
        rt.blockOn(
            run {
                val raw = content.clone()
                val chunk = decoder.decodeFut(raw).unwrap().intoData().unwrap()
                check(chunk.len() == LEN)
            },
        )
    })
}

internal fun benchDecodeLength1kb(b: Bencher) {
    val LEN: Int = 1024
    val rt = newRuntime()
    val content = Bytes.from(List(LEN) { 0u.toUByte() })
    b.bytes = LEN.toULong()
    b.iter({
        var decoder = Decoder.length(LEN.toULong())
        rt.blockOn(
            run {
                val raw = content.clone()
                val chunk = decoder.decodeFut(raw).unwrap().intoData().unwrap()
                check(chunk.len() == LEN)
            },
        )
    })
}

internal fun newRuntime(): Runtime =
    Builder
        .newCurrentThread()
        .enableAll()
        .build()
        .expect("rt build")
