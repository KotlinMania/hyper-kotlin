// port-lint: tests body/length.rs
package io.github.kotlinmania.hyper.body.length

public val MAX_LEN: ULong = ULong.MAX_VALUE - 2uL

public class LengthInlineTests {
    @kotlin.test.Test
    public fun subIfKnown() {
        val len = DecodedLength.new(30uL)
        len.subIf(20uL)
        check(len.value == 10uL)
    }

    @kotlin.test.Test
    public fun subIfChunked() {
        val len = DecodedLength.CHUNKED
        len.subIf(20uL)
        check(len == DecodedLength.CHUNKED)
    }
}
