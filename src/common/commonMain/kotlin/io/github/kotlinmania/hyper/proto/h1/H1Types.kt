package io.github.kotlinmania.hyper.proto.h1

import io.github.kotlinmania.bytes.bytesmut.BytesMut
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.hyper.error.Error
import io.github.kotlinmania.hyper.error.Parse
import io.github.kotlinmania.hyper.proto.MessageHead
import io.github.kotlinmania.hyper.proto.h1.encode.Encoder
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.result.Result

public interface Http1Transaction<Incoming, Outgoing> {
    public val LOG: String

    public fun parse(bytes: BytesMut, ctx: ParseContext): ParseResult<Incoming>

    public fun encode(enc: Encode<Outgoing>, dst: Vec<UByte, Global>): io.github.kotlinmania.hyper.error.Result<Encoder>

    public fun onError(err: Error): MessageHead<Outgoing>?

    public fun isSwitchingProtocols(head: MessageHead<Outgoing>): Boolean = false

    public fun shouldCancelUpgrade(head: MessageHead<Outgoing>, reqMethod: Method?): Boolean = false

    public fun isClient(): Boolean = !this.isServer()

    public fun isServer(): Boolean = !this.isClient()

    public fun shouldErrorOnParseEof(): Boolean = this.isClient()

    public fun shouldReadFirst(): Boolean = this.isServer()

    public fun updateDate() {}

    public companion object {
        public fun <Incoming, Outgoing> isSwitchingProtocols(head: MessageHead<Outgoing>): Boolean = false

        public fun <Incoming, Outgoing> shouldCancelUpgrade(head: MessageHead<Outgoing>, reqMethod: Method?): Boolean = false

        public fun <Incoming, Outgoing> updateDate() {}
    }
}

/**
 * Result newtype for `Http1Transaction.parse`.
 */
public typealias ParseResult<T> = Result<ParsedMessage<T>?, Parse<*>>
