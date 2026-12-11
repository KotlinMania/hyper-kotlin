// port-lint: tests proto/h1/conn.rs
package io.github.kotlinmania.hyper.proto.h1.conn

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.hyper.DecodedLength
import io.github.kotlinmania.hyper.Pending
import io.github.kotlinmania.hyper.common.io.Compat
import io.github.kotlinmania.hyper.error.Error
import io.github.kotlinmania.hyper.proto.MessageHead
import io.github.kotlinmania.hyper.proto.h1.Encode
import io.github.kotlinmania.hyper.proto.h1.Http1Transaction
import io.github.kotlinmania.hyper.proto.h1.Wants
import io.github.kotlinmania.hyper.proto.h1.encode.Encoder
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncWrite
import io.github.kotlinmania.tokiotest.task.spawn

internal fun <Incoming, Outgoing, I, T> pollHead(conn: Conn<Compat<I>, Bytes, T>, parseTFn: (ParseStream) -> Result<T>, logTVal: String = "", encodeTFn: (Encode<Outgoing>, Vec<UByte, Global>) -> io.github.kotlinmania.hyper.error.Result<Encoder>, isSwitchingProtocolsTFn: (MessageHead<Outgoing>) -> Boolean, onErrorTFn: (Error) -> MessageHead<Outgoing>?, shouldCancelUpgradeTFn: (MessageHead<Outgoing>, Method?) -> Boolean, shouldErrorOnParseEofTFn: () -> Boolean, shouldReadFirstTFn: () -> Boolean, defaultOutgoingFn: () -> Outgoing): Poll<io.github.kotlinmania.hyper.error.Result<Triple<MessageHead<Incoming>, DecodedLength, Wants>>?> where I : AsyncRead, I : AsyncWrite, T : Http1Transaction<Incoming, Outgoing> = spawn(Unit).enter({ cx, _ -> conn.pollReadHead(cx, parseTFn, logTVal, encodeTFn, isSwitchingProtocolsTFn, onErrorTFn, shouldCancelUpgradeTFn, shouldErrorOnParseEofTFn, shouldReadFirstTFn, defaultOutgoingFn) })

internal fun <T> ready(poll: Poll<T>): T =
    when (poll) {
        is Poll.Ready -> {
            val (value) = poll
            value
        }
        Poll.Pending -> error("expected ready")
    }
