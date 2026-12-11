// port-lint: tests proto/h1/conn.rs
package io.github.kotlinmania.hyper.proto.h1.conn

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.bytes.bytesmut.BytesMut
import io.github.kotlinmania.futuresutil.future.PollFn
import io.github.kotlinmania.http.header.map.HeaderMap
import io.github.kotlinmania.hyper.common.io.Compat
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.test.Bencher
import io.github.kotlinmania.test.blackBox
import io.github.kotlinmania.tokiotest.io.Builder

internal fun benchReadHeadShort(b: Bencher) {
    val s = "GET / HTTP/1.1\r\nHost: localhost:8080\r\n\r\n".encodeToByteArray()
    val len = s.size
    b.bytes = len.toULong()
    // an empty IO, we'll be skipping and using the read buffer anyways
    val io = Compat(Builder.new().build())
    val conn = Conn.new(io)
    (conn.io.readBufMut()).set(BytesMut.from(s))
    conn.state.cachedHeaders = HeaderMap.withCapacity(2)
    val rt =
        io
            .github.kotlinmania.tokio.runtime.Builder.newCurrentThread()
            .enableAll()
            .build()
            .unwrap()
    b.iter({
        rt.blockOn(
            PollFn({ cx ->
                run {
                    val matchVal = conn.pollReadHead(cx)
                    when {
                        matchVal is Poll.Ready && matchVal.value != null && matchVal.value is Result.Ok -> {
                            val x = (matchVal.value!!).okValue()
                            blackBox(x)
                            var headers = x.first.headers
                            headers.clear()
                            conn.state.cachedHeaders = headers
                        }
                        else -> {
                            val f = matchVal
                            error("expected Ready(Some(Ok(..))): $f")
                        }
                    }
                }
                conn.io.readBufMut().get().reserve(1)
                run {
                    conn.io.readBufMut().get().setLen(len)
                }
                conn.state.reading = Reading.Init
                Poll.Ready(Unit)
            }),
        )
    })
}
