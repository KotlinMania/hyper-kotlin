// port-lint: tests tests/support/trailers.rs
package io.github.kotlinmania.hyper.support.trailers

import io.github.kotlinmania.bytes.buf.bufimpl.Buf
import io.github.kotlinmania.futuresutil.stream.Stream
import io.github.kotlinmania.http.header.map.HeaderMap
import io.github.kotlinmania.httpbody.Body
import io.github.kotlinmania.httpbody.frame.Frame
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

/**
 * Create a new `StreamBodyWithTrailers`.
 */
public fun <S> StreamBodyWithTrailers.Companion.new(stream: S): StreamBodyWithTrailers<S> = StreamBodyWithTrailers(stream = stream, trailers = null)

public fun <S> StreamBodyWithTrailers.Companion.withTrailers(stream: S, trailers: HeaderMap): StreamBodyWithTrailers<S> = StreamBodyWithTrailers(stream = stream, trailers = trailers)

public fun <S> StreamBodyWithTrailers<S>.setTrailers(trailers: HeaderMap) {
    this.trailers = trailers
}

public fun <S, D, E> StreamBodyWithTrailers<S>.pollFrame(cx: Context): Poll<Result<Frame<D>, E>?> where S : Stream<Result<Frame<D>, E>>, D : Buf {
    val project = this.project()
    return run {
        val matchVal = project.stream.pollNext(cx)
        when {
            matchVal is Poll.Ready && matchVal.value != null -> {
                val result = matchVal.value!!
                Poll.Ready(result)
            }
            matchVal is Poll.Ready && matchVal.value == null -> when (val matchVal1 = project.trailers.take()) {
                null -> Poll.Ready(null)
                else -> {
                    val trailers = matchVal1
                    Poll.Ready(Result.Ok(Frame.trailers(trailers)))
                }
            }
            else -> Poll.Pending
        }
    }
}

public fun <S : Stream> StreamBodyWithTrailers<S>.pollNext(cx: Context): Poll<Item?> = this.project().stream.pollNext(cx)

public fun <S : Stream> StreamBodyWithTrailers<S>.sizeHint(): Pair<Int, Int?> = this.stream.sizeHint()
