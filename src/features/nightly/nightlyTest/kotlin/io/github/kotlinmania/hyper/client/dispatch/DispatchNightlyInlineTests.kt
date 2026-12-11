// port-lint: tests client/dispatch.rs
package io.github.kotlinmania.hyper.client.dispatch

import io.github.kotlinmania.http.request.Request
import io.github.kotlinmania.http.response.Response
import io.github.kotlinmania.hyper.body.incoming.Incoming
import io.github.kotlinmania.test.Bencher
import io.github.kotlinmania.tokio.runtime.Builder

internal fun giverQueueThroughput(b: Bencher) {
    val rt = Builder.newCurrentThread().build().unwrap()
    var (tx, rx) = channel<Request<Incoming>, Response<Incoming>>()
    b.iter({
        tx.send(Request.new(Incoming.empty())).unwrap()
        rt.blockOn(
            while (true) {
                val pollOnce = PollOnce(rx)
                val opt = pollOnce
                if (opt.isNone()) {
                    break
                }
            },
        )
    })
}

internal fun giverQueueNotReady(b: Bencher) {
    val rt = Builder.newCurrentThread().build().unwrap()
    var (tx, rx) = channel<Int, Unit>()
    b.iter({
        rt.blockOn(
            run {
                val pollOnce = PollOnce(rx)
                check(pollOnce.isNone())
            },
        )
    })
}

internal fun giverQueueCancel(b: Bencher) {
    var (tx, rx) = channel<Int, Unit>()
    b.iter({
        rx.taker.cancel()
    })
}
