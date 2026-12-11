package io.github.kotlinmania.hyper.body

import io.github.kotlinmania.hyper.body.incoming.Incoming

internal fun assertSendSync() {
    fun <T> assertSend() {}
    fun <T> assertSync() {}
    assertSend<Incoming>()
    assertSync<Incoming>()
}
