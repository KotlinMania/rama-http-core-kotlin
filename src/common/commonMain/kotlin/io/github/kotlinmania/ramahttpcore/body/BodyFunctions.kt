package io.github.kotlinmania.ramahttpcore.body

import io.github.kotlinmania.ramahttpcore.body.incoming.Incoming

internal fun assertSendSync() {
    fun <T> assertSend() {}
    fun <T> assertSync() {}
    assertSend<Incoming>()
    assertSync<Incoming>()
}
