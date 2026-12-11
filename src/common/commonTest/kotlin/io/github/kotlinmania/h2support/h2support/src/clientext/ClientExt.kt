// port-lint: tests client_ext.rs
package io.github.kotlinmania.h2support.h2support.src.clientext

import io.github.kotlinmania.h2support.h2.client.ResponseFuture
import io.github.kotlinmania.h2support.h2.client.SendRequest
import io.github.kotlinmania.ramacore.bytes.Buf
import io.github.kotlinmania.ramahttptypes.Request

/**
 * Extend the `h2.client.SendRequest` type with convenience methods.
 */
public interface SendRequestExt {
    /**
     * Convenience method to send a GET request and ignore the SendStream
     * (since GETs don't need to send a body).
     */
    public fun get(uri: String): ResponseFuture
}

public fun <B> SendRequest<B>.get(uri: String): ResponseFuture where B : Buf {
    val req =
        Request
            .builder()
            .uri(uri)
            .body(Unit)
            .expect("valid uri")
    val (fut, tx) = this.sendRequest(req, true).expect("send_request")
    return fut
}
