// port-lint: tests client/conn/http2.rs
package io.github.kotlinmania.ramahttpcore.client.conn.http2

import io.github.kotlinmania.ramacore.ExtensionsMut
import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramacore.rt.Executor
import io.github.kotlinmania.ramahttptypes.body.util.Empty
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.task.spawn

// HTTP/2 client connections

public class Http2InlineTests {
    // only compilation is checked
    @kotlin.test.Test
    public fun sendSyncExecutorOfSendFutures() {
        fun run(io: AsyncRead) {
            val (sender, conn) = handshake<Empty<Bytes>>(Executor.default(), io).unwrap()
            spawn(run {
                conn.unwrap()
            })
        }
    }
}
