// port-lint: tests server/conn/http2.rs
package io.github.kotlinmania.ramahttpcore.server.conn.http2

import io.github.kotlinmania.ramahttpcore.service.VoidHttpService
import io.github.kotlinmania.tokio.net.TcpStream

// HTTP/2 Server Connections

public class Http2InlineTests {
    @kotlin.test.Test
    public fun testAssertSendStatic() {
        fun <T> g() {}
        g<Connection<TcpStream, VoidHttpService>>()
    }
}
