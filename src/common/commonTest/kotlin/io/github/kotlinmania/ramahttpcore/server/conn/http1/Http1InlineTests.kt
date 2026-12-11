// port-lint: tests server/conn/http1.rs
package io.github.kotlinmania.ramahttpcore.server.conn.http1

import io.github.kotlinmania.ramahttpcore.service.VoidHttpService
import io.github.kotlinmania.tokio.net.TcpStream

// HTTP/1 Server Connections

public class Http1InlineTests {
    @kotlin.test.Test
    public fun testAssertSendStatic() {
        fun <T> g() {}
        g<Connection<TcpStream, VoidHttpService>>()
        g<UpgradeableConnection<TcpStream, VoidHttpService>>()
    }
}
