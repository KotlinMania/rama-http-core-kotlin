// port-lint: tests server/conn/auto.rs
package io.github.kotlinmania.ramahttpcore.server.conn.auto

import io.github.kotlinmania.ramacore.ServiceInput
import io.github.kotlinmania.ramacore.rt.Executor
import io.github.kotlinmania.ramacore.service.serviceFn
import io.github.kotlinmania.ramahttp.StreamingBody
import io.github.kotlinmania.ramahttpcore.client.conn.http1.SendRequest
import io.github.kotlinmania.ramahttpcore.client.conn.http1.handshake
import io.github.kotlinmania.ramahttpcore.client.conn.http1.sendRequest
import io.github.kotlinmania.ramahttpcore.error.Error
import io.github.kotlinmania.ramahttpcore.service.RamaHttpService
import io.github.kotlinmania.ramahttptypes.Body
import io.github.kotlinmania.ramahttptypes.Request
import io.github.kotlinmania.ramahttptypes.Response
import io.github.kotlinmania.ramahttptypes.body.util.BodyExt
import io.github.kotlinmania.ramahttptypes.body.util.Empty
import io.github.kotlinmania.rustlang.core.convert.Infallible
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.net.socketaddr.SocketAddr
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.tokio.Pin
import io.github.kotlinmania.tokio.net.TcpListener
import io.github.kotlinmania.tokio.net.TcpStream
import io.github.kotlinmania.tokio.spawn
import io.github.kotlinmania.tokio.time.Timeout

// Http1 or Http2 connection.

public val BODY: List<UByte> = "Hello, world!".encodeToByteArray().map { it.toUByte() }

internal fun <B> connectH1(addr: SocketAddr): SendRequest<B> where B : StreamingBody {
    val stream = TcpStream.connect(addr).unwrap()
    val stream1 = ServiceInput.new(stream)
    val (sender, connection) = handshake(stream1).unwrap()
    spawn(connection)
    return sender
}

internal fun <B> connectH2(addr: SocketAddr): io.github.kotlinmania.ramahttpcore.client.conn.http2.SendRequest<B> where B : StreamingBody {
    val stream = TcpStream.connect(addr).unwrap()
    val stream1 = ServiceInput.new(stream)
    val (sender, connection) = io.github.kotlinmania.ramahttpcore.client.conn.http2.Builder.new(Executor.new()).handshake(stream1).unwrap()
    spawn(connection)
    return sender
}

internal fun startServer(h1Only: Boolean, h2Only: Boolean): SocketAddr {
    val addr: SocketAddr = Pair(listOf(127, 0, 0, 1), 0).into()
    val listener = TcpListener.bind(addr).unwrap()
    val localAddr = listener.localAddr().unwrap()
    spawn(while (true) {
        val (stream, _) = listener.accept().unwrap()
        val stream1 = ServiceInput.new(stream)
        spawn(run {
            var builder = Builder.new(Executor.new())
            if (h1Only) {
                builder = builder.http1Only()
                builder.serveConnection(stream1, RamaHttpService.new(serviceFn(::hello)))
            } else if (h2Only) {
                builder = builder.http2Only()
                builder.serveConnection(stream1, RamaHttpService.new(serviceFn(::hello)))
            } else {
                builder.http2().setMaxHeaderListSize(4096).serveConnectionWithUpgrades(stream1, RamaHttpService.new(serviceFn(::hello)))
            }
                .unwrap()
        })
    })
    return localAddr
}

internal fun hello(req: Request): Result<Response, Infallible> = Result.Ok<Response, Infallible>(Response.new(Body.from(BODY)))

public class AutoInlineTests {
    @kotlin.test.Test
    public fun configuration() {
        // One liner.
        Builder
            .new(Executor.new())
            .http1()
            .setKeepAlive(true)
            .http2()
            .maybeSetKeepAliveInterval(null)
        // .serveConnection(io, service);
        // Using variable.
        val builder = Builder.new(Executor.new())
        builder.http1().setKeepAlive(true)
        builder.http2().maybeSetKeepAliveInterval(null)
        // builder.serveConnection(io, service);
    }

    @kotlin.test.Test
    public fun http1() {
        val addr = startServer(false, false)
        val sender = connectH1(addr)
        val response = sender.sendRequest(Request.new(Empty.new())).unwrap()
        val body = response.intoBody().collect().unwrap().toBytes()
        check(body == BODY)
    }

    @kotlin.test.Test
    public fun http2() {
        val addr = startServer(false, false)
        val sender = connectH2(addr)
        val response = sender.sendRequest(Request.new(Empty.new())).unwrap()
        val body = response.intoBody().collect().unwrap().toBytes()
        check(body == BODY)
    }

    @kotlin.test.Test
    public fun http2Only() {
        val addr = startServer(false, true)
        val sender = connectH2(addr)
        val response = sender.sendRequest(Request.new(Empty.new())).unwrap()
        val body = response.intoBody().collect().unwrap().toBytes()
        check(body == BODY)
    }

    @kotlin.test.Test
    public fun http2OnlyFailIfClientIsHttp1() {
        val addr = startServer(false, true)
        val sender = connectH1(addr)
        sender.sendRequest(Request.new(Empty.new())).expectErr("should fail")
    }

    @kotlin.test.Test
    public fun http1Only() {
        val addr = startServer(true, false)
        val sender = connectH1(addr)
        val response = sender.sendRequest(Request.new(Empty.new())).unwrap()
        val body = response.intoBody().collect().unwrap().toBytes()
        check(body == BODY)
    }

    @kotlin.test.Test
    public fun http1OnlyFailIfClientIsHttp2() {
        val addr = startServer(true, false)
        val sender = connectH2(addr)
        sender.sendRequest(Request.new(Empty.new())).expectErr("should fail")
    }

    @kotlin.test.Test
    public fun gracefulShutdown() {
        val listener = TcpListener.bind(SocketAddr.from(Pair(listOf(127, 0, 0, 1), 0))).unwrap()
        val listenerAddr = listener.localAddr().unwrap()
        // Spawn the task in background so that we can connect there
        val listenTask = spawn(listener.accept().unwrap())
        // Only connect a stream, do not send headers or anything
        TcpStream.connect(listenerAddr).unwrap()
        val (stream, _) = listenTask.unwrap()
        val stream1 = ServiceInput.new(stream)
        val builder = Builder.new(Executor.new())
        val connection = builder.serveConnection(stream1, RamaHttpService.new(serviceFn(::hello)))
        pin(connection)
        connection.asMut().gracefulShutdown()
        val connectionError = Timeout(Duration.fromMillis(200uL), connection).expect("Connection should have finished in a timely manner after graceful shutdown.").expectErr("Connection should have been interrupted.")
        val connectionError1 = connectionError.downcastRef<io.github.kotlinmania.rustlang.core.io.error.Error>().expect("The error should have been `std::io::Error`.")
        check(connectionError1.kind() == ErrorKind.Interrupted)
    }
}
