// port-lint: source server/conn/http2.rs
package io.github.kotlinmania.ramahttpcore.server.conn.http2

import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.ramacore.ExtensionsMut
import io.github.kotlinmania.ramacore.rt.Executor
import io.github.kotlinmania.ramahttpcore.proto.h2.server.Config
import io.github.kotlinmania.ramahttpcore.proto.h2.server.Server
import io.github.kotlinmania.ramahttpcore.proto.h2.server.new
import io.github.kotlinmania.ramahttpcore.service.HttpService
import io.github.kotlinmania.ramautils.macros.generateSetAndWith
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncWrite
import io.github.kotlinmania.ramahttpcore.body.incoming.Incoming as IncomingBody

// HTTP/2 Server Connections

/**
 * A configuration builder for HTTP/2 server connections.
 *
 * **Note**: The default values of options are *not considered stable*. They
 * are subject to change at any time.
 */
public open class Builder(
    public var exec: Executor,
    public var h2Builder: Config,
) {
    public open fun clone(): Builder = Builder(exec, h2Builder)

    override fun toString(): String = "Builder(exec=$exec, h2Builder=$h2Builder)"

    // ===== impl Builder =====
    init {
        generateSetAndWith(doc, " Configures the maximum number of pending reset streams allowed before a GOAWAY will be sent.", doc, "", doc, " This will default to the default value set by the [`h2` crate](https://crates.io/crates/h2).", doc, " As of v0.4.0, it is 20.", doc, "", doc, " See <https://github.com/hyperium/hyper/issues/2877> for more information.", maxPendingAcceptResetStreams, this, max, Option, Builder, this, h2Builder, maxPendingAcceptResetStreams, max, this)
    }

    init {
        generateSetAndWith(doc, " Configures the maximum number of local reset streams allowed before a GOAWAY will be sent.", doc, "", doc, " If not set, rama_http_core will use a default, currently of 1024.", doc, "", doc, " If `None` is supplied, rama_http_core will not apply any limit.", doc, " This is not advised, as it can potentially expose servers to DOS vulnerabilities.", doc, "", doc, " See <https://rustsec.org/advisories/RUSTSEC-2024-0003.html> for more information.", maxLocalErrorResetStreams, this, max, Option, Builder, this, h2Builder, maxLocalErrorResetStreams, max, this)
    }

    init {
        generateSetAndWith(doc, " Sets the [`SETTINGS_INITIAL_WINDOW_SIZE`][spec] option for HTTP2", doc, " stream-level flow control.", doc, "", doc, " If not set, rama_http_core will use a default.", doc, "", doc, " [spec]: https://httpwg.org/specs/rfc9113.html#SETTINGS_INITIAL_WINDOW_SIZE", initialStreamWindowSize, this, sz, Builder, this, h2Builder, adaptiveWindow, false, this, h2Builder, initialStreamWindowSize, sz, this)
    }

    init {
        generateSetAndWith(doc, " Sets the max connection-level flow control for HTTP2.", doc, "", doc, " If not set, rama_http_core will use a default.", initialConnectionWindowSize, this, sz, Builder, this, h2Builder, adaptiveWindow, false, this, h2Builder, initialConnWindowSize, sz, this)
    }

    init {
        generateSetAndWith(doc, " Sets whether to use an adaptive flow control.", doc, "", doc, " Enabling this will override the limits set in", doc, " `initial_stream_window_size` and", doc, " `initial_connection_window_size`.", adaptiveWindow, this, enabled, Builder, this, h2Builder, adaptiveWindow, enabled, enabled, this, h2Builder, initialConnWindowSize, proto, h2, SPEC_WINDOW_SIZE, this, h2Builder, initialStreamWindowSize, proto, h2, SPEC_WINDOW_SIZE, this)
    }

    init {
        generateSetAndWith(doc, " Sets the maximum frame size to use for HTTP2.", doc, "", doc, " If not set, rama_http_core will use a default.", maxFrameSize, this, sz, Builder, this, h2Builder, maxFrameSize, sz, this)
    }

    init {
        generateSetAndWith(doc, " Sets the [`SETTINGS_MAX_CONCURRENT_STREAMS`][spec] option for HTTP2", doc, " connections.", doc, "", doc, " Default is 200, but not part of the stability of rama_http_core. It could change", doc, " in a future release. You are encouraged to set your own limit.", doc, "", doc, " Passing `None` will remove any limit.", doc, "", doc, " [spec]: https://httpwg.org/specs/rfc9113.html#SETTINGS_MAX_CONCURRENT_STREAMS", maxConcurrentStreams, this, max, Option, Builder, this, h2Builder, maxConcurrentStreams, max, this)
    }

    init {
        generateSetAndWith(doc, " Sets an interval for HTTP2 Ping frames should be sent to keep a", doc, " connection alive.", doc, "", doc, " Pass `None` to disable HTTP2 keep-alive.", doc, "", doc, " Default is currently disabled.", keepAliveInterval, this, interval, Option, Duration, Builder, this, h2Builder, keepAliveInterval, interval, this)
    }

    init {
        generateSetAndWith(doc, " Sets a timeout for receiving an acknowledgement of the keep-alive ping.", doc, "", doc, " If the ping is not acknowledged within the timeout, the connection will", doc, " be closed. Does nothing if `keep_alive_interval` is disabled.", doc, "", doc, " Default is 20 seconds.", keepAliveTimeout, this, timeout, Duration, Builder, this, h2Builder, keepAliveTimeout, timeout, this)
    }

    init {
        generateSetAndWith(doc, " Set the maximum write buffer size for each HTTP/2 stream.", doc, "", doc, " Default is currently ~400KB, but may change.", maxSendBufSize, this, max, Builder, this, h2Builder, maxSendBufferSize, max, this)
    }

    init {
        generateSetAndWith(doc, " Enables the [extended CONNECT protocol].", doc, "", doc, " [extended CONNECT protocol]: https://datatracker.ietf.org/doc/html/rfc8441#section-4", enableConnectProtocol, this, Builder, this, h2Builder, enableConnectProtocol, true, this)
    }

    init {
        generateSetAndWith(doc, " Sets the max size of received header frames.", doc, "", doc, " Default is currently 16KB, but can change.", maxHeaderListSize, this, max, Builder, this, h2Builder, maxHeaderListSize, max, this)
    }

    init {
        generateSetAndWith(doc, " Set whether the `date` header should be included in HTTP responses.", doc, "", doc, " Note that including the `date` header is recommended by RFC 7231.", doc, "", doc, " Default is `true`.", autoDateHeader, this, enabled, Builder, this, h2Builder, dateHeader, enabled, this)
    }

    /**
     * Bind a connection together with a [`Service`](service.Service).
     *
     * This returns a Future that must be polled in order for HTTP to be
     * driven on the connection.
     */
    public open fun <S, I> serveConnection(io: I, service: S): Connection<I, S> where S : HttpService<IncomingBody>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut {
        val proto = Server.new(io, service, this.h2Builder, this.exec.clone())
        return Connection(conn = proto)
    }

    public companion object {
        /**
         * Create a new connection builder.
         */
        public fun new(exec: Executor): Builder = Builder(exec = exec, h2Builder = Config.default())
    }
}

// ===== impl Connection =====
public fun <I, S> Connection<I, S>.fmt(f: StringBuilder): Result<Unit, Error> where S : HttpService<IncomingBody> =
    run {
        debugStructNew(f, "Connection").finish()
        Result.Ok<Unit, Error>(Unit)
    }

/**
 * Start a graceful shutdown process for this connection.
 *
 * This `Connection` should continue to be polled until shutdown
 * can finish.
 *
 * # Note
 *
 * This should only be called while the `Connection` future is still
 * pending. If called after `Connection.poll` has resolved, this does
 * nothing.
 */
public fun <I, S> Connection<I, S>.gracefulShutdown() where S : HttpService<IncomingBody>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut {
    this.conn.gracefulShutdown()
}

public fun <I, S> Connection<I, S>.poll(cx: Context): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> where S : HttpService<IncomingBody>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut =
    run {
        val matchVal = io.github.kotlinmania.ramahttpcore.h2.ready(Pin.new(this.conn).poll(cx))
        when (matchVal) { is Result.Ok<*, *> -> {
            val done = matchVal.okValue()
            // Note: the proto.h2.Server no longer needs to return
            // the Dispatched enum
            Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        }; is Result.Err<*, *> -> {
            val e = matchVal.errValue()
            Poll.Ready(Result.Err(e))
        } }
    }
