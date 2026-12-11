// port-lint: source server/conn/http1.rs
package io.github.kotlinmania.ramahttpcore.server.conn.http1

import io.github.kotlinmania.httparse.ParserConfig
import io.github.kotlinmania.ramacore.ExtensionsMut
import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramacore.error.OpaqueError
import io.github.kotlinmania.ramahttp.Body
import io.github.kotlinmania.ramahttp.io.Upgraded
import io.github.kotlinmania.ramahttpcore.proto.Dispatched
import io.github.kotlinmania.ramahttpcore.proto.h1.ServerTransaction
import io.github.kotlinmania.ramahttpcore.proto.h1.conn.Conn
import io.github.kotlinmania.ramahttpcore.proto.h1.dispatch.Dispatcher
import io.github.kotlinmania.ramahttpcore.proto.h1.dispatch.Server
import io.github.kotlinmania.ramahttpcore.proto.h2.client.new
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
import io.github.kotlinmania.rustlang.std.future.pollFn
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncWrite
import io.github.kotlinmania.ramahttpcore.body.incoming.Incoming as IncomingBody

// HTTP/1 Server Connections

public typealias Http1Dispatcher<T, B, S> = Dispatcher<Server<S, IncomingBody>, B, T, ServerTransaction>

/**
 * A configuration builder for HTTP/1 server connections.
 *
 * **Note**: The default values of options are *not considered stable*. They
 * are subject to change at any time.
 *
 * # Example
 *
 * ```kotlin
 * var http = Builder.new()
 * // Set options one at a time
 * http.setHalfClose(false)
 * // Or, chain multiple options
 * http.setKeepAlive(false).setTitleCaseHeaders(true).trySetMaxBufSize(8192).unwrap()
 * ```
 *
 * Use [`Builder.serveConnection`](struct.Builder.html#method.serveConnection)
 * to bind the built connection to a service.
 */
public open class Builder(
    public var h1ParserConfig: ParserConfig,
    public var h1HalfClose: Boolean,
    public var h1KeepAlive: Boolean,
    public var h1TitleCaseHeaders: Boolean,
    public var h1MaxHeaders: Int?,
    public var h1HeaderReadTimeout: Duration,
    public var h1Writev: Boolean?,
    public var maxBufSize: Int?,
    public var pipelineFlush: Boolean,
    public var dateHeader: Boolean,
) {
    public open fun clone(): Builder = Builder(h1ParserConfig, h1HalfClose, h1KeepAlive, h1TitleCaseHeaders, h1MaxHeaders, h1HeaderReadTimeout, h1Writev, maxBufSize, pipelineFlush, dateHeader)

    override fun toString(): String = "Builder(h1ParserConfig=$h1ParserConfig, h1HalfClose=$h1HalfClose, h1KeepAlive=$h1KeepAlive, h1TitleCaseHeaders=$h1TitleCaseHeaders, h1MaxHeaders=$h1MaxHeaders, h1HeaderReadTimeout=$h1HeaderReadTimeout, h1Writev=$h1Writev, maxBufSize=$maxBufSize, pipelineFlush=$pipelineFlush, dateHeader=$dateHeader)"

    init {
        generateSetAndWith(doc, " Set whether HTTP/1 connections should support half-closures.", doc, "", doc, " Clients can chose to shutdown their write-side while waiting", doc, " for the server to respond. Setting this to `true` will", doc, " prevent closing the connection immediately if `read`", doc, " detects an EOF in the middle of a request.", doc, "", doc, " Default is `false`.", halfClose, this, value, Builder, this, h1HalfClose, value, this)
    }

    init {
        generateSetAndWith(doc, " Enables or disables HTTP/1 keep-alive.", doc, "", doc, " Default is `true`.", keepAlive, this, value, Builder, this, h1KeepAlive, value, this)
    }

    init {
        generateSetAndWith(doc, " Set whether HTTP/1 connections will write header names as title case at", doc, " the socket level.", doc, "", doc, " Default is `false`.", titleCaseHeaders, this, enabled, Builder, this, h1TitleCaseHeaders, enabled, this)
    }

    init {
        generateSetAndWith(doc, " Set whether multiple spaces are allowed as delimiters in request lines.", doc, "", doc, " Default is `false`.", allowMultipleSpacesInRequestLineDelimiters, this, enabled, Builder, this, h1ParserConfig, allowMultipleSpacesInRequestLineDelimiters, enabled, this)
    }

    init {
        generateSetAndWith(doc, " Set whether HTTP/1 connections will silently ignored malformed header lines.", doc, "", doc, " If this is enabled and a header line does not start with a valid header", doc, " name, or does not include a colon at all, the line will be silently ignored", doc, " and no error will be reported.", doc, "", doc, " Default is `false`.", ignoreInvalidHeaders, this, enabled, Builder, this, h1ParserConfig, ignoreInvalidHeadersInRequests, enabled, this)
    }

    init {
        generateSetAndWith(doc, " Set the maximum number of headers.", doc, "", doc, " When a request is received, the parser will reserve a buffer to store headers for optimal", doc, " performance.", doc, "", doc, " If server receives more headers than the buffer size, it responds to the client with", doc, " \"431 Request Header Fields Too Large\".", doc, "", doc, " Note that headers is allocated on the stack by default, which has higher performance. After", doc, " setting this value, headers will be allocated in heap memory, that is, heap memory", doc, " allocation will occur for each request, and there will be a performance drop of about 5%.", doc, "", doc, " Default is `100`.", maxHeaders, this, value, Option, Builder, this, h1MaxHeaders, value, this)
    }

    init {
        generateSetAndWith(doc, " Set a timeout for reading client request headers. If a client does not", doc, " transmit the entire header within this time, the connection is closed.", doc, "", doc, " Requires a [`Timer`] set by [`Builder::timer`] to take effect. Panics if `header_read_timeout` is configured", doc, " without a [`Timer`].", doc, "", doc, " Default is 30 seconds.", headerReadTimeout, this, readTimeout, Duration, Builder, this, h1HeaderReadTimeout, readTimeout, this)
    }

    init {
        generateSetAndWith(doc, " Set whether HTTP/1 connections should try to use vectored writes,", doc, " or always flatten into a single buffer.", doc, "", doc, " Note that setting this to false may mean more copies of body data,", doc, " but may also improve performance when an IO transport doesn't", doc, " support vectored writes well, such as most TLS implementations.", doc, "", doc, " Setting this to true will force rama_http_core to use queued strategy", doc, " which may eliminate unnecessary cloning on some TLS backends", doc, "", doc, " Default is `auto`. In this mode rama_http_core will try to guess which", doc, " mode to use", writev, this, value, Option, Builder, this, h1Writev, value, this)
    }

    init {
        generateSetAndWith(doc, " Set the maximum buffer size for the connection.", doc, "", doc, " Default is ~400kb.", doc, "", doc, " # Error", doc, "", doc, " The minimum value allowed is 8192. This method errors if the passed `max` is less than the minimum.", maxBufSize, this, max, Option, Result, Builder, OpaqueError, max, map, max, max, proto, h1, MINIMUM_MAX_BUFFER_SIZE, unwrapOrDefault, Err, OpaqueError, fromDisplay, "the max_buf_size cannot be smaller than the minimum that h1 specifies", this, maxBufSize, max, Ok, this)
    }

    init {
        generateSetAndWith(doc, " Set whether the `date` header should be included in HTTP responses.", doc, "", doc, " Note that including the `date` header is recommended by RFC 7231.", doc, "", doc, " Default is `true`.", autoDateHeader, this, enabled, Builder, this, dateHeader, enabled, this)
    }

    init {
        generateSetAndWith(doc, " Aggregates flushes to better support pipelined responses.", doc, "", doc, " Experimental, may have bugs.", doc, "", doc, " Default is `false`.", pipelineFlush, this, enabled, Builder, this, pipelineFlush, enabled, this)
    }

    /**
     * Bind a connection together with a [`Service`](service.Service).
     *
     * This returns a Future that must be polled in order for HTTP to be
     * driven on the connection.
     *
     * # Panics
     *
     * If a timeout option has been configured, but a `timer` has not been
     * provided, calling `serveConnection` will panic.
     */
    public open fun <I, S> serveConnection(io: I, service: S): Connection<I, S> where S : HttpService<IncomingBody>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut {
        var conn = Conn.new(io)
        conn.setH1ParserConfig(this.h1ParserConfig.clone())
        if (!this.h1KeepAlive) {
            conn.disableKeepAlive()
        }
        if (this.h1HalfClose) {
            conn.setAllowHalfClose()
        }
        if (this.h1TitleCaseHeaders) {
            conn.setTitleCaseHeaders()
        }
        when (val matchVal = this.h1MaxHeaders) {
            null -> {}
            else -> {
                val maxHeaders = matchVal
                conn.setHttp1MaxHeaders(maxHeaders)
            }
        }
        conn.setHttp1HeaderReadTimeout(this.h1HeaderReadTimeout)
        when (val matchVal1 = this.h1Writev) {
            null -> {}
            else -> {
                val writev = matchVal1
                if (writev) {
                    conn.setWriteStrategyQueue()
                } else {
                    conn.setWriteStrategyFlatten()
                }
            }
        }
        conn.setFlushPipeline(this.pipelineFlush)
        when (val matchVal2 = this.maxBufSize) {
            null -> {}
            else -> {
                val max = matchVal2
                conn.setMaxBufSize(max)
            }
        }
        if (!this.dateHeader) {
            conn.disableDateHeader()
        }
        val sd = Server.new(service)
        val proto = Dispatcher.new(sd, conn)
        return Connection(conn = proto)
    }

    public companion object {
        // ===== impl Builder =====
        public fun default(): Builder = Builder.new()

        /**
         * Create a new connection builder.
         */
        public fun new(): Builder = Builder(h1ParserConfig = ParserConfig.default(), h1HalfClose = false, h1KeepAlive = true, h1TitleCaseHeaders = false, h1MaxHeaders = null, h1HeaderReadTimeout = Duration.fromSecs(30uL), h1Writev = null, maxBufSize = null, pipelineFlush = false, dateHeader = true)
    }
}

/**
 * Deconstructed parts of a `Connection`.
 *
 * This allows taking apart a `Connection` at a later time, in order to
 * reclaim the IO object, and additional related pieces.
 */
public open class Parts<T, S>(
    /**
     * The original IO object used in the handshake.
     */
    public var io: T,
    /**
     * A buffer of bytes that have been read but not processed as HTTP.
     *
     * If the client sent additional bytes after its last request, and
     * this connection "ended" with an upgrade, the read buffer will contain
     * those bytes.
     *
     * You will want to check for any existing bytes if you plan to continue
     * communicating on the IO object.
     */
    public var readBuf: Bytes,
    /**
     * The `Service` used to serve this connection.
     */
    public var service: S,
) {
    override fun toString(): String = "Parts(io=$io, readBuf=$readBuf, service=$service)"

    public companion object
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
    this.conn.disableKeepAlive()
}

/**
 * Return the inner IO object, and additional information.
 *
 * If the IO object has been "rewound" the io will not contain those bytes rewound.
 * This should only be called after `pollWithoutShutdown` signals
 * that the connection is "done". Otherwise, it may not have finished
 * flushing all necessary HTTP bytes.
 *
 * # Panics
 * This method will panic if this connection is using an h2 protocol.
 */
public fun <I, S> Connection<I, S>.intoParts(): Parts<I, S> where S : HttpService<IncomingBody>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut {
    val (io, readBuf, dispatch) = this.conn.intoInner()
    return Parts(io = io, readBuf = readBuf, service = dispatch.intoService())
}

/**
 * Poll the connection for completion, but without calling `shutdown`
 * on the underlying IO.
 *
 * This is useful to allow running a connection while doing an HTTP
 * upgrade. Once the upgrade is completed, the connection would be "done",
 * but it is not desired to actually shutdown the IO object. Instead you
 * would take it back using `intoParts`.
 */
public fun <I, S> Connection<I, S>.pollWithoutShutdown(cx: Context): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> where S : HttpService<IncomingBody>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut = this.conn.pollWithoutShutdown(cx)

/**
 * Prevent shutdown of the underlying IO object at the end of service the request,
 * instead run `intoParts`. This is a convenience wrapper over `pollWithoutShutdown`.
 *
 * # Error
 *
 * This errors if the underlying connection protocol is not HTTP/1.
 */
public fun <I, S> Connection<I, S>.withoutShutdown(): Future<io.github.kotlinmania.ramahttpcore.error.Result<Parts<I, S>>> where S : HttpService<IncomingBody>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut {
    var thisRef: Connection<I, S>? = this
    return pollFn({ cx: Context ->
        run {
            val matchVal = thisRef.also { thisRef = null }
            if (true) {
                var conn = matchVal.conn
                run {
                    val matchVal1 = conn.pollWithoutShutdown(cx)
                    when {
                        matchVal1 is Poll.Ready && matchVal1.value is Result.Err -> {
                            val err = matchVal1.value.errValue()
                            Poll.Ready(Result.Err(err))
                        }
                        matchVal1 is Poll.Ready && matchVal1.value is Result.Ok -> Poll.Ready(Result.Ok(Connection(conn = conn).intoParts()))
                        else -> {
                            thisRef = Connection(conn = conn)
                            Poll.Pending
                        }
                    }
                }
            } else {
                Poll.Ready(Result.Err(io.github.kotlinmania.ramahttpcore.error.Error.newParseInternal().withDisplay("h1 server connection w/o shutdown: poll: inner connection already taken: poll after ready?")))
            }
        }
    })
}

/**
 * Enable this connection to support higher-level HTTP upgrades.
 *
 * See [the `upgrade` module](upgrade) for more.
 */
public fun <I, S> Connection<I, S>.withUpgrades(): UpgradeableConnection<I, S> where S : HttpService<IncomingBody>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut = UpgradeableConnection(inner = this)

public fun <I, S> Connection<I, S>.poll(cx: Context): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> where S : HttpService<IncomingBody>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut =
    run {
        val matchVal = io.github.kotlinmania.ramahttpcore.h2.ready(Pin.new(this.conn).poll(cx))
        when (matchVal) { is Result.Ok<*, *> -> {
            val done = matchVal.okValue()
            when (done) {
                Dispatched.Shutdown -> {}
                is Dispatched.Upgrade -> {
                    val (pending) = done
                    // With no `Send` bound on `I`, we can't try to do
                    // upgrades here. In case a user was trying to use
                    // `Body.onUpgrade` with this API, send a special
                    // error letting them know about that.
                    pending.manual()
                }
            }
            Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        }; is Result.Err<*, *> -> {
            val e = matchVal.errValue()
            Poll.Ready(Result.Err(e))
        } }
    }

/**
 * A future binding a connection with a Service with Upgrade support.
 */
public open class UpgradeableConnection<T, S> internal constructor(
    innerCtorArg: Connection<T, S>?,
) where S : HttpService<IncomingBody> {
    public var inner: Connection<T, S>? = innerCtorArg
        internal set

    public companion object {
        public operator fun <T, S> invoke(
            inner: Connection<T, S>?,
        ): UpgradeableConnection<T, S> where S : HttpService<IncomingBody> = UpgradeableConnection<T, S>(
            innerCtorArg = inner,
        )
    }
}

/**
 * Start a graceful shutdown process for this connection.
 *
 * This `Connection` should continue to be polled until shutdown
 * can finish.
 */
public fun <I, S> UpgradeableConnection<I, S>.gracefulShutdown() where S : HttpService<IncomingBody>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut {
    // Connection (`inner`) is `None` if it was upgraded (and `poll` is `Ready`).
    // In that case, we don't need to call `gracefulShutdown`.
    when (val matchVal = this.inner) {
        null -> {}
        else -> {
            val conn = matchVal
            Pin.new(conn).gracefulShutdown()
        }
    }
}

public fun <I, S> UpgradeableConnection<I, S>.poll(cx: Context): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> where S : HttpService<IncomingBody>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut {
    return when (val matchVal = this.inner) {
        null -> {
            // inner is `None`, meaning the connection was upgraded, thus it's `Poll.Ready(Ok(()))`
            Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        }
        else -> {
            val conn = matchVal
            run {
                val matchVal1 = io.github.kotlinmania.ramahttpcore.h2.ready(Pin.new(conn.conn).poll(cx))
                when {
                    matchVal1 is Result.Ok && matchVal1.okValue() == Dispatched.Shutdown -> Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                    matchVal1 is Result.Ok && matchVal1.okValue() is Dispatched.Upgrade -> {
                        val okValueVal1 = matchVal1.okValue()
                        val (pending) = okValueVal1 as Dispatched.Upgrade
                        val conn1 = this.inner.also { this.inner = null } ?: return Poll.Ready(Result.Err(io.github.kotlinmania.ramahttpcore.error.Error.newParseInternal().withDisplay("h1 server upgradeable connection: dispatch upgrade: inner connection already taken")))
                        val (io, buf, _) = conn1.intoInner()
                        pending.fulfill(Upgraded.new(io, buf))
                        Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                    }
                    matchVal1 is Result.Err -> {
                        val e = matchVal1.errValue()
                        Poll.Ready(Result.Err(e))
                    }
                    else -> error("unreachable")
                }
            }
        }
    }
}
