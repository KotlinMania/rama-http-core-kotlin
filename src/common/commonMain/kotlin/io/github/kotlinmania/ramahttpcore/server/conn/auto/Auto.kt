// port-lint: source server/conn/auto.rs
package io.github.kotlinmania.ramahttpcore.server.conn.auto

import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.ramacore.ExtensionsMut
import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramacore.error.BoxError
import io.github.kotlinmania.ramacore.error.OpaqueError
import io.github.kotlinmania.ramacore.rt.Executor
import io.github.kotlinmania.ramacore.stream.Rewind
import io.github.kotlinmania.ramahttpcore.body.incoming.Incoming
import io.github.kotlinmania.ramahttpcore.h2.codec.framedwrite.pollRead
import io.github.kotlinmania.ramahttpcore.server.conn.http1.Connection
import io.github.kotlinmania.ramahttpcore.server.conn.http1.UpgradeableConnection
import io.github.kotlinmania.ramahttpcore.server.conn.http1.withUpgrades
import io.github.kotlinmania.ramahttpcore.service.HttpService
import io.github.kotlinmania.ramautils.macros.generateSetAndWith
import io.github.kotlinmania.rustlang.alloc.io.error.new
import io.github.kotlinmania.rustlang.alloc.io.error.other
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.marker.PhantomPinned
import io.github.kotlinmania.rustlang.core.mem.NativeHandleTypeLayout
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.mem.maybeuninit.MaybeUninit
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncWrite
import io.github.kotlinmania.tokio.io.ReadBuf

// Http1 or Http2 connection.

public val H2_PREFACE: List<UByte> = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".encodeToByteArray().map { it.toUByte() }

/**
 * Http1 or Http2 connection builder.
 */
public open class Builder(
    internal var http1: io.github.kotlinmania.ramahttpcore.server.conn.http1.Builder,
    internal var http2: io.github.kotlinmania.ramahttpcore.server.conn.http2.Builder,
    public var version: Version?,
) {
    public open fun clone(): Builder = Builder(http1, http2, version)

    override fun toString(): String = "Builder(http1=$http1, http2=$http2, version=$version)"

    /**
     * Http1 configuration.
     */
    public open fun http1(): Http1Builder = Http1Builder(inner = this)

    /**
     * Http2 configuration.
     */
    public open fun http2(): Http2Builder = Http2Builder(inner = this)

    /**
     * Only accepts HTTP/2
     *
     * Does not do anything if used with [serveConnectionWithUpgrades]
     *
     * [serveConnectionWithUpgrades]: Builder.serveConnectionWithUpgrades
     */
    public open fun http2Only(): Builder {
        val selfMut = this.clone()
        check(selfMut.version == null)
        selfMut.version = Version.H2
        return selfMut
    }

    /**
     * Only accepts HTTP/1
     *
     * Does not do anything if used with [serveConnectionWithUpgrades]
     *
     * [serveConnectionWithUpgrades]: Builder.serveConnectionWithUpgrades
     */
    public open fun http1Only(): Builder {
        val selfMut = this.clone()
        check(selfMut.version == null)
        selfMut.version = Version.H1
        return selfMut
    }

    /**
     * Returns `true` if this builder can serve an HTTP/1.1-based connection.
     */
    public open fun isHttp1Available(): Boolean =
        when (this.version) {
            null -> true
            Version.H1 -> true
            Version.H2 -> false
        }

    /**
     * Returns `true` if this builder can serve an HTTP/2-based connection.
     */
    public open fun isHttp2Available(): Boolean =
        when (this.version) {
            Version.H1 -> false
            null -> true
            Version.H2 -> true
        }

    /**
     * Bind a connection together with a [Service].
     */
    public open fun <I, S> serveConnection(io: I, service: S): Connection<I, S> where S : HttpService<Incoming>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut {
        val state =
            when (this.version) {
                Version.H1 -> {
                    val io1 = Rewind.newBuffered(io, Bytes.new())
                    val conn = this.http1.serveConnection(io1, service)
                    ConnState.H1(conn = conn)
                }
                Version.H2 -> {
                    val io2 = Rewind.newBuffered(io, Bytes.new())
                    val conn1 = this.http2.serveConnection(io2, service)
                    ConnState.H2(conn = conn1)
                }
                else -> ConnState.ReadVersion(readVersion = readVersion(io), builder = Cow.Borrowed(this), service = service)
            }
        return Connection(state = state)
    }

    /**
     * Bind a connection together with a [Service], with the ability to
     * handle HTTP upgrades. This requires that the IO object implements
     * `Send`.
     */
    public open fun <I, S> serveConnectionWithUpgrades(io: I, service: S): UpgradeableConnection<I, S> where S : HttpService<Incoming>, I : AsyncRead, I : AsyncWrite = UpgradeableConnection(state = UpgradeableConnState.ReadVersion(readVersion = readVersion(io), builder = Cow.Borrowed(this), service = service))

    public companion object {
        /**
         * Create a new auto connection builder.
         */
        public fun new(executor: Executor): Builder = Builder(http1 = io.github.kotlinmania.ramahttpcore.server.conn.http1.Builder.new(), http2 = io.github.kotlinmania.ramahttpcore.server.conn.http2.Builder.new(executor), version = null)
    }
}

public sealed class Version {
    public data object H1 : Version()
    public data object H2 : Version()

    private fun kmDiscriminant(): Int =
        when (this) {
            H1 -> 0
            H2 -> 1
        }

    public fun toByte(): Byte = kmDiscriminant().toByte()

    public fun toUByte(): UByte = kmDiscriminant().toUByte()

    public fun toShort(): Short = kmDiscriminant().toShort()

    public fun toUShort(): UShort = kmDiscriminant().toUShort()

    public fun toInt(): Int = kmDiscriminant()

    public fun toUInt(): UInt = kmDiscriminant().toUInt()

    public fun toLong(): Long = kmDiscriminant().toLong()

    public fun toULong(): ULong = kmDiscriminant().toULong()
}

internal fun <I> readVersion(io: I): ReadVersion<I> where I : AsyncRead = ReadVersion(io = io, buf = run { val repeatElem0 = MaybeUninit.uninit(NativeHandleTypeLayout<ReadVersion<I>>()); List(24) { repeatElem0 } }, filled = 0, version = Version.H2, cancelled = false, pin = PhantomPinned)

public fun <I> ReadVersion<I>.cancel() {
    this.project().cancelled = true
}

public fun <I> ReadVersion<I>.poll(cx: Context): Poll<Result<Pair<Version, Rewind<I>>, Error>> where I : AsyncRead {
    val thisRef = this.project()
    if (thisRef.cancelled) {
        return Poll.Ready(Result.Err(Error.new(ErrorKind.Interrupted, "Cancelled")))
    }
    val buf = ReadBuf.uninit(thisRef.buf)
    buf.advance(thisRef.filled)
    // We start as H2 and switch to H1 as soon as we don't have the preface.
    while (buf.filled().len() < H2_PREFACE.size) {
        val io = thisRef.io.asMut() ?: return Poll.Ready(Result.Err(Error.other(OpaqueError.fromDisplay("unexpected error: ReadVersion(..., >IO<) already taken in earlier Poll::ready, cannot read from it, report bug in rama repo"))))
        val len = buf.filled().len()
        when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(Pin.new(io).pollRead(cx, buf))) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
        }
        thisRef.filled = buf.filled().len()
        // We starts as H2 and switch to H1 when we don't get the preface.
        if (buf.filled().len() == len || buf.filled()[len until buf.filled().size] != ((H2_PREFACE).subList(len, buf.filled().len()))) {
            thisRef.version = Version.H1
            break
        }
    }
    val io1 = thisRef.io.take() ?: return Poll.Ready(Result.Err(Error.other(OpaqueError.fromDisplay("unexpected error: ReadVersion(..., >IO<) already taken in earlier Poll::ready, cannot take it again, report bug in rama repo"))))
    val buf1 = buf.filled().toVec()
    return Poll.Ready(Result.Ok(Pair(thisRef.version, Rewind.newBuffered(io1, Bytes.from(buf1)))))
}

// A custom COW, since the libstd is has ToOwned bounds that are too eager.
public sealed class Cow<T> {
    public data class Borrowed<T>(
        public var value: T,
    ) : Cow<T>()
    public data class Owned<T>(
        public var value: T,
    ) : Cow<T>()

    public open fun deref(): T =
        when (this) {
            is Cow.Borrowed<*, *> -> {
                val (t) = this as Cow.Borrowed<T>
                t
            }
            is Cow.Owned<*, *> -> {
                val (t1) = this as Cow.Owned<T>
                t1
            }
        }
}

public typealias Http1Connection<I, S> = Connection<Rewind<I>, S>

public typealias Http2Connection<I, S> = io.github.kotlinmania.ramahttpcore.server.conn.http2.Connection<Rewind<I>, S>

/**
 * Start a graceful shutdown process for this connection.
 *
 * This `Connection` should continue to be polled until shutdown can finish.
 *
 * # Note
 *
 * This should only be called while the `Connection` future is still pending. If called after
 * `Connection.poll` has resolved, this does nothing.
 */
public fun <I, S> Connection<I, S>.gracefulShutdown() where S : HttpService<Incoming>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut {
    when (val matchVal = this.project().state.project()) {
        is ConnStateProj.ReadVersion -> {
            val readVersion = matchVal.readVersion
            readVersion.cancel()
        }
        is ConnStateProj.H1 -> {
            val conn = matchVal.conn
            conn.gracefulShutdown()
        }
        is ConnStateProj.H2 -> {
            val conn1 = matchVal.conn
            conn1.gracefulShutdown()
        }
    }
}

/**
 * Make this Connection static, instead of borrowing from Builder.
 */
public fun <I, S> Connection<I, S>.intoOwned(): Connection<I, S> where S : HttpService<Incoming>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut =
    Connection(state = when (val matchVal = this.state) {
        is ConnState.ReadVersion -> {
            val readVersion = matchVal.readVersion
            val builder = matchVal.builder
            val service = matchVal.service
            ConnState.ReadVersion(readVersion = ::readVersion, service = service, builder = Cow.Owned(builder.clone()))
        }
        is ConnState.H1 -> {
            val conn = matchVal.conn
            ConnState.H1(conn = conn)
        }
        is ConnState.H2 -> {
            val conn1 = matchVal.conn
            ConnState.H2(conn = conn1)
        }
    })

public fun <I, S> Connection<I, S>.poll(cx: Context): Poll<Result<Unit, BoxError>> where S : HttpService<Incoming>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut {
    while (true) {
        val thisRef = this.asMut().project()
        when (val matchVal = thisRef.state.asMut().project()) {
            is ConnStateProj.ReadVersion -> {
                val readVersion = matchVal.readVersion
                val builder = matchVal.builder
                var service = matchVal.service
                val (version, io) = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(readVersion.poll(cx))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                val service1 = service.take() ?: return Poll.Ready(Result.Err(OpaqueError.fromDisplay("unexpected error: auto http svc in connection already taken, report bug in rama repo").intoBoxed()))
                when (version) {
                    Version.H1 -> {
                        val conn = builder.http1.serveConnection(io, service1)
                        thisRef.state.set(ConnState.H1(conn = conn))
                    }
                    Version.H2 -> {
                        val conn1 = builder.http2.serveConnection(io, service1)
                        thisRef.state.set(ConnState.H2(conn = conn1))
                    }
                }
            }
            is ConnStateProj.H1 -> {
                val conn2 = matchVal.conn
                return conn2.poll(cx).mapErr(Into::into)
            }
            is ConnStateProj.H2 -> {
                val conn3 = matchVal.conn
                return conn3.poll(cx).mapErr(Into::into)
            }
        }
    }
}

public typealias Http1UpgradeableConnection<I, S> = UpgradeableConnection<I, S>

/**
 * Start a graceful shutdown process for this connection.
 *
 * This `UpgradeableConnection` should continue to be polled until shutdown can finish.
 *
 * # Note
 *
 * This should only be called while the `Connection` future is still nothing. pending. If
 * called after `UpgradeableConnection.poll` has resolved, this does nothing.
 */
public fun <I, S> UpgradeableConnection<I, S>.gracefulShutdown() where S : HttpService<Incoming>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut {
    when (val matchVal = this.project().state.project()) {
        is UpgradeableConnStateProj.ReadVersion -> {
            val readVersion = matchVal.readVersion
            readVersion.cancel()
        }
        is UpgradeableConnStateProj.H1 -> {
            val conn = matchVal.conn
            conn.gracefulShutdown()
        }
        is UpgradeableConnStateProj.H2 -> {
            val conn1 = matchVal.conn
            conn1.gracefulShutdown()
        }
    }
}

/**
 * Make this Connection static, instead of borrowing from Builder.
 */
public fun <I, S> UpgradeableConnection<I, S>.intoOwned(): UpgradeableConnection<I, S> where S : HttpService<Incoming>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut =
    UpgradeableConnection(state = when (val matchVal = this.state) {
        is UpgradeableConnState.ReadVersion -> {
            val readVersion = matchVal.readVersion
            val builder = matchVal.builder
            val service = matchVal.service
            UpgradeableConnState.ReadVersion(readVersion = ::readVersion, service = service, builder = Cow.Owned(builder.clone()))
        }
        is UpgradeableConnState.H1 -> {
            val conn = matchVal.conn
            UpgradeableConnState.H1(conn = conn)
        }
        is UpgradeableConnState.H2 -> {
            val conn1 = matchVal.conn
            UpgradeableConnState.H2(conn = conn1)
        }
    })

public fun <I, S> UpgradeableConnection<I, S>.poll(cx: Context): Poll<Result<Unit, BoxError>> where S : HttpService<Incoming>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut {
    while (true) {
        val thisRef = this.asMut().project()
        when (val matchVal = thisRef.state.asMut().project()) {
            is UpgradeableConnStateProj.ReadVersion -> {
                val readVersion = matchVal.readVersion
                val builder = matchVal.builder
                var service = matchVal.service
                val (version, io) = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(readVersion.poll(cx))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                val service1 = service.take() ?: return Poll.Ready(Result.Err(OpaqueError.fromDisplay("unexpected error: auto http svc in upgradeable connection already taken, report bug in rama repo").intoBoxed()))
                when (version) {
                    Version.H1 -> {
                        val conn = builder.http1.serveConnection(io, service1).withUpgrades()
                        thisRef.state.set(UpgradeableConnState.H1(conn = conn))
                    }
                    Version.H2 -> {
                        val conn1 = builder.http2.serveConnection(io, service1)
                        thisRef.state.set(UpgradeableConnState.H2(conn = conn1))
                    }
                }
            }
            is UpgradeableConnStateProj.H1 -> {
                val conn2 = matchVal.conn
                return conn2.poll(cx).mapErr(Into::into)
            }
            is UpgradeableConnStateProj.H2 -> {
                val conn3 = matchVal.conn
                return conn3.poll(cx).mapErr(Into::into)
            }
        }
    }
}

/**
 * Http1 part of builder.
 */
public open class Http1Builder(
    public var inner: Builder,
) {
    /**
     * Http2 configuration.
     */
    public open fun http2(): Http2Builder = Http2Builder(inner = this.inner)

    init {
        generateSetAndWith(doc, " Set whether the `date` header should be included in HTTP responses.", doc, "", doc, " Note that including the `date` header is recommended by RFC 7231.", doc, "", doc, " Default is `true`.", autoDateHeader, this, enabled, Http1Builder, this, inner, http1, setAutoDateHeader, enabled, this)
    }

    init {
        generateSetAndWith(doc, " Set whether HTTP/1 connections should support half-closures.", doc, "", doc, " Clients can chose to shutdown their write-side while waiting", doc, " for the server to respond. Setting this to `true` will", doc, " prevent closing the connection immediately if `read`", doc, " detects an EOF in the middle of a request.", doc, "", doc, " Default is `false`.", halfClose, this, value, Http1Builder, this, inner, http1, setHalfClose, value, this)
    }

    init {
        generateSetAndWith(doc, " Enables or disables HTTP/1 keep-alive.", doc, "", doc, " Default is `true`.", keepAlive, this, value, Http1Builder, this, inner, http1, setKeepAlive, value, this)
    }

    init {
        generateSetAndWith(doc, " Set whether HTTP/1 connections will write header names as title case at", doc, " the socket level.", doc, "", doc, " Note that this setting does not affect HTTP/2.", doc, "", doc, " Default is `false`.", titleCaseHeaders, this, enabled, Http1Builder, this, inner, http1, setTitleCaseHeaders, enabled, this)
    }

    init {
        generateSetAndWith(doc, " Set whether HTTP/1 connections will silently ignored malformed header lines.", doc, "", doc, " If this is enabled and a header line does not start with a valid header", doc, " name, or does not include a colon at all, the line will be silently ignored", doc, " and no error will be reported.", doc, "", doc, " Default is `false`.", ignoreInvalidHeaders, this, enabled, Http1Builder, this, inner, http1, setIgnoreInvalidHeaders, enabled, this)
    }

    init {
        generateSetAndWith(doc, " Set the maximum number of headers.", doc, "", doc, " When a request is received, the parser will reserve a buffer to store headers for optimal", doc, " performance.", doc, "", doc, " If server receives more headers than the buffer size, it responds to the client with", doc, " \"431 Request Header Fields Too Large\".", doc, "", doc, " The headers is allocated on the stack by default, which has higher performance. After", doc, " setting this value, headers will be allocated in heap memory, that is, heap memory", doc, " allocation will occur for each request, and there will be a performance drop of about 5%.", doc, "", doc, " Note that this setting does not affect HTTP/2.", doc, "", doc, " Default is 100.", maxHeaders, this, value, Option, Http1Builder, this, inner, http1, maybeSetMaxHeaders, value, this)
    }

    init {
        generateSetAndWith(doc, " Set a timeout for reading client request headers. If a client does not", doc, " transmit the entire header within this time, the connection is closed.", doc, "", doc, " Default is currently 30 seconds, but do not depend on that.", headerReadTimeout, this, readTimeout, Duration, Http1Builder, this, inner, http1, setHeaderReadTimeout, readTimeout, this)
    }

    init {
        generateSetAndWith(doc, " Set whether HTTP/1 connections should try to use vectored writes,", doc, " or always flatten into a single buffer.", doc, "", doc, " Note that setting this to false may mean more copies of body data,", doc, " but may also improve performance when an IO transport doesn't", doc, " support vectored writes well, such as most TLS implementations.", doc, "", doc, " Setting this to true will force hyper to use queued strategy", doc, " which may eliminate unnecessary cloning on some TLS backends", doc, "", doc, " Default is `auto`. In this mode rama-http-core will try to guess which", doc, " mode to use", writev, this, value, Option, Http1Builder, this, inner, http1, maybeSetWritev, value, this)
    }

    init {
        generateSetAndWith(doc, " Set the maximum buffer size for the connection.", doc, "", doc, " Default is ~400kb.", doc, "", doc, " # Errors", doc, "", doc, " The minimum value allowed is 8192. This method errors if the passed `max` is less than the minimum.", maxBufSize, this, max, Result, Http1Builder, OpaqueError, this, inner, http1, trySetMaxBufSize, max, Ok, this)
    }

    init {
        generateSetAndWith(doc, " Aggregates flushes to better support pipelined responses.", doc, "", doc, " Experimental, may have bugs.", doc, "", doc, " Default is `false`.", pipelineFlush, this, enabled, Http1Builder, this, inner, http1, setPipelineFlush, enabled, this)
    }

    /**
     * Bind a connection together with a [Service].
     */
    public open fun <I, S> serveConnection(io: I, service: S): Result<Unit, BoxError> where S : HttpService<Incoming>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut = this.inner.serveConnection(io, service)

    /**
     * Bind a connection together with a [Service], with the ability to
     * handle HTTP upgrades. This requires that the IO object implements
     * `Send`.
     */
    public open fun <I, S> serveConnectionWithUpgrades(io: I, service: S): UpgradeableConnection<I, S> where S : HttpService<Incoming>, I : AsyncRead, I : AsyncWrite = this.inner.serveConnectionWithUpgrades(io, service)

    public companion object
}

/**
 * Http2 part of builder.
 */
public open class Http2Builder(
    public var inner: Builder,
) {
    /**
     * Http1 configuration.
     */
    public open fun http1(): Http1Builder = Http1Builder(inner = this.inner)

    init {
        generateSetAndWith(doc, " Configures the maximum number of pending reset streams allowed before a GOAWAY will be sent.", doc, "", doc, " This will default to the default value set by the [`h2` crate](https://crates.io/crates/h2).", doc, " As of v0.4.0, it is 20.", doc, "", doc, " See <https://github.com/hyperium/hyper/issues/2877> for more information.", maxPendingAcceptResetStreams, this, max, Option, Http2Builder, this, inner, http2, maybeSetMaxPendingAcceptResetStreams, max, this)
    }

    init {
        generateSetAndWith(doc, " Configures the maximum number of local reset streams allowed before a GOAWAY will be sent.", doc, "", doc, " If not set, rama-http-core will use a default, currently of 1024.", doc, "", doc, " If `None` is supplied, rama-http-core will not apply any limit.", doc, " This is not advised, as it can potentially expose servers to DOS vulnerabilities.", doc, "", doc, " See <https://rustsec.org/advisories/RUSTSEC-2024-0003.html> for more information.", maxLocalErrorResetStreams, this, max, Option, Http2Builder, this, inner, http2, maybeSetMaxLocalErrorResetStreams, max, this)
    }

    init {
        generateSetAndWith(doc, " Sets the [`SETTINGS_INITIAL_WINDOW_SIZE`][spec] option for HTTP2", doc, " stream-level flow control.", doc, "", doc, " If not set, rama-http-core will use a default.", doc, "", doc, " [spec]: https://http2.github.io/http2-spec/#SETTINGS_INITIAL_WINDOW_SIZE", initialStreamWindowSize, this, sz, Http2Builder, this, inner, http2, setInitialStreamWindowSize, sz, this)
    }

    init {
        generateSetAndWith(doc, " Sets the max connection-level flow control for HTTP2.", doc, "", doc, " If not set, rama-http-core will use a default.", initialConnectionWindowSize, this, sz, Http2Builder, this, inner, http2, setInitialConnectionWindowSize, sz, this)
    }

    init {
        generateSetAndWith(doc, " Sets whether to use an adaptive flow control.", doc, "", doc, " Enabling this will override the limits set in", doc, " `http2_initial_stream_window_size` and", doc, " `http2_initial_connection_window_size`.", adaptiveWindow, this, enabled, Http2Builder, this, inner, http2, setAdaptiveWindow, enabled, this)
    }

    init {
        generateSetAndWith(doc, " Sets the maximum frame size to use for HTTP2.", doc, "", doc, " If not set, rama-http-core will use a default.", maxFrameSize, this, sz, Http2Builder, this, inner, http2, setMaxFrameSize, sz, this)
    }

    init {
        generateSetAndWith(doc, " Sets the [`SETTINGS_MAX_CONCURRENT_STREAMS`][spec] option for HTTP2", doc, " connections.", doc, "", doc, " Default is 200. Passing `None` will remove any limit.", doc, "", doc, " [spec]: https://http2.github.io/http2-spec/#SETTINGS_MAX_CONCURRENT_STREAMS", maxConcurrentStreams, this, max, Http2Builder, this, inner, http2, setMaxConcurrentStreams, max, this)
    }

    init {
        generateSetAndWith(doc, " Sets an interval for HTTP2 Ping frames should be sent to keep a", doc, " connection alive.", doc, "", doc, " Pass `None` to disable HTTP2 keep-alive.", doc, "", doc, " Default is currently disabled.", keepAliveInterval, this, interval, Option, Duration, Http2Builder, this, inner, http2, maybeSetKeepAliveInterval, interval, this)
    }

    init {
        generateSetAndWith(doc, " Sets a timeout for receiving an acknowledgement of the keep-alive ping.", doc, "", doc, " If the ping is not acknowledged within the timeout, the connection will", doc, " be closed. Does nothing if `http2_keep_alive_interval` is disabled.", doc, "", doc, " Default is 20 seconds.", keepAliveTimeout, this, timeout, Duration, Http2Builder, this, inner, http2, setKeepAliveTimeout, timeout, this)
    }

    init {
        generateSetAndWith(doc, " Set the maximum write buffer size for each HTTP/2 stream.", doc, "", doc, " Default is currently ~400KB, but may change.", maxSendBufSize, this, max, Http2Builder, this, inner, http2, setMaxSendBufSize, max, this)
    }

    init {
        generateSetAndWith(doc, " Enables the [extended CONNECT protocol].", doc, "", doc, " [extended CONNECT protocol]: https://datatracker.ietf.org/doc/html/rfc8441#section-4", enableConnectProtocol, this, Http2Builder, this, inner, http2, setEnableConnectProtocol, this)
    }

    init {
        generateSetAndWith(doc, " Sets the max size of received header frames.", doc, "", doc, " Default is currently ~16MB, but may change.", maxHeaderListSize, this, max, Http2Builder, this, inner, http2, setMaxHeaderListSize, max, this)
    }

    init {
        generateSetAndWith(doc, " Set whether the `date` header should be included in HTTP responses.", doc, "", doc, " Note that including the `date` header is recommended by RFC 7231.", doc, "", doc, " Default is `true`.", autoDateHeader, this, enabled, Http2Builder, this, inner, http2, setAutoDateHeader, enabled, this)
    }

    /**
     * Bind a connection together with a [Service].
     */
    public open fun <I, S> serveConnection(io: I, service: S): Result<Unit, BoxError> where S : HttpService<Incoming>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut = this.inner.serveConnection(io, service)

    /**
     * Bind a connection together with a [Service], with the ability to
     * handle HTTP upgrades. This requires that the IO object implements
     * `Send`.
     */
    public open fun <I, S> serveConnectionWithUpgrades(io: I, service: S): UpgradeableConnection<I, S> where S : HttpService<Incoming>, I : AsyncRead, I : AsyncWrite = this.inner.serveConnectionWithUpgrades(io, service)

    public companion object
}
