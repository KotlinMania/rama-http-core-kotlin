// port-lint: source client/conn/http2.rs
package io.github.kotlinmania.ramahttpcore.client.conn.http2

import io.github.kotlinmania.ramacore.ExtensionsMut
import io.github.kotlinmania.ramacore.error.BoxError
import io.github.kotlinmania.ramacore.rt.Executor
import io.github.kotlinmania.ramahttp.proto.h2.frame.EarlyFrame
import io.github.kotlinmania.ramahttpcore.client.dispatch.TrySendError
import io.github.kotlinmania.ramahttpcore.client.dispatch.UnboundedSender
import io.github.kotlinmania.ramahttpcore.client.dispatch.channel
import io.github.kotlinmania.ramahttpcore.error.Error
import io.github.kotlinmania.ramahttpcore.proto.Dispatched
import io.github.kotlinmania.ramahttpcore.proto.h2.client.ClientTask
import io.github.kotlinmania.ramahttpcore.proto.h2.client.Config
import io.github.kotlinmania.ramahttpcore.proto.h2.client.handshakeWithBuilder
import io.github.kotlinmania.ramahttpcore.proto.h2.client.newBuilder
import io.github.kotlinmania.ramahttptypes.Request
import io.github.kotlinmania.ramahttptypes.Response
import io.github.kotlinmania.ramahttptypes.StreamingBody
import io.github.kotlinmania.ramahttptypes.proto.h2.PseudoHeaderOrder
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.SettingOrder
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.SettingsConfig
import io.github.kotlinmania.ramautils.macros.generateSetAndWith
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.rustlang.std.future.pollFn
import io.github.kotlinmania.rustlang.std.task.Ready
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncWrite
import io.github.kotlinmania.ramahttpcore.body.incoming.Incoming as IncomingBody

// HTTP/2 client connections

/**
 * The sender side of an established connection.
 */
public open class SendRequest<B> internal constructor(
    dispatchCtorArg: UnboundedSender<Request<B>, Response<IncomingBody>>,
) {
    public var dispatch: UnboundedSender<Request<B>, Response<IncomingBody>> = dispatchCtorArg
        internal set

    public open fun clone(): SendRequest<B> = SendRequest(dispatch = this.dispatch.clone())

    // ===== impl SendRequest

    /**
     * Polls to determine whether this sender can be used yet for a request.
     *
     * If the associated connection is closed, this returns an Error.
     */
    public open fun pollReady(cx: Context): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> =
        if (this.isClosed()) {
            Poll.Ready(Result.Err(Error.newClosed()))
        } else {
            Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        }

    /**
     * Waits until the dispatcher is ready
     *
     * If the associated connection is closed, this returns an Error.
     */
    public open fun ready(): io.github.kotlinmania.ramahttpcore.error.Result<Unit> = pollFn({ cx: Context -> this.pollReady(cx) })

    /**
     * Checks if the connection is currently ready to send a request.
     *
     * # Note
     *
     * This is mostly a hint. Due to inherent latency of networks, it is
     * possible that even after checking this is ready, sending a request
     * may still fail because the connection was closed in the meantime.
     */
    public open fun isReady(): Boolean = this.dispatch.isReady()

    /**
     * Checks if the connection side has been closed.
     */
    public open fun isClosed(): Boolean = this.dispatch.isClosed()

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            debugStructNew(f, "SendRequest").finish()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    public companion object {
        public operator fun <B> invoke(
            dispatch: UnboundedSender<Request<B>, Response<IncomingBody>>,
        ): SendRequest<B> = SendRequest<B>(
            dispatchCtorArg = dispatch,
        )
    }
}

/**
 * A future that processes all HTTP state for the IO object.
 *
 * In most cases, this should just be spawned into an executor, so that it
 * can process incoming and outgoing messages, notice hangups, and the like.
 *
 * Instances of this type are typically created via the [handshake] function
 */
public open class Connection<T, B> internal constructor(
    innerCtorArg: Pair<PhantomData<T>, ClientTask<B, T>>,
) where T : AsyncRead, T : AsyncWrite, B : StreamingBody {
    public var inner: Pair<PhantomData<T>, ClientTask<B, T>> = innerCtorArg
        internal set

    // ===== impl Connection

    /**
     * Returns whether the [extended CONNECT protocol][1] is enabled or not.
     *
     * This setting is configured by the server peer by sending the
     * [`SETTINGS_ENABLE_CONNECT_PROTOCOL` parameter][2] in a `SETTINGS` frame.
     * This method returns the currently acknowledged value received from the
     * remote.
     *
     * [1]: https://datatracker.ietf.org/doc/html/rfc8441#section-4
     * [2]: https://datatracker.ietf.org/doc/html/rfc8441#section-3
     */
    public open fun isExtendedConnectProtocolEnabled(): Boolean = this.inner.second.isExtendedConnectProtocolEnabled()

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            debugStructNew(f, "Connection").finish()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    public companion object {
        public operator fun <T, B> invoke(
            inner: Pair<PhantomData<T>, ClientTask<B, T>>,
        ): Connection<T, B> where T : AsyncRead, T : AsyncWrite, B : StreamingBody = Connection<T, B>(
            innerCtorArg = inner,
        )
    }
}

/**
 * A builder to configure an HTTP connection.
 *
 * After setting options, the builder is used to create a handshake future.
 *
 * **Note**: The default values of options are *not considered stable*. They
 * are subject to change at any time.
 */
public open class Builder internal constructor(
    public var exec: Executor,
    public var h2Builder: Config,
    public var headersPseudoOrder: PseudoHeaderOrder?,
    earlyFramesCtorArg: Vec<EarlyFrame, Global>?,
) {
    public var earlyFrames: Vec<EarlyFrame, Global>? = earlyFramesCtorArg
        internal set

    public open fun clone(): Builder = Builder(exec, h2Builder, headersPseudoOrder, earlyFrames)

    override fun toString(): String = "Builder(exec=$exec, h2Builder=$h2Builder, headersPseudoOrder=$headersPseudoOrder, earlyFrames=$earlyFrames)"

    // ===== impl Builder
    init {
        generateSetAndWith(settingConfig, this, config, SettingsConfig, Builder, this, setHeaderTableSize, config, headerTableSize, setMaxConcurrentStreams, config, maxConcurrentStreams, setInitialStreamWindowSize, config, initialWindowSize, setMaxFrameSize, config, maxFrameSize, Some, value, config, enablePush, this, setEnablePush, value, 0, Some, value, config, maxHeaderListSize, this, setMaxHeaderListSize, value, Some, value, config, enableConnectProtocol, this, setEnableConnectProtocol, value, Some, value, config, noRfc7540Priorities, this, setNoRfc7540Priorities, value, Some, order, config, settingOrder, clone, this, setSettingOrder, order, this)
    }

    init {
        generateSetAndWith(doc, " Sets the [`SETTINGS_INITIAL_WINDOW_SIZE`][spec] option for HTTP2", doc, " stream-level flow control.", doc, "", doc, " Passing `None` will do nothing.", doc, "", doc, " If not set, rama_http_core will use a default.", doc, "", doc, " [spec]: https://httpwg.org/specs/rfc9113.html#SETTINGS_INITIAL_WINDOW_SIZE", initialStreamWindowSize, this, sz, Into, Option, Builder, Some, sz, sz, into, this, h2Builder, adaptiveWindow, false, this, h2Builder, initialStreamWindowSize, sz, this)
    }

    init {
        generateSetAndWith(doc, " Sets the max connection-level flow control for HTTP2", doc, "", doc, " If not set, rama_http_core will use a default.", initialConnectionWindowSize, this, sz, Builder, this, h2Builder, adaptiveWindow, false, this, h2Builder, initialConnWindowSize, sz, this)
    }

    init {
        generateSetAndWith(doc, " Sets the initial maximum of locally initiated (send) streams.", doc, "", doc, " This value will be overwritten by the value included in the initial", doc, " SETTINGS frame received from the peer as part of a [connection preface].", doc, "", doc, " If not set, rama_http_core will use a default.", doc, "", doc, " [connection preface]: https://httpwg.org/specs/rfc9113.html#preface", initialMaxSendStreams, this, initial, Builder, this, h2Builder, initialMaxSendStreams, initial, this)
    }

    init {
        generateSetAndWith(doc, " Sets whether to use an adaptive flow control.", doc, "", doc, " Enabling this will override the limits set in", doc, " `initial_stream_window_size` and", doc, " `initial_connection_window_size`.", adaptiveWindow, this, enabled, Builder, this, h2Builder, adaptiveWindow, enabled, enabled, this, h2Builder, initialConnWindowSize, proto, h2, SPEC_WINDOW_SIZE, this, h2Builder, initialStreamWindowSize, proto, h2, SPEC_WINDOW_SIZE, this)
    }

    init {
        generateSetAndWith(doc, " Sets the maximum frame size to use for HTTP2.", doc, "", doc, " Default is currently 16KB, but can change.", maxFrameSize, this, sz, Into, Option, Builder, this, h2Builder, maxFrameSize, sz, into, this)
    }

    init {
        generateSetAndWith(doc, " Sets the max size of received header frames.", doc, "", doc, " Default is currently 16KB, but can change.", maxHeaderListSize, this, max, Builder, this, h2Builder, maxHeaderListSize, max, this)
    }

    init {
        generateSetAndWith(doc, " Sets the header table size.", doc, "", doc, " This setting informs the peer of the maximum size of the header compression", doc, " table used to encode header blocks, in octets. The encoder may select any value", doc, " equal to or less than the header table size specified by the sender.", doc, "", doc, " The default value of crate `h2` is 4,096.", headerTableSize, this, size, Into, Option, Builder, this, h2Builder, headerTableSize, size, into, this)
    }

    init {
        generateSetAndWith(doc, " Sets the maximum number of concurrent streams.", doc, "", doc, " The maximum concurrent streams setting only controls the maximum number", doc, " of streams that can be initiated by the remote peer. In other words,", doc, " when this setting is set to 100, this does not limit the number of", doc, " concurrent streams that can be created by the caller.", doc, "", doc, " It is recommended that this value be no smaller than 100, so as to not", doc, " unnecessarily limit parallelism. However, any value is legal, including", doc, " 0. If `max` is set to 0, then the remote will not be permitted to", doc, " initiate streams.", doc, "", doc, " Note that streams in the reserved state, i.e., push promises that have", doc, " been reserved but the stream has not started, do not count against this", doc, " setting.", doc, "", doc, " Also note that if the remote *does* exceed the value set here, it is not", doc, " a protocol level error. Instead, the `h2` library will immediately reset", doc, " the stream.", doc, "", doc, " See [Section 5.1.2] in the HTTP/2 spec for more details.", doc, "", doc, " [Section 5.1.2]: https://http2.github.io/http2-spec/#rfc.section.5.1.2", maxConcurrentStreams, this, max, Into, Option, Builder, this, h2Builder, maxConcurrentStreams, max, into, this)
    }

    init {
        generateSetAndWith(doc, " Sets an interval for HTTP2 Ping frames should be sent to keep a", doc, " connection alive.", doc, "", doc, " Pass `None` to disable HTTP2 keep-alive.", doc, "", doc, " Default is currently disabled.", keepAliveInterval, this, interval, Into, Option, Duration, Builder, this, h2Builder, keepAliveInterval, interval, into, this)
    }

    init {
        generateSetAndWith(doc, " Sets a timeout for receiving an acknowledgement of the keep-alive ping.", doc, "", doc, " If the ping is not acknowledged within the timeout, the connection will", doc, " be closed. Does nothing if `keep_alive_interval` is disabled.", doc, "", doc, " Default is 20 seconds.", keepAliveTimeout, this, timeout, Duration, Builder, this, h2Builder, keepAliveTimeout, timeout, this)
    }

    init {
        generateSetAndWith(doc, " Sets whether HTTP2 keep-alive should apply while the connection is idle.", doc, "", doc, " If disabled, keep-alive pings are only sent while there are open", doc, " request/responses streams. If enabled, pings are also sent when no", doc, " streams are active. Does nothing if `keep_alive_interval` is", doc, " disabled.", doc, "", doc, " Default is `false`.", keepAliveWhileIdle, this, enabled, Builder, this, h2Builder, keepAliveWhileIdle, enabled, this)
    }

    init {
        generateSetAndWith(doc, " Sets the maximum number of HTTP2 concurrent locally reset streams.", doc, "", doc, " See the documentation of [`h2::client::Builder::max_concurrent_reset_streams`] for more", doc, " details.", doc, "", doc, " The default value is determined by the `h2` crate.", doc, "", doc, " [`h2::client::Builder::max_concurrent_reset_streams`]: https://docs.rs/h2/client/struct.Builder.html#method.max_concurrent_reset_streams", maxConcurrentResetStreams, this, max, Builder, this, h2Builder, maxConcurrentResetStreams, Some, max, this)
    }

    init {
        generateSetAndWith(doc, " Set the maximum write buffer size for each HTTP/2 stream.", doc, "", doc, " Default is currently 1MB, but may change.", maxSendBufSize, this, max, Builder, this, h2Builder, maxSendBufferSize, max, this)
    }

    init {
        generateSetAndWith(doc, " Configures the maximum number of pending reset streams allowed before a GOAWAY will be sent.", doc, "", doc, " This will default to the default value set by the `h2` module. For now this is `20`.", maxPendingAcceptResetStreams, this, max, Into, Option, Builder, this, h2Builder, maxPendingAcceptResetStreams, max, into, this)
    }

    init {
        generateSetAndWith(enablePush, this, enable, Builder, this, h2Builder, enablePush, enable, this)
    }

    init {
        generateSetAndWith(enableConnectProtocol, this, value, Builder, this, h2Builder, enableConnectProtocol, Some, value, this)
    }

    init {
        generateSetAndWith(noRfc7540Priorities, this, value, Builder, this, h2Builder, noRfc7540Priorities, Some, value, this)
    }

    init {
        generateSetAndWith(settingOrder, this, order, SettingOrder, Builder, this, h2Builder, settingOrder, Some, order, this)
    }

    init {
        generateSetAndWith(headersPseudoOrder, this, order, PseudoHeaderOrder, Builder, this, headersPseudoOrder, Some, order, this)
    }

    init {
        generateSetAndWith(earlyFrames, this, frames, Vec, EarlyFrame, Builder, this, earlyFrames, Some, frames, this)
    }

    /**
     * Constructs a connection with the configured options and IO.
     * See [`client.conn`](client.conn) for more.
     *
     * Note, if [Connection] is not `await`-ed, [SendRequest] will
     * do nothing.
     */
    public open fun <T, B> handshake(io: T, newH2ErrorFn: (Any?) -> Any?, newParseInternalErrorFn: () -> Error): Future<io.github.kotlinmania.ramahttpcore.error.Result<Pair<SendRequest<B>, Connection<T, B>>>> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : StreamingBody {
        val opts = this.clone()
        return run {
            trace("client handshake HTTP/2")
            val clientBuilder = newBuilder(this.h2Builder)
            when (val matchVal = this.headersPseudoOrder) {
                null -> {}
                else -> {
                    val order = matchVal
                    clientBuilder.setHeadersPseudoOrder(order)
                }
            }
            when (val matchVal1 = this.earlyFrames) {
                null -> {}
                else -> {
                    val frames = matchVal1
                    clientBuilder.setEarlyFrames(frames)
                }
            }
            val (tx, rx) = channel()
            val h2 = when (val tryResult = handshakeWithBuilder(clientBuilder, io, rx, opts.h2Builder, opts.exec, newH2ErrorFn, newParseInternalErrorFn)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
            Result.Ok(Pair(SendRequest(dispatch = tx.unbound()), Connection(inner = Pair(PhantomData(), h2))))
        }
    }

    public companion object {
        public operator fun invoke(
            exec: Executor,
            h2Builder: Config,
            headersPseudoOrder: PseudoHeaderOrder?,
            earlyFrames: Vec<EarlyFrame, Global>?,
        ): Builder = Builder(
            exec = exec,
            h2Builder = h2Builder,
            headersPseudoOrder = headersPseudoOrder,
            earlyFramesCtorArg = earlyFrames,
        )

        /**
         * Creates a new connection builder.
         */
        public fun new(exec: Executor): Builder = Builder(exec = exec, h2Builder = Config.default(), headersPseudoOrder = null, earlyFrames = null)
    }
}

/**
 * Returns a handshake future over some IO.
 *
 * This is a shortcut for `Builder.new(exec).handshake(io)`.
 * See [`client.conn`](client.conn) for more.
 */
public fun <T, B> handshake(exec: Executor, io: T, newH2ErrorFn: (Any?) -> Any?, newParseInternalErrorFn: () -> Error): io.github.kotlinmania.ramahttpcore.error.Result<Pair<SendRequest<B>, Connection<T, B>>> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : StreamingBody = Builder.new(exec).handshake(io, newH2ErrorFn, newParseInternalErrorFn)

/**
 * Sends a `Request` on the associated connection.
 *
 * Returns a future that if successful, yields the `Response`.
 *
 * `req` must have a `Host` header.
 *
 * Absolute-form `Uri`s are not required. If received, they will be serialized
 * as-is.
 */
public fun <B> SendRequest<B>.sendRequest(req: Request<B>, newCanceledErrorFn: () -> Error): Future<io.github.kotlinmania.ramahttpcore.error.Result<Response<IncomingBody>>> where B : StreamingBody {
    val sent = this.dispatch.send(req)
    return when (sent) { is Result.Ok<*, *> -> {
        val rx = sent.okValue()
        when {
            rx is Result.Ok && rx.okValue() is Result.Ok -> {
                val okValueVal = rx.okValue()
                val resp = okValueVal.okValue()
                Result.Ok(resp)
            }
            rx is Result.Ok && rx.okValue() is Result.Err -> {
                val okValueVal1 = rx.okValue()
                val err = okValueVal1.errValue()
                Result.Err(err)
            }
            // this is definite bug if it happens, but it shouldn't happen!
            rx is Result.Err -> error("dispatch dropped without returning error")
            else -> error("unreachable")
        }
    }; is Result.Err<*, *> -> {
        val req1 = sent.errValue()
        debug("connection was not ready")
        Result.Err(newCanceledErrorFn().with("connection was not ready"))
    } }
}

/**
 * Sends a `Request` on the associated connection.
 *
 * Returns a future that if successful, yields the `Response`.
 *
 * # Error
 *
 * If there was an error before trying to serialize the request to the
 * connection, the message will be returned as part of this error.
 */
public fun <B> SendRequest<B>.trySendRequest(req: Request<B>, newCanceledErrorFn: () -> Error): Future<Result<Response<IncomingBody>, TrySendError<Request<B>>>> where B : StreamingBody {
    val sent = this.dispatch.trySend(req)
    return when (sent) { is Result.Ok<*, *> -> {
        val rx = sent.okValue()
        when {
            rx is Result.Ok && rx.okValue() is Result.Ok -> {
                val okValueVal = rx.okValue()
                val res = okValueVal.okValue()
                Result.Ok(res)
            }
            rx is Result.Ok && rx.okValue() is Result.Err -> {
                val okValueVal1 = rx.okValue()
                val err = okValueVal1.errValue()
                Result.Err(err)
            }
            // this is definite bug if it happens, but it shouldn't happen!
            rx is Result.Err -> error("dispatch dropped without returning error")
            else -> error("unreachable")
        }
    }; is Result.Err<*, *> -> {
        val req1 = sent.errValue()
        debug("connection was not ready")
        val error = newCanceledErrorFn().with("connection was not ready")
        Result.Err(TrySendError(error = error, message = req1))
    } }
}

public fun <T, B> Connection<T, B>.poll(cx: Context): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : StreamingBody {
    return when (when (val tryResult = Ready(Pin.new(this.inner.second).poll(cx))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }) {
        Dispatched.Shutdown -> Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        is Dispatched.Upgrade -> error("http2 cannot upgrade")
    }
}
