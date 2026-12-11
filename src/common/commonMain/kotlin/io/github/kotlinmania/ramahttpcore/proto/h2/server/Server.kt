// port-lint: source proto/h2/server.rs
package io.github.kotlinmania.ramahttpcore.proto.h2.server

import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.ramacore.ExtensionsMut
import io.github.kotlinmania.ramacore.ExtensionsRef
import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramacore.error.BoxError
import io.github.kotlinmania.ramacore.rt.Executor
import io.github.kotlinmania.ramacore.telemetry.traceRootSpan
import io.github.kotlinmania.ramacore.telemetry.tracing.Instrument
import io.github.kotlinmania.ramahttp.StreamingBody
import io.github.kotlinmania.ramahttp.io.Pending
import io.github.kotlinmania.ramahttp.io.Upgraded
import io.github.kotlinmania.ramahttp.io.pending
import io.github.kotlinmania.ramahttp.io.upgrade
import io.github.kotlinmania.ramahttp.opentelemetry.versionAsProtocolVersion
import io.github.kotlinmania.ramahttpcore.common.date.updateAndHeaderValue
import io.github.kotlinmania.ramahttpcore.error.Error
import io.github.kotlinmania.ramahttpcore.h2.server.Builder
import io.github.kotlinmania.ramahttpcore.h2.server.Connection
import io.github.kotlinmania.ramahttpcore.h2.server.Handshake
import io.github.kotlinmania.ramahttpcore.h2.server.SendResponse
import io.github.kotlinmania.ramahttpcore.h2.server.handshake
import io.github.kotlinmania.ramahttpcore.h2.share.RecvStream
import io.github.kotlinmania.ramahttpcore.headers.contentLengthParseAll
import io.github.kotlinmania.ramahttpcore.headers.setContentLengthIfMissing
import io.github.kotlinmania.ramahttpcore.proto.Dispatched
import io.github.kotlinmania.ramahttpcore.proto.h1.io.headersMut
import io.github.kotlinmania.ramahttpcore.proto.h2.PipeToSendStream
import io.github.kotlinmania.ramahttpcore.proto.h2.SendBuf
import io.github.kotlinmania.ramahttpcore.proto.h2.new
import io.github.kotlinmania.ramahttpcore.proto.h2.ping.Ponged
import io.github.kotlinmania.ramahttpcore.proto.h2.ping.Ponger
import io.github.kotlinmania.ramahttpcore.proto.h2.ping.Recorder
import io.github.kotlinmania.ramahttpcore.proto.h2.ping.channel
import io.github.kotlinmania.ramahttpcore.proto.h2.ping.disabled
import io.github.kotlinmania.ramahttpcore.proto.h2.stripConnectionHeaders
import io.github.kotlinmania.ramahttpcore.proto.h2.upgrade.pair
import io.github.kotlinmania.ramahttpcore.service.HttpService
import io.github.kotlinmania.ramahttptypes.Header
import io.github.kotlinmania.ramahttptypes.Method
import io.github.kotlinmania.ramahttptypes.Request
import io.github.kotlinmania.ramahttptypes.Response
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncWrite
import io.github.kotlinmania.ramahttpcore.body.incoming.Incoming as IncomingBody

// Our defaults are chosen for the "majority" case, which usually are not
// resource constrained, and so the spec default of 64kb can be too limiting
// for performance.
//
// At the same time, a server more often has multiple clients connected, and
// so is more likely to use more resources than a client would.
public val DEFAULT_CONN_WINDOW: UInt = 1024u * 1024u

// 1mb
public val DEFAULT_STREAM_WINDOW: UInt = 1024u * 1024u

// 1mb
public val DEFAULT_MAX_FRAME_SIZE: UInt = 1024u * 16u

// 16kb
public val DEFAULT_MAX_SEND_BUF_SIZE: UInt = 1024u * 400u

// 400kb
public val DEFAULT_SETTINGS_MAX_HEADER_LIST_SIZE: UInt = 1024u * 16u

// 16kb
public val DEFAULT_MAX_LOCAL_ERROR_RESET_STREAMS: Int = 1024

public open class Config(
    public var adaptiveWindow: Boolean,
    public var initialConnWindowSize: UInt,
    public var initialStreamWindowSize: UInt,
    public var maxFrameSize: UInt,
    public var enableConnectProtocol: Boolean,
    public var maxConcurrentStreams: UInt?,
    public var maxPendingAcceptResetStreams: Int?,
    public var maxLocalErrorResetStreams: Int?,
    public var keepAliveInterval: Duration?,
    public var keepAliveTimeout: Duration,
    public var maxSendBufferSize: UInt,
    public var maxHeaderListSize: UInt,
    public var dateHeader: Boolean,
) {
    public open fun clone(): Config = Config(adaptiveWindow, initialConnWindowSize, initialStreamWindowSize, maxFrameSize, enableConnectProtocol, maxConcurrentStreams, maxPendingAcceptResetStreams, maxLocalErrorResetStreams, keepAliveInterval, keepAliveTimeout, maxSendBufferSize, maxHeaderListSize, dateHeader)

    override fun toString(): String = "Config(adaptiveWindow=$adaptiveWindow, initialConnWindowSize=$initialConnWindowSize, initialStreamWindowSize=$initialStreamWindowSize, maxFrameSize=$maxFrameSize, enableConnectProtocol=$enableConnectProtocol, maxConcurrentStreams=$maxConcurrentStreams, maxPendingAcceptResetStreams=$maxPendingAcceptResetStreams, maxLocalErrorResetStreams=$maxLocalErrorResetStreams, keepAliveInterval=$keepAliveInterval, keepAliveTimeout=$keepAliveTimeout, maxSendBufferSize=$maxSendBufferSize, maxHeaderListSize=$maxHeaderListSize, dateHeader=$dateHeader)"

    public companion object {
        public fun default(): Config = Config(adaptiveWindow = false, initialConnWindowSize = DEFAULT_CONN_WINDOW, initialStreamWindowSize = DEFAULT_STREAM_WINDOW, maxFrameSize = DEFAULT_MAX_FRAME_SIZE, enableConnectProtocol = false, maxConcurrentStreams = 200u, maxPendingAcceptResetStreams = null, maxLocalErrorResetStreams = DEFAULT_MAX_LOCAL_ERROR_RESET_STREAMS, keepAliveInterval = null, keepAliveTimeout = Duration.fromSecs(20uL), maxSendBufferSize = DEFAULT_MAX_SEND_BUF_SIZE, maxHeaderListSize = DEFAULT_SETTINGS_MAX_HEADER_LIST_SIZE, dateHeader = true)
    }
}

// Note: revisit later to see if we really want this
public sealed class State<T> {
    public class Handshaking<T> internal constructor(public var pingConfig: io.github.kotlinmania.ramahttpcore.proto.h2.ping.Config, hsCtorArg: Handshake<T, SendBuf<Bytes>>) : State<T>() {
        public var hs: Handshake<T, SendBuf<Bytes>> = hsCtorArg
            internal set

        public operator fun component1(): io.github.kotlinmania.ramahttpcore.proto.h2.ping.Config = this.pingConfig

        public operator fun component2(): Handshake<T, SendBuf<Bytes>> = this.hs

        public fun copy(pingConfig: io.github.kotlinmania.ramahttpcore.proto.h2.ping.Config = this.pingConfig, hs: Handshake<T, SendBuf<Bytes>> = this.hs): Handshaking<T> = Handshaking<T>(pingConfig = pingConfig, hsCtorArg = hs)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Handshaking<*>) return false
            if (this.pingConfig != other.pingConfig) return false
            if (this.hs != other.hs) return false
            return true
        }

        override fun hashCode(): Int {
            var result = this.pingConfig.hashCode()
            result = 31 * result + this.hs.hashCode()
            return result
        }

        public companion object {
            public operator fun <T> invoke(
                pingConfig: io.github.kotlinmania.ramahttpcore.proto.h2.ping.Config,
                hs: Handshake<T, SendBuf<Bytes>>,
            ): Handshaking<T> = Handshaking<T>(
                pingConfig = pingConfig,
                hsCtorArg = hs,
            )
        }
    }
    public data class Serving<T>(
        public var value: io.github.kotlinmania.ramahttpcore.proto.h2.server.Serving<T>,
    ) : State<T>()
}

public open class Serving<T> internal constructor(
    public var ping: Pair<Recorder, Ponger>?,
    connCtorArg: Connection<T, SendBuf<Bytes>>,
    public var dateHeader: Boolean,
) {
    public var conn: Connection<T, SendBuf<Bytes>> = connCtorArg
        internal set

    public companion object {
        public operator fun <T> invoke(
            ping: Pair<Recorder, Ponger>?,
            conn: Connection<T, SendBuf<Bytes>>,
            dateHeader: Boolean,
        ): Serving<T> = Serving<T>(
            ping = ping,
            connCtorArg = conn,
            dateHeader = dateHeader,
        )
    }
}

public fun <T, S> Server.Companion.new(io: T, service: S, config: Config, exec: Executor): Server<T, S> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, S : HttpService<IncomingBody> {
    var builder =
        Builder
            .default()
            .withInitialWindowSize(config.initialStreamWindowSize)
            .withInitialConnectionWindowSize(config.initialConnWindowSize)
            .withMaxFrameSize(config.maxFrameSize)
            .withMaxHeaderListSize(config.maxHeaderListSize)
            .maybeWithMaxLocalErrorResetStreams(config.maxLocalErrorResetStreams)
            .withMaxSendBufferSize(config.maxSendBufferSize)
    when (val matchVal = config.maxConcurrentStreams) {
        null -> {}
        else -> {
            val max = matchVal
            builder.setMaxConcurrentStreams(max)
        }
    }
    when (val matchVal1 = config.maxPendingAcceptResetStreams) {
        null -> {}
        else -> {
            val max1 = matchVal1
            builder.setMaxPendingAcceptResetStreams(max1)
        }
    }
    if (config.enableConnectProtocol) {
        builder.setEnableConnectProtocol()
    }
    val handshake = builder.handshake(io)
    val bdp = if (config.adaptiveWindow) (config.initialStreamWindowSize) else null
    val pingConfig = io.github.kotlinmania.ramahttpcore.proto.h2.ping.Config(bdpInitialWindow = bdp, keepAliveInterval = config.keepAliveInterval, keepAliveTimeout = config.keepAliveTimeout, keepAliveWhileIdle = true)
    return Server(exec = exec, state = State.Handshaking(pingConfig = pingConfig, hs = handshake), service = service, dateHeader = config.dateHeader, closePending = false)
}

public fun <T, S> Server<T, S>.gracefulShutdown() where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, S : HttpService<IncomingBody> {
    trace("graceful_shutdown")
    when (val matchVal = this.state) {
        is State.Handshaking -> {
            this.closePending = true
        }
        is State.Serving -> {
            val (srv) = matchVal
            srv.conn.gracefulShutdown()
        }
    }
}

public fun <T, S> Server<T, S>.poll(cx: Context): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Dispatched>> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, S : HttpService<IncomingBody> {
    val me = this
    while (true) {
        val next =
            when (val matchVal = me.state) {
                is State.Handshaking -> {
                    var hs = matchVal.hs
                    val pingConfig = matchVal.pingConfig
                    var conn = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(Pin.new(hs).poll(cx).mapErr({ Error.newH2(it) }))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                    val ping =
                        if (pingConfig.isEnabled()) {
                            val pp = conn.pingPong() ?: return Poll.Ready(Result.Err(Error.newParseInternal().withDisplay("bug: report in rama crate: server: conn.ping_pong not available while ping config is enabled")))
                            channel(pp, pingConfig)
                        } else {
                            null
                        }
                    State.Serving(Serving(ping = ping, conn = conn, dateHeader = me.dateHeader))
                }
                is State.Serving -> {
                    val (srv) = matchVal
                    // gracefulShutdown was called before handshaking finished,
                    if (me.closePending) {
                        srv.conn.gracefulShutdown()
                    }
                    when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(srv.pollServer(cx, me.service, me.exec))) {
                        is Result.Ok<*, *> -> tryResult.okValue()
                        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                    }
                    return Poll.Ready(Result.Ok(Dispatched.Shutdown))
                }
            }
        me.state = next
    }
}

public fun <T, S> Serving<T>.pollServer(cx: Context, service: S, exec: Executor): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, S : HttpService<IncomingBody> {
    while (true) {
        this.pollPing(cx)
        when (val matchVal = io.github.kotlinmania.ramahttpcore.h2.ready(this.conn.pollAccept(cx))) {
            is Result.Ok -> {
                val okValueVal = matchVal.okValue()
                val req = okValueVal.first
                var respond = okValueVal.second
                trace("incoming request")
                val contentLength = contentLengthParseAll(req.headers())
                val ping = (this.ping?.let({ ping -> ping.first.clone() }) ?: disabled())
                // Record the headers received
                ping.recordNonData()
                val isConnect = req.method() == Method.CONNECT
                var (parts, stream) = req.intoParts()
                val (req1, connectParts) =
                    if (!isConnect) {
                        Pair(Request.fromParts(parts, IncomingBody.h2(stream, contentLength.into(), ping)), null)
                    } else {
                        if ((contentLength?.let({ len -> len != 0uL }) == true)) {
                            warn("h2 connect request with non-zero body not supported")
                            respond.sendReset(Reason.INTERNAL_ERROR)
                            return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                        }
                        val (pending, upgrade) = pending()
                        parts.extensions.insert(upgrade)
                        Pair(Request.fromParts(parts, IncomingBody.empty()), ConnectParts(pending = ::pending, ping = ping, recvStream = stream))
                    }
                val serveSpan = traceRootSpan("h2::stream", otel.kind = "server", http, request, method, req1, method, asStr, url, full, req1, uri, url, path, req1, uri, path, url.query = req1.uri().query().unwrapOrDefault(), url, scheme, req1, uri, scheme, map, s, s, asStr, unwrapOrDefault, network.protocol.name = "http", network.protocol.version = versionAsProtocolVersion(req1.version()))
                val fut = H2Stream.new(service.serveHttp(req1), connectParts, respond, this.dateHeader, exec.clone())
                exec.spawnTask(fut.instrument(serveSpan))
            }
            is Result.Err -> {
                val e = matchVal.errValue()
                return Poll.Ready(Result.Err(Error.newH2(e)))
            }
            null -> {
                // no more incoming streams...
                when (val matchVal1 = this.ping) {
                    null -> {}
                    else -> {
                        val ping1 = matchVal1.first
                        when (val tryResult = ping1.ensureNotTimedOut()) {
                            is Result.Ok<*, *> -> tryResult.okValue()
                            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                        }
                    }
                }
                trace("incoming connection complete")
                return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
            }
        }
    }
}

public fun <T> Serving<T>.pollPing(cx: Context) where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut {
    when (val matchVal = this.ping) {
        null -> {}
        else -> {
            val estimator = matchVal.second
            run {
                val matchVal1 = estimator.poll(cx)
                when {
                    matchVal1 is Poll.Ready && matchVal1.value is Ponged.SizeUpdate -> {
                        val (wnd) = matchVal1.value as Ponged.SizeUpdate
                        when (val matchVal2 = this.conn.trySetTargetWindowSize(wnd)) {
                            is Result.Err -> {
                                val err = matchVal2.errValue()
                                val reason = err.reason().unwrapOr(Reason.INTERNAL_ERROR)
                                debug("target window size failed to update: {err}; reason = {reason}")
                                this.conn.abruptShutdown(reason)
                            }
                            else -> {}
                        }
                        when (val matchVal3 = this.conn.trySetInitialWindowSize(wnd)) {
                            is Result.Err -> {
                                val err1 = matchVal3.errValue()
                                err1.reason().unwrapOr(Reason.INTERNAL_ERROR)
                                trace("initial window size failed to update: {err}; reason = {reason}")
                                // this may fail for legit reasons...so we only log it
                            }
                            else -> {}
                        }
                    }
                    matchVal1 is Poll.Ready && matchVal1.value == Ponged.KeepAliveTimedOut -> {
                        debug("keep-alive timed out, closing connection")
                        this.conn.abruptShutdown(Reason.NO_ERROR)
                    }
                    else -> {}
                }
            }
        }
    }
}

public open class ConnectParts(
    public var pending: Pending,
    public var ping: Recorder,
    public var recvStream: RecvStream,
) {
    public companion object
}

public fun <F, B> H2Stream.Companion.new(fut: F, connectParts: ConnectParts?, respond: SendResponse<SendBuf<Data>>, dateHeader: Boolean, exec: Executor): H2Stream<F, B> where B : StreamingBody = H2Stream(reply = respond, state = H2StreamState.Service(fut = fut, connectParts = connectParts), dateHeader = dateHeader, exec = exec)

public fun <F, B> H2Stream<F, B>.poll2(cx: Context, newH2ErrorFn: (Any?) -> Any?, newUserHeaderErrorFn: () -> Error, newUserServiceErrorFn: (Any?) -> Any?): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> where F : Future<Result<Response<B>, BoxError>>, B : StreamingBody {
    val me = this.asMut().project()
    while (true) {
        val next =
            when (val matchVal = me.state.asMut().project()) {
                is H2StreamStateProj.Service -> {
                    val h = matchVal.fut
                    var connectParts = matchVal.connectParts
                    val res =
                        run {
                            val matchVal1 = h.poll(cx)
                            when {
                                matchVal1 is Poll.Ready && matchVal1.value is Result.Ok -> {
                                    val r = matchVal1.value.okValue()
                                    r
                                }
                                matchVal1 == Poll.Pending -> {
                                    // Response is not yet ready, so we want to check if the client has sent a
                                    // RST_STREAM frame which would cancel the current request.
                                    when (val matchVal2 = when (val tryResult = me.reply.pollReset(cx).mapErr({ newH2ErrorFn(it) })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }) {
                                        is Poll.Ready -> {
                                            val (reason) = matchVal2
                                            debug("stream received RST_STREAM: {:?}", reason)
                                            return Poll.Ready(Result.Err(newH2ErrorFn(reason.into())))
                                        }
                                        else -> {}
                                    }
                                    return Poll.Pending
                                }
                                matchVal1 is Poll.Ready && matchVal1.value is Result.Err -> {
                                    val e = matchVal1.value.errValue()
                                    val err = newUserServiceErrorFn(e)
                                    warn("http2 service errored: {}", err)
                                    me.reply.sendReset(err.h2Reason())
                                    return Poll.Ready(Result.Err(err))
                                }
                                else -> error("unreachable")
                            }
                        }
                    val (head, body) = res.intoParts()
                    var res1 = Response.fromParts(head, Unit)
                    stripConnectionHeaders(res1.headersMut(), false)
                    // set Date header if it isn't already set if instructed
                    if (me.dateHeader) {
                        res1.headersMut().entry(Header.DATE).orInsertWith(::updateAndHeaderValue)
                    }
                    run {
                        val matchVal3 = connectParts.take()
                        if (matchVal3 != null) {
                            val connectParts1 = matchVal3
                            if (res1.status().isSuccess()) {
                                if ((contentLengthParseAll(res1.headers())?.let({ len -> len != 0uL }) == true)) {
                                    warn("h2 successful response to CONNECT request with body not supported")
                                    me.reply.sendReset(Reason.INTERNAL_ERROR)
                                    return Poll.Ready(Result.Err(newUserHeaderErrorFn()))
                                }
                                if (res1.headersMut().remove(Header.CONTENT_LENGTH) != null) {
                                    warn("successful response to CONNECT request disallows content-length header")
                                }
                                val extensions = res1.extensions().clone()
                                val sendStream = run {
                                    val matchVal4 = me.reply.sendResponse(res1, false)
                                    when (matchVal4) { is Result.Ok<*, *> -> {
                                        val tx = matchVal4.okValue()
                                        tx
                                    }; is Result.Err<*, *> -> {
                                        val e1 = matchVal4.errValue()
                                        debug("send response error: {:?}", e1)
                                        me.reply.sendReset(Reason.INTERNAL_ERROR)
                                        return Poll.Ready(Result.Err(newH2ErrorFn(e1)))
                                    } }
                                }
                                val (h2Up, upTask) = pair(sendStream, connectParts1.recvStream, connectParts1.ping, extensions)
                                connectParts1.pending.fulfill(Upgraded.new(h2Up, Bytes.new()))
                                this.exec.spawnTask(upTask)
                                return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                            } else {}
                        } else {}
                    }
                    if (!body.isEndStream()) {
                        // automatically set Content-Length from body...
                        when (val matchVal5 = body.sizeHint().exact()) {
                            null -> {}
                            else -> {
                                val len = matchVal5
                                setContentLengthIfMissing(res1.headersMut(), len)
                            }
                        }
                        val bodyTx = run {
                            val matchVal6 = me.reply.sendResponse(res1, false)
                            when (matchVal6) { is Result.Ok<*, *> -> {
                                val tx1 = matchVal6.okValue()
                                tx1
                            }; is Result.Err<*, *> -> {
                                val e2 = matchVal6.errValue()
                                debug("send response error: {:?}", e2)
                                me.reply.sendReset(Reason.INTERNAL_ERROR)
                                return Poll.Ready(Result.Err(newH2ErrorFn(e2)))
                            } }
                        }
                        H2StreamState.Body(pipe = PipeToSendStream.new(body, bodyTx))
                    } else {
                        run {
                            val matchVal7 = me.reply.sendResponse(res1, true)
                            when (matchVal7) { is Result.Ok<*, *> -> {
                                val tx2 = matchVal7.okValue()
                                tx2
                            }; is Result.Err<*, *> -> {
                                val e3 = matchVal7.errValue()
                                debug("send response error: {:?}", e3)
                                me.reply.sendReset(Reason.INTERNAL_ERROR)
                                return Poll.Ready(Result.Err(newH2ErrorFn(e3)))
                            } }
                        }
                        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                    }
                }
                is H2StreamStateProj.Body -> {
                    val pipe = matchVal.pipe
                    return pipe.poll(cx)
                }
            }
        me.state.set(next)
    }
}

public fun <F, B> H2Stream<F, B>.poll(cx: Context, newH2ErrorFn: (Any?) -> Any?, newUserHeaderErrorFn: () -> Error, newUserServiceErrorFn: (Any?) -> Any?): Poll<Unit> where F : Future<Result<Response<B>, BoxError>>, B : StreamingBody =
    this.poll2(cx, newH2ErrorFn, newUserHeaderErrorFn, newUserServiceErrorFn).map({ res ->
        if (res is Result.Err) {
            val e = res.errValue()
            debug("stream error: {:?}", e)
        }
    })
