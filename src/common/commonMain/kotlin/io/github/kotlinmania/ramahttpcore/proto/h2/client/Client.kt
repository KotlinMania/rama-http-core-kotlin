// port-lint: source proto/h2/client.rs
package io.github.kotlinmania.ramahttpcore.proto.h2.client

import io.github.kotlinmania.futureschannel.mpsc
import io.github.kotlinmania.futureschannel.mpsc.Receiver
import io.github.kotlinmania.futureschannel.mpsc.Sender
import io.github.kotlinmania.futureschannel.mpsc.channel
import io.github.kotlinmania.futureschannel.oneshot
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.ramacore.ExtensionsMut
import io.github.kotlinmania.ramacore.ExtensionsRef
import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramacore.combinators.Either
import io.github.kotlinmania.ramacore.error.BoxError
import io.github.kotlinmania.ramacore.futures.future.FusedFuture
import io.github.kotlinmania.ramacore.futures.stream.FusedStream
import io.github.kotlinmania.ramacore.rt.Executor
import io.github.kotlinmania.ramacore.stream.Stream
import io.github.kotlinmania.ramacore.telemetry.traceRootSpan
import io.github.kotlinmania.ramacore.telemetry.tracing.Instrument
import io.github.kotlinmania.ramahttp.StreamingBody
import io.github.kotlinmania.ramahttp.io.Upgraded
import io.github.kotlinmania.ramahttp.io.pending
import io.github.kotlinmania.ramahttp.io.upgrade
import io.github.kotlinmania.ramahttpcore.body.incoming.Incoming
import io.github.kotlinmania.ramahttpcore.client.dispatch.Callback
import io.github.kotlinmania.ramahttpcore.client.dispatch.SendWhen
import io.github.kotlinmania.ramahttpcore.client.dispatch.TrySendError
import io.github.kotlinmania.ramahttpcore.h2.client.Builder
import io.github.kotlinmania.ramahttpcore.h2.client.Connection
import io.github.kotlinmania.ramahttpcore.h2.client.ResponseFuture
import io.github.kotlinmania.ramahttpcore.h2.client.SendRequest
import io.github.kotlinmania.ramahttpcore.h2.error.Error
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.send.Send
import io.github.kotlinmania.ramahttpcore.h2.share.SendStream
import io.github.kotlinmania.ramahttpcore.headers.contentLengthParseAll
import io.github.kotlinmania.ramahttpcore.headers.methodHasDefinedPayloadSemantics
import io.github.kotlinmania.ramahttpcore.headers.setContentLengthIfMissing
import io.github.kotlinmania.ramahttpcore.proto.Dispatched
import io.github.kotlinmania.ramahttpcore.proto.h1.conn.Conn
import io.github.kotlinmania.ramahttpcore.proto.h1.io.headersMut
import io.github.kotlinmania.ramahttpcore.proto.h2.PipeToSendStream
import io.github.kotlinmania.ramahttpcore.proto.h2.SendBuf
import io.github.kotlinmania.ramahttpcore.proto.h2.new
import io.github.kotlinmania.ramahttpcore.proto.h2.ping.Ponged
import io.github.kotlinmania.ramahttpcore.proto.h2.ping.Ponger
import io.github.kotlinmania.ramahttpcore.proto.h2.ping.Recorder
import io.github.kotlinmania.ramahttpcore.proto.h2.ping.disabled
import io.github.kotlinmania.ramahttpcore.proto.h2.stripConnectionHeaders
import io.github.kotlinmania.ramahttpcore.proto.h2.upgrade.pair
import io.github.kotlinmania.ramahttptypes.Method
import io.github.kotlinmania.ramahttptypes.Request
import io.github.kotlinmania.ramahttptypes.Response
import io.github.kotlinmania.ramahttptypes.StatusCode
import io.github.kotlinmania.ramahttptypes.Version
import io.github.kotlinmania.ramahttptypes.opentelemetry.versionAsProtocolVersion
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.SettingOrder
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.convert.Infallible
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.option.Option
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncWrite
import io.github.kotlinmania.ramahttpcore.body.incoming.Incoming as IncomingBody

public typealias ClientRx<B> = io.github.kotlinmania.ramahttpcore.client.dispatch.Receiver<Request<B>, Response<IncomingBody>>

// An mpsc channel is used to help notify the `Connection` task when *all*
// other handles to it have been dropped, so that it can shutdown.
public typealias ConnDropRef = Sender<Infallible>

// A oneshot channel watches the `Connection` task, and when it completes,
// the "dispatch" task will be notified and can shutdown sooner.
public typealias ConnEof = io.github.kotlinmania.futureschannel.oneshot.Receiver<Infallible>

// Our defaults are chosen for the "majority" case, which usually are not
// resource constrained, and so the spec default of 64kb can be too limiting
// for performance.
public val DEFAULT_CONN_WINDOW: UInt = 1024u * 1024u * 5u

// 5mb
public val DEFAULT_STREAM_WINDOW: UInt = 1024u * 1024u * 2u

// 2mb
public val DEFAULT_MAX_FRAME_SIZE: UInt = 1024u * 16u

// 16kb
public val DEFAULT_MAX_SEND_BUF_SIZE: UInt = 1024u * 1024u

// 1mb
public val DEFAULT_MAX_HEADER_LIST_SIZE: UInt = 1024u * 16u

// 16kb
// The maximum number of concurrent streams that the client is allowed to open
// before it receives the initial SETTINGS frame from the server.
// This default value is derived from what the HTTP/2 spec recommends as the
// minimum value that endpoints advertise to their peers. It means that using
// this value will minimize the chance of the failure where the local endpoint
// attempts to open too many streams and gets rejected by the remote peer with
// the `REFUSED_STREAM` error.
public val DEFAULT_INITIAL_MAX_SEND_STREAMS: Int = 100

public open class Config(
    public var adaptiveWindow: Boolean,
    public var initialConnWindowSize: UInt,
    public var initialStreamWindowSize: UInt,
    // alias for initialWindowSize
    public var initialMaxSendStreams: Int,
    public var maxFrameSize: UInt?,
    public var maxHeaderListSize: UInt,
    public var keepAliveInterval: Duration?,
    public var keepAliveTimeout: Duration,
    public var keepAliveWhileIdle: Boolean,
    public var maxConcurrentResetStreams: Int?,
    public var maxSendBufferSize: UInt,
    public var maxPendingAcceptResetStreams: Int?,
    public var headerTableSize: UInt?,
    public var maxConcurrentStreams: UInt?,
    public var enablePush: Boolean,
    public var enableConnectProtocol: UInt?,
    public var noRfc7540Priorities: UInt?,
    public var settingOrder: SettingOrder?,
) {
    public open fun clone(): Config = Config(adaptiveWindow, initialConnWindowSize, initialStreamWindowSize, initialMaxSendStreams, maxFrameSize, maxHeaderListSize, keepAliveInterval, keepAliveTimeout, keepAliveWhileIdle, maxConcurrentResetStreams, maxSendBufferSize, maxPendingAcceptResetStreams, headerTableSize, maxConcurrentStreams, enablePush, enableConnectProtocol, noRfc7540Priorities, settingOrder)

    override fun toString(): String = "Config(adaptiveWindow=$adaptiveWindow, initialConnWindowSize=$initialConnWindowSize, initialStreamWindowSize=$initialStreamWindowSize, initialMaxSendStreams=$initialMaxSendStreams, maxFrameSize=$maxFrameSize, maxHeaderListSize=$maxHeaderListSize, keepAliveInterval=$keepAliveInterval, keepAliveTimeout=$keepAliveTimeout, keepAliveWhileIdle=$keepAliveWhileIdle, maxConcurrentResetStreams=$maxConcurrentResetStreams, maxSendBufferSize=$maxSendBufferSize, maxPendingAcceptResetStreams=$maxPendingAcceptResetStreams, headerTableSize=$headerTableSize, maxConcurrentStreams=$maxConcurrentStreams, enablePush=$enablePush, enableConnectProtocol=$enableConnectProtocol, noRfc7540Priorities=$noRfc7540Priorities, settingOrder=$settingOrder)"

    public companion object {
        public fun default(): Config = Config(adaptiveWindow = false, initialConnWindowSize = DEFAULT_CONN_WINDOW, initialStreamWindowSize = DEFAULT_STREAM_WINDOW, initialMaxSendStreams = DEFAULT_INITIAL_MAX_SEND_STREAMS, maxFrameSize = DEFAULT_MAX_FRAME_SIZE, maxHeaderListSize = DEFAULT_MAX_HEADER_LIST_SIZE, keepAliveInterval = null, keepAliveTimeout = Duration.fromSecs(20uL), keepAliveWhileIdle = false, maxConcurrentResetStreams = null, maxSendBufferSize = DEFAULT_MAX_SEND_BUF_SIZE, maxPendingAcceptResetStreams = null, headerTableSize = null, maxConcurrentStreams = null, enablePush = false, enableConnectProtocol = null, noRfc7540Priorities = null, settingOrder = null)
    }
}

public fun newBuilder(config: Config): Builder {
    var builder =
        Builder
            .default()
            .withInitialMaxSendStreams(config.initialMaxSendStreams)
            .withInitialWindowSize(config.initialStreamWindowSize)
            .withInitialConnectionWindowSize(config.initialConnWindowSize)
            .withMaxHeaderListSize(config.maxHeaderListSize)
            .withMaxSendBufferSize(config.maxSendBufferSize)
            .withEnablePush(config.enablePush)
    when (val matchVal = config.maxFrameSize) {
        null -> {}
        else -> {
            val max = matchVal
            builder.setMaxFrameSize(max)
        }
    }
    when (val matchVal1 = config.maxConcurrentResetStreams) {
        null -> {}
        else -> {
            val max1 = matchVal1
            builder.setMaxConcurrentResetStreams(max1)
        }
    }
    when (val matchVal2 = config.maxPendingAcceptResetStreams) {
        null -> {}
        else -> {
            val max2 = matchVal2
            builder.setMaxPendingAcceptResetStreams(max2)
        }
    }
    when (val matchVal3 = config.headerTableSize) {
        null -> {}
        else -> {
            val size = matchVal3
            builder.setHeaderTableSize(size)
        }
    }
    when (val matchVal4 = config.maxConcurrentStreams) {
        null -> {}
        else -> {
            val max3 = matchVal4
            builder.setMaxConcurrentStreams(max3)
        }
    }
    when (val matchVal5 = config.enableConnectProtocol) {
        null -> {}
        else -> {
            val connectProtocol = matchVal5
            builder.setEnableConnectProtocol(connectProtocol)
        }
    }
    when (val matchVal6 = config.noRfc7540Priorities) {
        null -> {}
        else -> {
            val noRfc7540Priorities = matchVal6
            builder.setNoRfc7540Priorities(noRfc7540Priorities)
        }
    }
    when (val matchVal7 = config.settingOrder) {
        null -> {}
        else -> {
            val settingOrder = matchVal7
            builder.setSettingOrder(settingOrder)
        }
    }
    return builder
}

internal fun newPingConfig(config: Config): io.github.kotlinmania.ramahttpcore.proto.h2.ping.Config =
    io.github.kotlinmania.ramahttpcore.proto.h2.ping.Config(bdpInitialWindow = if (config.adaptiveWindow) {
        config.initialStreamWindowSize
    } else {
        null
    }, keepAliveInterval = config.keepAliveInterval, keepAliveTimeout = config.keepAliveTimeout, keepAliveWhileIdle = config.keepAliveWhileIdle)

public fun <T, B> handshake(io: T, reqRx: ClientRx<B>, config: Config, exec: Executor, newH2ErrorFn: (Any?) -> Any?, newParseInternalErrorFn: () -> Error): io.github.kotlinmania.ramahttpcore.error.Result<ClientTask<B, T>> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : StreamingBody = handshakeWithBuilder(newBuilder(config), io, reqRx, config, exec, newH2ErrorFn, newParseInternalErrorFn)

public fun <T, B> handshakeWithBuilder(builder: Builder, io: T, reqRx: ClientRx<B>, config: Config, exec: Executor, newH2ErrorFn: (Any?) -> Any?, newParseInternalErrorFn: () -> Error): io.github.kotlinmania.ramahttpcore.error.Result<ClientTask<B, T>> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : StreamingBody {
    var (h2Tx, conn) = when (val tryResult = builder.handshake<SendBuf<Data>>(io).mapErr({ newH2ErrorFn(it) })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<ClientTask<B, T>, Error>(tryResult.errValue()) }
    // An mpsc channel is used entirely to detect when the
    // `Client` has been dropped. This is to get around a bug
    // in h2 where dropping all SendRequests won't notify a
    // parked Connection.
    val (connDropRef, connDropRx) = channel(1)
    val (cancelTx, connEof) = io.github.kotlinmania.futureschannel.oneshot.channel()
    val pingConfig = newPingConfig(config)
    val (conn2, ping) =
        if (pingConfig.isEnabled()) {
            val pp = conn.pingPong() ?: return Result.Err<ClientTask<B, T>, Error>(newParseInternalErrorFn().withDisplay("bug: report in rama crate: client: conn.ping_pong not available while ping config is enabled"))
            val (recorder, ponger) = io.github.kotlinmania.ramahttpcore.proto.h2.ping.channel(pp, pingConfig)
            val conn1 = Conn.new(ponger, conn)
            Pair(Either.A(conn1), recorder)
        } else {
            Pair(Either.B(conn), disabled())
        }
    val conn3: ConnMapErr<T, B> = ConnMapErr(conn = conn2, isTerminated = false)
    val taskSpan = traceRootSpan("h2::task", otel.kind = "client", network.protocol.name = "http", network.protocol.version = versionAsProtocolVersion(Version.HTTP_2))
    exec.spawnTask(H2ClientFuture.Task(task = ConnTask.new(conn3, connDropRx, cancelTx)).instrument(taskSpan))
    return Result.Ok<ClientTask<B, T>, Error>(ClientTask<B, T>(ping = ping, connDropRef = connDropRef, connEof = connEof, executor = exec, h2Tx = h2Tx, reqRx = reqRx, futCtx = null, marker = PhantomData()))
}

public fun <T, B> Conn.Companion.new(ponger: Ponger, conn: Connection<T, SendBuf<Data>>): Conn<T, B> where B : StreamingBody, T : AsyncRead, T : AsyncWrite = Conn(ponger = ponger, conn = conn)

public fun <T, B> Conn<T, B>.poll(cx: Context): Poll<Result<Unit, Error>> where B : StreamingBody, T : AsyncRead, T : AsyncWrite, T : ExtensionsMut {
    val thisRef = this.project()
    run {
        val matchVal = thisRef.ponger.poll(cx)
        when {
            matchVal is Poll.Ready && matchVal.value is Ponged.SizeUpdate -> {
                val (wnd) = matchVal.value as Ponged.SizeUpdate
                when (val tryResult = thisRef.conn.trySetTargetWindowSize(wnd)) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                }
                when (val tryResult = thisRef.conn.trySetInitialWindowSize(wnd)) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                }
            }
            matchVal is Poll.Ready && matchVal.value == Ponged.KeepAliveTimedOut -> {
                debug("connection keep-alive timed out")
                return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
            }
            else -> {}
        }
    }
    return Pin.new(thisRef.conn).poll(cx)
}

public fun <T, B> ConnMapErr<T, B>.poll(cx: Context): Poll<Result<Unit, Unit>> where B : StreamingBody, T : AsyncRead, T : AsyncWrite, T : ExtensionsMut {
    val thisRef = this.project()
    if (thisRef.isTerminated) {
        return Poll.Pending
    }
    val polled = thisRef.conn.poll(cx)
    if (polled.isReady()) {
        thisRef.isTerminated = true
    }
    return polled.mapErr({ e ->
        debug("connection error: {_e:?}")
    })
}

public fun <T, B> ConnMapErr<T, B>.isTerminated(): Boolean where B : StreamingBody, T : AsyncRead, T : AsyncWrite, T : ExtensionsMut = this.isTerminated

public fun <T, B> ConnTask.Companion.new(conn: ConnMapErr<T, B>, dropRx: Receiver<Infallible>, cancelTx: io.github.kotlinmania.futureschannel.oneshot.Sender<Infallible>): ConnTask<T, B> where B : StreamingBody, T : AsyncRead, T : AsyncWrite = ConnTask(dropRx = dropRx, cancelTx = cancelTx, conn = conn)

public fun <T, B> ConnTask<T, B>.poll(cx: Context): Poll<Unit> where B : StreamingBody, T : AsyncRead, T : AsyncWrite, T : ExtensionsMut {
    val thisRef = this.project()
    if (!thisRef.conn.isTerminated() && Pin.new(thisRef.conn).poll(cx).isReady()) {
        // ok or err, the `conn` has finished.
        return Poll.Ready(Unit)
    }
    if (!thisRef.dropRx.isTerminated() && Pin.new(thisRef.dropRx).pollNext(cx).isReady()) {
        // mpsc has been dropped, hopefully polling
        // the connection some more should start shutdown
        // and then close.
        trace("send_request dropped, starting conn shutdown")
        when (val matchVal = thisRef.cancelTx.take()) {
            null -> {
                warn("h2 client: ConnTask Future polled twice: cancel_tx was already None")
            }
            else -> {
                val cancelTx = matchVal
                drop(cancelTx)
            }
        }
    }
    return Poll.Pending
}

public fun <B, T> H2ClientFuture<B, T>.poll(cx: Context): Poll<Unit> where B : StreamingBody, T : AsyncRead, T : AsyncWrite, T : ExtensionsMut {
    val thisRef = this.project()
    return when (thisRef) {
        is H2ClientFutureProject.Pipe -> {
            val pipe = thisRef.pipe
            pipe.poll(cx)
        }
        is H2ClientFutureProject.Send -> {
            val sendWhen = thisRef.sendWhen
            sendWhen.poll(cx)
        }
        is H2ClientFutureProject.Task -> {
            val task = thisRef.task
            task.poll(cx)
        }
    }
}

public open class FutCtx<B> internal constructor(
    public var isConnect: Boolean,
    public var eos: Boolean,
    public var fut: ResponseFuture,
    bodyTxCtorArg: SendStream<SendBuf<Data>>,
    public var body: B,
    cbCtorArg: Callback<Request<B>, Response<IncomingBody>>,
) where B : StreamingBody {
    public var bodyTx: SendStream<SendBuf<Data>> = bodyTxCtorArg
        internal set

    public var cb: Callback<Request<B>, Response<IncomingBody>> = cbCtorArg
        internal set

    public companion object {
        public operator fun <B> invoke(
            isConnect: Boolean,
            eos: Boolean,
            fut: ResponseFuture,
            bodyTx: SendStream<SendBuf<Data>>,
            body: B,
            cb: Callback<Request<B>, Response<IncomingBody>>,
        ): FutCtx<B> where B : StreamingBody = FutCtx<B>(
            isConnect = isConnect,
            eos = eos,
            fut = fut,
            bodyTxCtorArg = bodyTx,
            body = body,
            cbCtorArg = cb,
        )
    }
}

public open class ClientTask<B, T> internal constructor(
    public var ping: Recorder,
    connDropRefCtorArg: ConnDropRef,
    connEofCtorArg: ConnEof,
    public var executor: Executor,
    h2TxCtorArg: SendRequest<SendBuf<Data>>,
    reqRxCtorArg: ClientRx<B>,
    futCtxCtorArg: FutCtx<B>?,
    markerCtorArg: PhantomData<T>,
) where B : StreamingBody, T : AsyncRead, T : AsyncWrite {
    public var connDropRef: ConnDropRef = connDropRefCtorArg
        internal set

    public var connEof: ConnEof = connEofCtorArg
        internal set

    public var h2Tx: SendRequest<SendBuf<Data>> = h2TxCtorArg
        internal set

    public var reqRx: ClientRx<B> = reqRxCtorArg
        internal set

    public var futCtx: FutCtx<B>? = futCtxCtorArg
        internal set

    public var marker: PhantomData<T> = markerCtorArg
        internal set

    public open fun isExtendedConnectProtocolEnabled(): Boolean = this.h2Tx.isExtendedConnectProtocolEnabled()

    public companion object {
        public operator fun <B, T> invoke(
            ping: Recorder,
            connDropRef: ConnDropRef,
            connEof: ConnEof,
            executor: Executor,
            h2Tx: SendRequest<SendBuf<Data>>,
            reqRx: ClientRx<B>,
            futCtx: FutCtx<B>?,
            marker: PhantomData<T>,
        ): ClientTask<B, T> where B : StreamingBody, T : AsyncRead, T : AsyncWrite = ClientTask<B, T>(
            ping = ping,
            connDropRefCtorArg = connDropRef,
            connEofCtorArg = connEof,
            executor = executor,
            h2TxCtorArg = h2Tx,
            reqRxCtorArg = reqRx,
            futCtxCtorArg = futCtx,
            markerCtorArg = marker,
        )
    }
}

public fun <B> PipeMap<B>.poll(cx: Context): Poll<Unit> where B : StreamingBody {
    val thisRef = this.project()
    when (val matchVal = Pin.new(thisRef.pipe).poll(cx)) {
        is Poll.Ready -> {
            val (result) = matchVal
            if (result is Result.Err) {
                result.errValue()
                debug("client request body error: {_e:?}")
            }
            when (val matchVal1 = thisRef.connDropRef.take()) {
                null -> {
                    warn("h2 client: ConnTask PipeMap polled twice: conn_drop_ref was already None")
                }
                else -> {
                    val connDropRef = matchVal1
                    drop(connDropRef)
                }
            }
            when (val matchVal2 = thisRef.ping.take()) {
                null -> {
                    warn("h2 client: ConnTask PipeMap polled twice: ping was already None")
                }
                else -> {
                    val ping = matchVal2
                    drop(ping)
                }
            }
            return Poll.Ready(Unit)
        }
        Poll.Pending -> Unit
    }
    return Poll.Pending
}

public fun <B, T> ClientTask<B, T>.pollPipe(f: FutCtx<B>, cx: Context) where B : StreamingBody, T : AsyncRead, T : AsyncWrite, T : ExtensionsMut {
    val ping = this.ping.clone()
    val sendStream =
        if (!f.isConnect) {
            if (!f.eos) {
                var pipe = PipeToSendStream.new(f.body, f.bodyTx)
                // eagerly see if the body pipe is ready and
                // can thus skip allocating in the executor
                when (Pin.new(pipe).poll(cx)) {
                    is Poll.Ready -> Unit
                    Poll.Pending -> {
                        val connDropRef = this.connDropRef.clone()
                        // keep the ping recorder's knowledge of an
                        // "open stream" alive while this body is
                        // still sending...
                        val ping1 = ping.clone()
                        val pipe1 = PipeMap(pipe = pipe, connDropRef = connDropRef, ping = ping1)
                        val pipeSpan = traceRootSpan("h2::pipe", otel.kind = "client", network.protocol.name = "http", network.protocol.version = versionAsProtocolVersion(Version.HTTP_2))
                        // Clear send task
                        val fut = H2ClientFuture.Pipe(pipe = pipe1)
                        this.executor.spawnTask(fut.instrument(pipeSpan))
                    }
                }
            }
            null
        } else {
            f.bodyTx
        }
    val sendSpan = traceRootSpan("h2::send", otel.kind = "client", network.protocol.name = "http", network.protocol.version = versionAsProtocolVersion(Version.HTTP_2))
    val fut1 = H2ClientFuture.Send(sendWhen = SendWhen(whenBranch = ResponseFutMap(fut = f.fut, ping = ping, sendStream = Option.Some<SendStream<SendBuf<Data>>?>(sendStream), exec = this.executor.clone()), callBack = f.cb))
    this.executor.spawnTask(fut1.instrument(sendSpan))
}

public fun <B> ResponseFutMap<B>.poll(cx: Context, newH2ErrorFn: (Any?) -> Any?, newParseInternalErrorFn: () -> Error): Poll<Result<Response<Incoming>, Pair<io.github.kotlinmania.ramahttpcore.error.Error, Request<B>?>>> where B : StreamingBody {
    val thisRef = this.asMut().project()
    val result = io.github.kotlinmania.ramahttpcore.h2.ready(thisRef.fut.poll(cx))
    val (ping, sendStream) = thisRef.ping.take()?.let({ ping -> thisRef.sendStream.take()?.let({ stream -> Pair(ping, stream) }) }) ?: return Poll.Ready(Result.Err(Pair(newParseInternalErrorFn().withDisplay("ResponseFutMap polled twice (bug: polled after ready)"), null)))
    return when (result) { is Result.Ok<*, *> -> {
        val res = result.okValue()
        // record that we got the response headers
        ping.recordNonData()
        val contentLength = contentLengthParseAll(res.headers())
        run {
            val matchVal = Pair(sendStream, res.status())
            if (matchVal.first != null && matchVal.second == StatusCode.OK) {
                val sendStream1 = matchVal.first!!
                if ((contentLength?.let({ len -> len != 0uL }) == true)) {
                    warn("h2 connect response with non-zero body not supported")
                    sendStream1.sendReset(Reason.INTERNAL_ERROR)
                    return Poll.Ready(Result.Err(Pair(newH2ErrorFn(Reason.INTERNAL_ERROR.into()), null)))
                }
                val (parts, recvStream) = res.intoParts()
                val res2 = Response.fromParts(parts, IncomingBody.empty())
                val (pending, onUpgrade) = pending()
                val (h2Up, upTask) = pair(sendStream1, recvStream, ping, res2.extensions().clone())
                this.exec.spawnTask(upTask)
                val upgraded = Upgraded.new(h2Up, Bytes.new())
                pending.fulfill(upgraded)
                res2.extensionsMut().insert(onUpgrade)
                Poll.Ready(Result.Ok(res2))
            } else {
                val res1 =
                    res.map({ stream ->
                        val ping1 = ping.forStream(stream)
                        IncomingBody.h2(stream, contentLength.into(), ping1)
                    })
                Poll.Ready(Result.Ok(res1))
            }
        }
    }; is Result.Err<*, *> -> {
        val err = result.errValue()
        when (val tryResult = ping.ensureNotTimedOut().mapErr({ e -> Pair(e, null) })) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
        }
        debug("client response error: {err:?}")
        Poll.Ready(Result.Err(Pair(newH2ErrorFn(err), null)))
    } }
}

public fun <B, T> ClientTask<B, T>.poll(cx: Context, newH2ErrorFn: (Any?) -> Any?): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Dispatched>> where B : StreamingBody, T : AsyncRead, T : AsyncWrite, T : ExtensionsMut {
    while (true) {
        run {
            val matchVal = io.github.kotlinmania.ramahttpcore.h2.ready(this.h2Tx.pollReady(cx))
            when (matchVal) { is Result.Ok<*, *> -> {
                Unit
            }; is Result.Err<*, *> -> {
                val err = matchVal.errValue()
                when (val tryResult = this.ping.ensureNotTimedOut()) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                }
                return if (err.reason() == Reason.NO_ERROR) {
                    trace("connection gracefully shutdown")
                    Poll.Ready(Result.Ok(Dispatched.Shutdown))
                } else {
                    Poll.Ready(Result.Err(newH2ErrorFn(err)))
                }
            } }
        }
        // If we were waiting on pending open
        // continue where we left off.
        when (val matchVal1 = this.futCtx.also { this.futCtx = null }) {
            null -> {}
            else -> {
                val f = matchVal1
                this.pollPipe(f, cx)
                continue
            }
        }
        run {
            val matchVal2 = this.reqRx.pollRecv(cx)
            when {
                matchVal2 is Poll.Ready && matchVal2.value != null -> {
                    val req = matchVal2.value!!.first
                    val cb = matchVal2.value!!.second
                    // check that future hasn't been canceled already
                    if (cb.isCanceled()) {
                        trace("request callback is canceled")
                        continue
                    }
                    val (head, body) = req.intoParts()
                    var req1 = Request.fromParts(head, Unit)
                    stripConnectionHeaders(req1.headersMut(), true)
                    run {
                        val matchVal3 = body.sizeHint().exact()
                        if (matchVal3 != null) {
                            val len = matchVal3
                            if (len != 0 || methodHasDefinedPayloadSemantics(req1.method())) {
                                setContentLengthIfMissing(req1.headersMut(), len)
                            } else {}
                        } else {}
                    }
                    val isConnect = req1.method() == Method.CONNECT
                    val eos = body.isEndStream()
                    if (isConnect && (contentLengthParseAll(req1.headers())?.let({ len1 -> len1 != 0uL }) == true)) {
                        warn("h2 connect request with non-zero body not supported")
                        cb.send(Result.Err(TrySendError(error = newH2ErrorFn(Reason.INTERNAL_ERROR.into()), message = null)))
                        continue
                    }
                    val (fut, bodyTx) =
                        run {
                            val matchVal4 = this.h2Tx.sendRequest(req1, !isConnect && eos)
                            when (matchVal4) { is Result.Ok<*, *> -> {
                                val ok = matchVal4.okValue()
                                ok
                            }; is Result.Err<*, *> -> {
                                val err1 = matchVal4.errValue()
                                debug("client send request error: {}", err1)
                                cb.send(Result.Err(TrySendError(error = newH2ErrorFn(err1), message = null)))
                                continue
                            } }
                        }
                    val f1 = FutCtx(isConnect = isConnect, eos = eos, fut = fut, bodyTx = bodyTx, body = body, cb = ::cb)
                    // Check pollReady() again.
                    // If the call to sendRequest() resulted in the new stream being pending open
                    // we have to wait for the open to complete before accepting new requests.
                    run {
                        val matchVal5 = this.h2Tx.pollReady(cx)
                        when {
                            matchVal5 == Poll.Pending -> {
                                // Save Context
                                this.futCtx = f1
                                return Poll.Pending
                            }
                            matchVal5 is Poll.Ready && matchVal5.value is Result.Ok -> Unit
                            matchVal5 is Poll.Ready && matchVal5.value is Result.Err -> {
                                val err2 = matchVal5.value.errValue()
                                f1.cb.send(Result.Err<U, TrySendError<T>>(TrySendError(error = newH2ErrorFn(err2), message = null)))
                                continue
                            }
                            else -> error("unreachable")
                        }
                    }
                    this.pollPipe(f1, cx)
                }
                matchVal2 is Poll.Ready && matchVal2.value == null -> {
                    trace("dispatch::Sender dropped")
                    return Poll.Ready(Result.Ok(Dispatched.Shutdown))
                }
                else -> run {
                    val matchVal6 = io.github.kotlinmania.ramahttpcore.h2.ready(Pin.new(this.connEof).poll(cx))
                    when (matchVal6) { is Result.Ok<*, *> -> {
                        val never = matchVal6.okValue()
                        error("unreachable")
                    }; is Result.Err<*, *> -> {
                        val connIsEof = matchVal6.errValue()
                        trace("connection task is closed, closing dispatch task")
                        return Poll.Ready(Result.Ok(Dispatched.Shutdown))
                    } }
                }
            }
        }
    }
}
