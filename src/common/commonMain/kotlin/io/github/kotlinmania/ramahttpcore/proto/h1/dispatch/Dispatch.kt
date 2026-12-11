// port-lint: source proto/h1/dispatch.rs
package io.github.kotlinmania.ramahttpcore.proto.h1.dispatch

import io.github.kotlinmania.ramacore.ExtensionsMut
import io.github.kotlinmania.ramacore.bytes.Buf
import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramacore.error.BoxError
import io.github.kotlinmania.ramahttp.StreamingBody
import io.github.kotlinmania.ramahttpcore.body.incoming.Sender
import io.github.kotlinmania.ramahttpcore.body.length.DecodedLength
import io.github.kotlinmania.ramahttpcore.client.dispatch.Receiver
import io.github.kotlinmania.ramahttpcore.client.dispatch.TrySendError
import io.github.kotlinmania.ramahttpcore.common.task.yieldNow
import io.github.kotlinmania.ramahttpcore.error.Error
import io.github.kotlinmania.ramahttpcore.proto.BodyLength
import io.github.kotlinmania.ramahttpcore.proto.Dispatched
import io.github.kotlinmania.ramahttpcore.proto.MessageHead
import io.github.kotlinmania.ramahttpcore.proto.RequestHead
import io.github.kotlinmania.ramahttpcore.proto.RequestLine
import io.github.kotlinmania.ramahttpcore.proto.ResponseHead
import io.github.kotlinmania.ramahttpcore.proto.h1.Encode
import io.github.kotlinmania.ramahttpcore.proto.h1.Http1Transaction
import io.github.kotlinmania.ramahttpcore.proto.h1.Wants
import io.github.kotlinmania.ramahttpcore.proto.h1.conn.Conn
import io.github.kotlinmania.ramahttpcore.proto.h1.encode.Encoder
import io.github.kotlinmania.ramahttpcore.proto.h1.io.headersMut
import io.github.kotlinmania.ramahttpcore.proto.intoResponse
import io.github.kotlinmania.ramahttpcore.service.HttpService
import io.github.kotlinmania.ramahttpcore.upgrade.Pending
import io.github.kotlinmania.ramahttptypes.Request
import io.github.kotlinmania.ramahttptypes.Response
import io.github.kotlinmania.ramahttptypes.StatusCode
import io.github.kotlinmania.ramahttptypes.body.Body
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.convert.Infallible
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.allocateNativeCell
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.ptr.MutRef
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.poll.mapErr
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncWrite
import io.github.kotlinmania.ramahttpcore.body.incoming.Incoming as IncomingBody

public open class Dispatcher<D, Bs : StreamingBody, I, T> internal constructor(
    connCtorArg: Conn<I, Data, T>,
    public var dispatch: D,
    public var bodyTx: Sender?,
    bodyRxCtorArg: Pin<Bs?>,
    public var isClosing: Boolean,
) {
    public var conn: Conn<I, Data, T> = connCtorArg
        internal set

    public var bodyRx: Pin<Bs?> = bodyRxCtorArg
        internal set

    public companion object {
        public operator fun <D, Bs : StreamingBody, I, T> invoke(
            conn: Conn<I, Data, T>,
            dispatch: D,
            bodyTx: Sender?,
            bodyRx: Pin<Bs?>,
            isClosing: Boolean,
        ): Dispatcher<D, Bs, I, T> = Dispatcher<D, Bs, I, T>(
            connCtorArg = conn,
            dispatch = dispatch,
            bodyTx = bodyTx,
            bodyRxCtorArg = bodyRx,
            isClosing = isClosing,
        )

        public fun <PollError, Incoming, Outgoing, D, Bs, I, T> new(dispatch: D, conn: Conn<I, Data, T>): Dispatcher<D, Bs, I, T> where Bs : StreamingBody, D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, T : Http1Transaction<Incoming, Outgoing> = Dispatcher(conn = conn, dispatch = dispatch, bodyTx = null, bodyRx = Box.pin(null), isClosing = false)
    }
}

public interface Dispatch<PollItem, PollBody, PollError, RecvItem> {
    public fun pollMsg(cx: Context): Poll<Result<Pair<PollItem, PollBody>, PollError>?>

    public fun recvMsg(msg: io.github.kotlinmania.ramahttpcore.error.Result<Pair<RecvItem, IncomingBody>>): io.github.kotlinmania.ramahttpcore.error.Result<Unit>

    public fun pollReady(cx: Context): Poll<Result<Unit, Unit>>

    public fun shouldPoll(): Boolean
}

public open class Server<S, B> internal constructor(
    inFlightCtorArg: Pin<Future<Result<Response, Infallible>>>?,
    public var service: S,
    phantomCtorArg: PhantomData<() -> B>,
) where S : HttpService<B> {
    public var inFlight: Pin<Future<Result<Response, Infallible>>>? = inFlightCtorArg
        internal set

    public var phantom: PhantomData<() -> B> = phantomCtorArg
        internal set

    public companion object {
        public operator fun <S, B> invoke(
            inFlight: Pin<Future<Result<Response, Infallible>>>?,
            service: S,
            phantom: PhantomData<() -> B>,
        ): Server<S, B> where S : HttpService<B> = Server<S, B>(
            inFlightCtorArg = inFlight,
            service = service,
            phantomCtorArg = phantom,
        )

        // ===== impl Server =====
        public fun <S, B : StreamingBody> new(service: S): Server<S, B> where S : HttpService<B> = Server<S, B>(inFlight = null, service = service, phantom = PhantomData())
    }
}

public typealias ClientRx<B> = Receiver<Request<B>, Response<IncomingBody>>

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.disableKeepAlive() where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, T : Http1Transaction<Incoming, Outgoing>, Bs : StreamingBody {
    this.conn.disableKeepAlive()
    // If keep alive has been disabled and no read or write has been seen on
    // the connection yet, we must be in a state where the server is being asked to
    // shut down before any data has been seen on the connection
    if (this.conn.isWriteClosed() || this.conn.hasInitialReadWriteState()) {
        this.close()
    }
}

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.intoInner(): Triple<I, Bytes, D> where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, T : Http1Transaction<Incoming, Outgoing>, Bs : StreamingBody {
    val (io, buf) = this.conn.intoInner()
    return Triple(io, buf, this.dispatch)
}

/**
 * Run this dispatcher until HTTP says this connection is done,
 * but don't call `Write.shutdown` on the underlying IO.
 *
 * This is useful for old-style HTTP upgrades, but ignores
 * newer-style upgrade API.
 */
public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.pollWithoutShutdown(cx: Context, newBodyErrorFn: (String) -> Any?): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, T : Http1Transaction<Incoming, Outgoing>, Bs : StreamingBody =
    Pin.new(this).pollCatch(cx, false, newBodyErrorFn).mapOk({ ds ->
        if (ds is Dispatched.Upgrade) {
            val (pending) = ds
            pending.manual()
        }
    })

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.pollCatch(cx: Context, shouldShutdown: Boolean, newBodyErrorFn: (String) -> Any?): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Dispatched>> where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, T : Http1Transaction<Incoming, Outgoing>, Bs : StreamingBody {
    return Poll.Ready(io.github.kotlinmania.ramahttpcore.h2.ready(this.pollInner(cx, shouldShutdown)).orElse(
        closure@{ e ->
            // Be sure to alert a streaming body of the failure.
            when (val matchVal = this.bodyTx.also { this.bodyTx = null }) {
                null -> {}
                else -> {
                    val body = matchVal
                    body.sendError(newBodyErrorFn("connection error"))
                }
            }
            // An error means we're shutting down either way.
            // We just try to give the error to the user,
            // and close the connection with an Ok. If we
            // cannot give it to the user, then return the Err.
            when (val tryResult = this.dispatch.recvMsg(Result.Err<Pair<RecvItem, IncomingBody>, Error>(e))) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return@closure Result.Err(tryResult.errValue())
            }
            Result.Ok(Dispatched.Shutdown)
        },
    ))
}

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.pollInner(cx: Context, shouldShutdown: Boolean, shouldReadFirstTFn: () -> Boolean, updateDateTFn: () -> Unit, newShutdownErrorFn: (Any?) -> Any?): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Dispatched>> where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, T : Http1Transaction<Incoming, Outgoing>, Bs : StreamingBody {
    updateDateTFn()
    when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(this.pollLoop(cx, shouldReadFirstTFn))) {
        is Result.Ok<*, *> -> tryResult.okValue()
        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
    }
    return if (this.isDone(shouldReadFirstTFn)) {
        when (val matchVal = this.conn.pendingUpgrade()) {
            null -> {
                if (shouldShutdown) {
                    when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(this.conn.pollShutdown(cx)).mapErr({ newShutdownErrorFn(it) })) {
                        is Result.Ok<*, *> -> tryResult.okValue()
                        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                    }
                }
            }
            else -> {
                val pending = matchVal
                when (val tryResult = this.conn.takeError()) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                }
                return Poll.Ready(Result.Ok(Dispatched.Upgrade(pending)))
            }
        }
        when (val tryResult = this.conn.takeError()) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
        }
        Poll.Ready(Result.Ok(Dispatched.Shutdown))
    } else {
        Poll.Pending
    }
}

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.pollLoop(cx: Context, logTVal: String = "", encodeTFn: (Encode<Outgoing>, Vec<UByte, Global>) -> io.github.kotlinmania.ramahttpcore.error.Result<Encoder>, isClientTFn: () -> Boolean, isServerTFn: () -> Boolean, shouldErrorOnParseEofTFn: () -> Boolean, shouldReadFirstTFn: () -> Boolean, defaultOutgoingFn: () -> Outgoing, newBodyErrorFn: (Any?) -> Any?, newBodyWriteErrorFn: (Any?) -> Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>>, newUserBodyErrorFn: (Any?) -> Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>>, newUserServiceErrorFn: (Any?) -> Any?): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, T : Http1Transaction<Incoming, Outgoing>, Bs : StreamingBody {
    // Limit the looping on this connection, in case it is ready far too
    // often, so that other futures don't starve.
    //
    // 16 was chosen arbitrarily, as that is number of pipelined requests
    // benchmarks often use. Perhaps it should be a config option instead.
    for (unused in 0 until 16) {
        when (val tryResult = this.pollRead(cx, logTVal, isClientTFn, shouldErrorOnParseEofTFn, shouldReadFirstTFn, newBodyErrorFn)) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
            else -> error("Unexpected Result variant: $tryResult")
        }
        when (val tryResult = this.pollWrite(cx, encodeTFn, isServerTFn, shouldReadFirstTFn, defaultOutgoingFn, newUserBodyErrorFn, newUserServiceErrorFn)) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
            else -> error("Unexpected Result variant: $tryResult")
        }
        when (val tryResult = this.pollFlush(cx, logTVal, shouldReadFirstTFn, newBodyWriteErrorFn)) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
            else -> error("Unexpected Result variant: $tryResult")
        }
        // This could happen if reading paused before blocking on IO,
        // such as getting to the end of a framed message, but then
        // writing/flushing set the state back to Init. In that case,
        // if the read buffer still had bytes, we'd want to try pollRead
        // again, or else we wouldn't ever be woken up again.
        //
        // Using this instead of task.current() and notify() inside
        // the Conn is noticeably faster in pipelined benchmarks.
        if (!this.conn.wantsReadAgain()) {
            // break;
            return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        }
    }
    trace("poll_loop yielding (self = {:p})", this)
    return yieldNow(cx).map({ never -> error("unreachable") })
}

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.pollRead(cx: Context, logTVal: String = "", isClientTFn: () -> Boolean, shouldErrorOnParseEofTFn: () -> Boolean, shouldReadFirstTFn: () -> Boolean, newBodyErrorFn: (Any?) -> Any?): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, T : Http1Transaction<Incoming, Outgoing>, Bs : StreamingBody {
    while (true) {
        if (this.isClosing) {
            return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        } else if (this.conn.canReadHead(shouldReadFirstTFn)) {
            when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(this.pollReadHead(cx, logTVal))) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
            }
        } else when (val matchVal = this.bodyTx.also { this.bodyTx = null }) {
            null -> {
                return this.conn.pollReadKeepAlive(cx, isClientTFn, shouldErrorOnParseEofTFn)
            }
            else -> {
                val body = matchVal
                if (this.conn.canReadBody()) {
                    run {
                        val matchVal1 = body.pollReady(cx)
                        when {
                            matchVal1 is Poll.Ready && matchVal1.value is Result.Ok -> Unit
                            matchVal1 == Poll.Pending -> {
                                this.bodyTx = body
                                return Poll.Pending
                            }
                            matchVal1 is Poll.Ready && matchVal1.value is Result.Err -> {
                                // user doesn't care about the body
                                // so we should stop reading
                                trace("body receiver dropped before eof, draining or closing")
                                this.conn.pollDrainOrCloseRead(cx, logTVal, shouldReadFirstTFn)
                                continue
                            }
                            else -> error("unreachable")
                        }
                    }
                    run {
                        val matchVal2 = this.conn.pollReadBody(cx, logTVal, shouldReadFirstTFn)
                        when {
                            matchVal2 is Poll.Ready && matchVal2.value != null && matchVal2.value is Result.Ok -> {
                                val frame = (matchVal2.value!!).okValue()
                                if (frame.isData()) {
                                    val chunk = frame.intoData().unwrapOrElse({ error("unreachable") })
                                    run {
                                        val matchVal3 = body.trySendData(chunk)
                                        when (matchVal3) { is Result.Ok<*, *> -> {
                                            this.bodyTx = body
                                        }; is Result.Err<*, *> -> {
                                            val canceled = matchVal3.errValue()
                                            if (this.conn.canReadBody()) {
                                                trace("body receiver dropped before eof, closing")
                                                this.conn.closeRead()
                                            }
                                        } }
                                    }
                                } else if (frame.isTrailers()) {
                                    val trailers = frame.intoTrailers().unwrapOrElse({ error("unreachable") })
                                    run {
                                        val matchVal4 = body.trySendTrailers(trailers)
                                        when (matchVal4) { is Result.Ok<*, *> -> {
                                            this.bodyTx = body
                                        }; is Result.Err<*, *> -> {
                                            val canceled1 = matchVal4.errValue()
                                            if (this.conn.canReadBody()) {
                                                trace("body receiver dropped before eof, closing")
                                                this.conn.closeRead()
                                            }
                                        } }
                                    }
                                } else {
                                    // we should have dropped all unknown frames in pollReadBody
                                    error("unexpected frame")
                                }
                            }
                            matchVal2 is Poll.Ready && matchVal2.value == null -> {
                                // just drop, the body will close automatically
                            }
                            matchVal2 == Poll.Pending -> {
                                this.bodyTx = body
                                return Poll.Pending
                            }
                            matchVal2 is Poll.Ready && matchVal2.value != null && matchVal2.value is Result.Err -> {
                                val e = (matchVal2.value!!).errValue()
                                body.sendError(newBodyErrorFn(e))
                            }
                            else -> error("unreachable")
                        }
                    }
                } else {
                    // just drop, the body will close automatically
                }
            }
        }
    }
}

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.pollReadHead(cx: Context, logTVal: String = "", defaultOutgoingFn: () -> Outgoing): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, T : Http1Transaction<Incoming, Outgoing>, Bs : StreamingBody {
    // can dispatch receive, or does it still care about other incoming message?
    if ((io.github.kotlinmania.ramahttpcore.h2.ready(this.dispatch.pollReady(cx))).rustEquals(Result.Ok<Unit, Any?>(Unit))) {} else {
        trace("dispatch no longer receiving messages")
        this.close()
        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    }
    // dispatch is ready for a message, try to read one
    return when (val matchVal = io.github.kotlinmania.ramahttpcore.h2.ready(this.conn.pollReadHead(cx, logTVal, defaultOutgoingFn))) {
        is Result.Ok -> {
            val okValueVal = matchVal.okValue()
            var head = okValueVal.first
            val bodyLen = okValueVal.second
            val wants = okValueVal.third
            val body =
                when (bodyLen) {
                    DecodedLength.ZERO -> IncomingBody.empty()
                    else -> {
                        val other = bodyLen
                        val (tx, rx) = IncomingBody.newChannel(other, wants.contains(Wants.EXPECT))
                        this.bodyTx = tx
                        rx
                    }
                }
            if (wants.contains(Wants.UPGRADE)) {
                val upgrade = this.conn.onUpgrade(logTVal)
                head.extensions.insert(upgrade)
            }
            when (val tryResult = this.dispatch.recvMsg(Result.Ok<Pair<RecvItem, IncomingBody>, Error>(Pair(head, body)))) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
            }
            Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        }
        is Result.Err -> {
            val err = matchVal.errValue()
            debug("read_head error: {}", err)
            when (val tryResult = this.dispatch.recvMsg(Result.Err<Pair<RecvItem, IncomingBody>, Error>(err))) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
            }
            // if here, the dispatcher gave the user the error
            // somewhere else. we still need to shutdown, but
            // not as a second error.
            this.close()
            Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        }
        null -> {
            // read eof, the write side will have been closed too unless
            // allowReadClose was set to true, in which case just do
            // nothing...
            check(this.conn.isReadClosed())
            if (this.conn.isWriteClosed()) {
                this.close()
            }
            Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        }
    }
}

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.pollWrite(cx: Context, encodeTFn: (Encode<Outgoing>, Vec<UByte, Global>) -> io.github.kotlinmania.ramahttpcore.error.Result<Encoder>, isServerTFn: () -> Boolean, shouldReadFirstTFn: () -> Boolean, defaultOutgoingFn: () -> Outgoing, newUserBodyErrorFn: (Any?) -> Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>>, newUserServiceErrorFn: (Any?) -> Any?): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, T : Http1Transaction<Incoming, Outgoing>, Bs : StreamingBody {
    while (true) {
        if (this.isClosing) {
            return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        } else if (this.bodyRx.isNone() && this.conn.canWriteHead(shouldReadFirstTFn) && this.dispatch.shouldPoll()) {
            when (val matchVal = io.github.kotlinmania.ramahttpcore.h2.ready(Pin.new(this.dispatch).pollMsg(cx))) {
                null -> {
                    this.close()
                    return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                }
                else -> {
                    val msg = matchVal
                    val (head, body) = when (val tryResult = msg.mapErr({ newUserServiceErrorFn(it) })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                    val bodyType =
                        if (body.isEndStream()) {
                            this.bodyRx.set(null)
                            null
                        } else {
                            val btype =
                                body
                                    .sizeHint()
                                    .exact()
                                    .map({ BodyLength.Known(it) })
                                    .or(BodyLength.Unknown)
                            this.bodyRx.set(body)
                            btype
                        }
                    this.conn.writeHead(head, bodyType, encodeTFn, shouldReadFirstTFn, defaultOutgoingFn)
                }
            }
        } else if (!this.conn.canBufferBody()) {
            when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(this.pollFlush(cx, shouldReadFirstTFn))) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
            }
        } else {
            // A new scope is needed :(
            run {
                val matchVal1 = OptGuard.new(this.bodyRx.asMut()).guardMut()
                if (matchVal1.first != null) {
                    val body1 = matchVal1.first!!
                    val clearBody = matchVal1.second
                    check(!clearBody) { "opt guard defaults to keeping body" }
                    if (!this.conn.canWriteBody()) {
                        trace("no more write body allowed, user body is_end_stream = {}", body1.isEndStream())
                        clearBody = true
                        continue
                    }
                    val item = io.github.kotlinmania.ramahttpcore.h2.ready(body1.asMut().pollFrame(cx))
                    if (item != null) {
                        val item1 = item
                        val frame =
                            when (val tryResult = item1.mapErr({ e ->
                                clearBody = true
                                newUserBodyErrorFn(e)
                            })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                        if (frame.isData()) {
                            val chunk = frame.intoData().unwrapOrElse({ error("unreachable") })
                            val eos = body1.isEndStream()
                            if (eos) {
                                clearBody = true
                                if (chunk.remaining() == 0) {
                                    trace("discarding empty chunk")
                                    when (val tryResult = this.conn.endBody()) {
                                        is Result.Ok<*, *> -> tryResult.okValue()
                                        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                                    }
                                } else {
                                    this.conn.writeBodyAndEnd(chunk)
                                }
                            } else {
                                if (chunk.remaining() == 0) {
                                    trace("discarding empty chunk")
                                    continue
                                }
                                this.conn.writeBody(chunk)
                            }
                        } else if (frame.isTrailers()) {
                            clearBody = true
                            this.conn.writeTrailers(frame.intoTrailers().unwrapOrElse({ error("unreachable") }), isServerTFn)
                        } else {
                            trace("discarding unknown frame")
                        }
                    } else {
                        clearBody = true
                        when (val tryResult = this.conn.endBody()) {
                            is Result.Ok<*, *> -> tryResult.okValue()
                            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                        }
                    }
                } else {
                    // If there's no bodyRx, end the body
                    if (this.conn.canWriteBody()) {
                        when (val tryResult = this.conn.endBody()) {
                            is Result.Ok<*, *> -> tryResult.okValue()
                            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                        }
                    } else {
                        return Poll.Pending
                    }
                }
            }
        }
    }
}

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.pollFlush(cx: Context, logTVal: String = "", shouldReadFirstTFn: () -> Boolean, newBodyWriteErrorFn: (Any?) -> Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>>): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, T : Http1Transaction<Incoming, Outgoing>, Bs : StreamingBody =
    this.conn.pollFlush(cx, logTVal, shouldReadFirstTFn).mapErr({ err ->
        debug("error writing: {}", err)
        newBodyWriteErrorFn(err)
    })

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.close() where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, T : Http1Transaction<Incoming, Outgoing>, Bs : StreamingBody {
    this.isClosing = true
    this.conn.closeRead()
    this.conn.closeWrite()
}

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.isDone(shouldReadFirstTFn: () -> Boolean): Boolean where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, T : Http1Transaction<Incoming, Outgoing>, Bs : StreamingBody {
    if (this.isClosing) {
        return true
    }
    val readDone = this.conn.isReadClosed()
    return if (!shouldReadFirstTFn() && readDone) {
        // a client that cannot read may was well be done.
        true
    } else {
        val writeDone = this.conn.isWriteClosed() || (!this.dispatch.shouldPoll() && this.bodyRx.isNone())
        readDone && writeDone
    }
}

public fun <PollError, Incoming, Outgoing, D, Bs, I, T> Dispatcher<D, Bs, I, T>.poll(cx: Context, newBodyErrorFn: (String) -> Any?): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Dispatched>> where D : Dispatch<MessageHead<Outgoing>, Bs, PollError, MessageHead<Incoming>>, I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, T : Http1Transaction<Incoming, Outgoing>, Bs : StreamingBody = this.pollCatch(cx, true, newBodyErrorFn)

// ===== impl OptGuard =====

/**
 * A drop guard to allow a mutable borrow of an Option while being able to
 * set whether the `Option` should be cleared on drop.
 */
public open class OptGuard<T>(
    public var field0: Pin<T?>,
    public var field1: Boolean,
) : AutoCloseable {
    override fun close() {
        this.drop()
    }

    public open fun guardMut(): Pair<Pin<T>?, MutRef<Boolean>> = Pair(this.field0.asMut().asPinMut(), MutRef(allocateNativeCell(this.field1, PrimitiveLayouts.BOOL).rawAddress, PrimitiveLayouts.BOOL))

    public open fun drop() {
        if (this.field1) {
            this.field0.set(null)
        }
    }

    public companion object {
        public fun <T> new(pin: Pin<T?>): OptGuard<T> = OptGuard(pin, false)
    }
}

public fun <S : HttpService<B>, B : StreamingBody> Server<S, B>.intoService(): S = this.service

// Service is never pinned

public fun <S> Server<S, IncomingBody>.pollMsg(cx: Context): Poll<Result<Pair<MessageHead<StatusCode>, Body>, Infallible>?> where S : HttpService<IncomingBody> {
    val thisRef = this.asMut()
    val ret =
        when (val matchVal = thisRef.inFlight.asMut()) {
            null -> {
                error("poll_msg shouldn't be called if no inflight")
            }
            else -> {
                val fut = matchVal
                val resp = io.github.kotlinmania.ramahttpcore.h2.ready(when (val tryResult = fut.asMut().poll(cx)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) })
                val (parts, body) = resp.intoParts()
                val head = MessageHead(version = parts.version, subject = parts.status, headers = parts.headers, extensions = parts.extensions)
                Poll.Ready(Result.Ok(Pair(head, body)))
            }
        }
    // Since inFlight finished, remove it
    thisRef.inFlight = null
    return ret
}

public fun <S> Server<S, IncomingBody>.recvMsg(msg: io.github.kotlinmania.ramahttpcore.error.Result<Pair<RequestHead, IncomingBody>>): io.github.kotlinmania.ramahttpcore.error.Result<Unit> where S : HttpService<IncomingBody> {
    val (msg1, body) = when (val tryResult = msg) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue()) }
    val req = Request.new(body)
    req.methodMut() = msg1.subject.first
    req.uriMut() = msg1.subject.second
    req.headersMut() = msg1.headers
    req.versionMut() = msg1.version
    req.extensionsMut() = msg1.extensions
    val fut = this.service.serveHttp(req)
    this.inFlight = Box.pin(fut)
    return Result.Ok<Unit, Error>(Unit)
}

public fun <S> Server<S, IncomingBody>.pollReady(cx: Context): Poll<Result<Unit, Unit>> where S : HttpService<IncomingBody> =
    if (this.inFlight != null) {
        Poll.Pending
    } else {
        Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    }

public fun <S> Server<S, IncomingBody>.shouldPoll(): Boolean where S : HttpService<IncomingBody> = this.inFlight != null

public fun <B> Client.Companion.new(rx: ClientRx<B>): Client<B> = Client(callback = null, rx = rx, rxClosed = false)

public fun <B> Client<B>.pollMsg(cx: Context): Poll<Result<Pair<RequestHead, B>, Infallible>?> where B : StreamingBody {
    val thisRef = this.asMut()
    check(!thisRef.rxClosed)
    return run {
        val matchVal = thisRef.rx.pollRecv(cx)
        when {
            matchVal is Poll.Ready && matchVal.value != null -> {
                val req = matchVal.value!!.first
                var cb = matchVal.value!!.second
                // check that future hasn't been canceled already
                when (cb.pollCanceled(cx)) {
                    is Poll.Ready -> {
                        trace("request canceled")
                        Poll.Ready(null)
                    }
                    Poll.Pending -> {
                        val (parts, body) = req.intoParts()
                        val head = RequestHead(version = parts.version, subject = RequestLine(parts.method, parts.uri), headers = parts.headers, extensions = parts.extensions)
                        thisRef.callback = cb
                        Poll.Ready(Result.Ok(Pair(head, body)))
                    }
                }
            }
            matchVal is Poll.Ready && matchVal.value == null -> {
                // user has dropped sender handle
                trace("client tx closed")
                thisRef.rxClosed = true
                Poll.Ready(null)
            }
            else -> Poll.Pending
        }
    }
}

public fun <B> Client<B>.recvMsg(msg: io.github.kotlinmania.ramahttpcore.error.Result<Pair<ResponseHead, IncomingBody>>, newCanceledErrorFn: () -> Error, newUnexpectedMessageErrorFn: () -> Error): io.github.kotlinmania.ramahttpcore.error.Result<Unit> where B : StreamingBody =
    when (msg) { is Result.Ok<*, *> -> {
        val okVal = msg.okValue()
        val msg1 = okVal.first
        val body = okVal.second
        when (val matchVal = this.callback.also { this.callback = null }) {
            null -> {
                // Getting here is likely a bug! An error should have happened
                // in Conn.requireEmptyRead() before ever parsing a
                // full message!
                Result.Err<Unit, Error>(newUnexpectedMessageErrorFn())
            }
            else -> {
                val cb = matchVal
                val res = msg1.intoResponse(body)
                cb.send(Result.Ok<Unit, Error>(res))
                Result.Ok<Unit, Error>(Unit)
            }
        }
    }; is Result.Err<*, *> -> {
        val err = msg.errValue()
        when (val matchVal2 = this.callback.also { this.callback = null }) {
            null -> {
                if (!this.rxClosed) {
                    this.rx.close()
                    when (val matchVal1 = this.rx.tryRecv()) {
                        null -> {
                            Result.Err<Unit, Error>(err)
                        }
                        else -> {
                            val req = matchVal1.first
                            val cb1 = matchVal1.second
                            trace("canceling queued request with connection error: {}", err)
                            // in this case, the message was never even started, so it's safe to tell
                            // the user that the request was completely canceled
                            cb1.send(Result.Err<Unit, Error>(TrySendError(error = newCanceledErrorFn().with(err), message = req)))
                            Result.Ok<Unit, Error>(Unit)
                        }
                    }
                } else {
                    Result.Err<Unit, Error>(err)
                }
            }
            else -> {
                val cb2 = matchVal2
                cb2.send(Result.Err<Unit, Error>(TrySendError(error = err, message = null)))
                Result.Ok<Unit, Error>(Unit)
            }
        }
    } }

public fun <B> Client<B>.pollReady(cx: Context): Poll<Result<Unit, Unit>> where B : StreamingBody =
    when (val matchVal = this.callback) {
        null -> Poll.Ready(Result.Err(Unit))
        else -> {
            var cb = matchVal
            when (cb.pollCanceled(cx)) {
                is Poll.Ready -> {
                    trace("callback receiver has dropped")
                    Poll.Ready(Result.Err(Unit))
                }
                Poll.Pending -> Poll.Ready(Result.Ok<Unit, Any?>(Unit))
            }
        }
    }

public fun <B> Client<B>.shouldPoll(): Boolean where B : StreamingBody = this.callback == null
