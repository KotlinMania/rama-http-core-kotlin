// port-lint: source h2/proto/streams/streams.rs
package io.github.kotlinmania.ramahttpcore.h2.proto.streams.streams

import io.github.kotlinmania.parkinglot.Mutex
import io.github.kotlinmania.ramacore.Extensions
import io.github.kotlinmania.ramacore.ExtensionsMut
import io.github.kotlinmania.ramacore.ExtensionsRef
import io.github.kotlinmania.ramacore.bytes.Buf
import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramacore.telemetry.tracing.debug
import io.github.kotlinmania.ramacore.telemetry.tracing.trace
import io.github.kotlinmania.ramacore.telemetry.tracing.warn
import io.github.kotlinmania.ramahttp.proto.RequestHeaders
import io.github.kotlinmania.ramahttp.proto.h1.Http1HeaderMap
import io.github.kotlinmania.ramahttp.proto.h2.frame.EarlyFrameStreamContext
import io.github.kotlinmania.ramahttpcore.h2.codec.Codec
import io.github.kotlinmania.ramahttpcore.h2.codec.buffer
import io.github.kotlinmania.ramahttpcore.h2.codec.error.UserError
import io.github.kotlinmania.ramahttpcore.h2.proto.MAX_WINDOW_SIZE
import io.github.kotlinmania.ramahttpcore.h2.proto.WindowSize
import io.github.kotlinmania.ramahttpcore.h2.proto.error.Error
import io.github.kotlinmania.ramahttpcore.h2.proto.error.GoAway
import io.github.kotlinmania.ramahttpcore.h2.proto.error.Initiator
import io.github.kotlinmania.ramahttpcore.h2.proto.peer.Dyn
import io.github.kotlinmania.ramahttpcore.h2.proto.peer.Peer
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.Config
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.buffer.Buffer
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.counts.Counts
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.prioritize.Prioritized
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.recv.Open
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.recv.Recv
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.recv.RecvHeaderBlockError
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.send.PollReset
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.send.Send
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.store.Entry
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.store.Key
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.store.Ptr
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.store.Store
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.stream.ContentLength
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.stream.Stream
import io.github.kotlinmania.ramahttptypes.HeaderMap
import io.github.kotlinmania.ramahttptypes.Method
import io.github.kotlinmania.ramahttptypes.Request
import io.github.kotlinmania.ramahttptypes.Response
import io.github.kotlinmania.ramahttptypes.proto.h1.headers.original.OriginalHttp1Headers
import io.github.kotlinmania.ramahttptypes.proto.h2.PseudoHeaderOrder
import io.github.kotlinmania.ramahttptypes.proto.h2.ext.Protocol
import io.github.kotlinmania.ramahttptypes.proto.h2.frame
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Data
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.EarlyFrame
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Frame
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Headers
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Priority
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.PushPromise
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reset
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Settings
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.StreamId
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.WindowUpdate
import io.github.kotlinmania.rustlang.alloc.io.error.new
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.poll.mapOk
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.task.wake.Waker
import io.github.kotlinmania.tokio.io.AsyncWrite

public open class Streams<B, P, Poll> internal constructor(
    innerCtorArg: Mutex<Inner>,
    /**
     * This is the queue of frames to be written to the wire. This is split out
     * to avoid requiring a `B` generic on all public API types even if `B` is
     * not technically required.
     *
     * Currently, splitting this out requires a second `Arc` + `Mutex`.
     * However, it should be possible to avoid this duplication with a little
     * bit of unchecked code. This optimization has been postponed until it has
     * been shown to be necessary.
     */
    public var sendBuffer: SendBuffer<B>,
    pCtorArg: PhantomData<P>,
) : AutoCloseable where P : Peer<Poll> {
    /**
     * Holds most of the connection and stream related state for processing
     * HTTP/2 frames associated with streams.
     */
    public var inner: Mutex<Inner> = innerCtorArg
        internal set

    public var p: PhantomData<P> = pCtorArg
        internal set

    override fun toString(): String = "Streams(inner=$inner, sendBuffer=$sendBuffer, p=$p)"

    override fun close() {
        this.drop()
    }

    public open fun asDyn(dynPFn: () -> Dyn): DynStreams<B> {
        val inner = this.inner
        val sendBuffer = this.sendBuffer
        val p = this.p
        return DynStreams(inner = inner, sendBuffer = sendBuffer, peer = dynPFn())
    }

    /**
     * This function is safe to call multiple times.
     */
    public open fun recvEof(clearPendingAccept: Boolean, dynPFn: () -> Dyn) {
        this.asDyn(dynPFn).recvEof(clearPendingAccept)
    }

    public open fun maxSendStreams(): Int = (this.inner.lock()).deref().counts.maxSendStreams()

    public open fun maxRecvStreams(): Int = (this.inner.lock()).deref().counts.maxRecvStreams()

    public open fun hasStreams(): Boolean {
        val me = this.inner.lock()
        return (me).deref().counts.hasStreams()
    }

    public open fun hasStreamsOrOtherReferences(): Boolean {
        val me = this.inner.lock()
        return (me).deref().counts.hasStreams() || (me).deref().refs > 1
    }

    // no derive because we don't need B and P to be Clone.
    public open fun clone(): Streams<B, P, Poll> {
        (this.inner.lock()).deref().refs += 1
        return Streams<B, P>(inner = this.inner.clone(), sendBuffer = this.sendBuffer.clone(), p = PhantomData)
    }

    public open fun drop() {
        val inner = this.inner.lock()
        (inner).deref().refs -= 1
        if ((inner).deref().refs == 1) {
            run {
                val matchVal = (inner).deref().actions.task.take()
                if (matchVal != null) {
                    val task = matchVal
                    task.wake()
                } else {}
            }
        } else {}
    }

    public companion object {
        public operator fun <B, P, Poll> invoke(
            inner: Mutex<Inner>,
            sendBuffer: SendBuffer<B>,
            p: PhantomData<P>,
        ): Streams<B, P, Poll> where P : Peer<Poll> = Streams<B, P, Poll>(
            innerCtorArg = inner,
            sendBuffer = sendBuffer,
            pCtorArg = p,
        )

        // ===== impl Streams =====
        public fun <Poll, B, P> tryNew(config: Config, extensions: Extensions, dynPFn: () -> Dyn): Result<Streams<B, P, Poll>, Error> where P : Peer<Poll>, B : Buf {
            val peer = dynPFn()
            return Result.Ok<Streams<B, P, Poll>, Error>(Streams<B, P>(inner = when (val tryResult = Inner.tryNew(peer, config, extensions)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Streams<B, P, Poll>, Error>(tryResult.errValue()) }, sendBuffer = SendBuffer.new<B>(), p = PhantomData))
        }
    }
}

// Like `Streams` but with a `peer.Dyn` field instead of a static `P: Peer` type parameter.
// Ensures that the methods only get one instantiation, instead of two (client and server)
public open class DynStreams<B> internal constructor(
    innerCtorArg: Mutex<Inner>,
    public var sendBuffer: SendBuffer<B>,
    public var peer: Dyn,
) {
    public var inner: Mutex<Inner> = innerCtorArg
        internal set

    override fun toString(): String = "DynStreams(inner=$inner, sendBuffer=$sendBuffer, peer=$peer)"

    public open fun isBufferEmpty(): Boolean = this.sendBuffer.isEmpty()

    public open fun isServer(): Boolean = this.peer.isServer()

    public open fun recvHeaders(frame: Headers): Result<Unit, Error> {
        val me = this.inner.lock()
        return me.deref().recvHeaders(this.peer, this.sendBuffer, frame)
    }

    public open fun recvData(frame: Data): Result<Unit, Error> {
        val me = this.inner.lock()
        return me.deref().recvData(this.peer, this.sendBuffer, frame)
    }

    public open fun recvReset(frame: Reset): Result<Unit, Error> {
        val me = this.inner.lock()
        return me.deref().recvReset(this.sendBuffer, frame)
    }

    /**
     * Notify all streams that a connection-level error happened.
     */
    public open fun handleError(err: Error): StreamId {
        val me = this.inner.lock()
        return me.deref().handleError(this.sendBuffer, err)
    }

    public open fun recvGoAway(frame: io.github.kotlinmania.ramahttptypes.proto.h2.frame.GoAway): Result<Unit, Error> {
        val me = this.inner.lock()
        return me.deref().recvGoAway(this.sendBuffer, frame)
    }

    public open fun lastProcessedId(): StreamId = (this.inner.lock()).deref().actions.recv.lastProcessedId()

    public open fun recvWindowUpdate(frame: WindowUpdate): Result<Unit, Error> {
        val me = this.inner.lock()
        (me).deref().earlyFrameCtx.recordWindowsUpdateFrame(frame)
        return me.deref().recvWindowUpdate(this.sendBuffer, frame)
    }

    public open fun recvPriority(frame: Priority): Result<Unit, Error> {
        val me = this.inner.lock()
        (me).deref().earlyFrameCtx.recordPriorityFrame(frame)
        return Result.Ok<Unit, Error>(Unit)
    }

    public open fun recvPushPromise(frame: PushPromise): Result<Unit, Error> {
        val me = this.inner.lock()
        return me.deref().recvPushPromise(this.sendBuffer, frame)
    }

    public open fun recvEof(clearPendingAccept: Boolean) {
        val me = this.inner.lock()
        me.deref().recvEof(this.sendBuffer, clearPendingAccept)
    }

    public open fun sendReset(id: StreamId, reason: Reason): Result<Unit, GoAway> {
        val me = this.inner.lock()
        return me.deref().sendReset(this.sendBuffer, id, reason)
    }

    public open fun sendGoAway(lastProcessedId: StreamId) {
        val me = this.inner.lock()
        (me).deref().actions.recv.goAway(lastProcessedId)
    }

    public companion object {
        public operator fun <B> invoke(
            inner: Mutex<Inner>,
            sendBuffer: SendBuffer<B>,
            peer: Dyn,
        ): DynStreams<B> = DynStreams<B>(
            innerCtorArg = inner,
            sendBuffer = sendBuffer,
            peer = peer,
        )
    }
}

/**
 * Reference to the stream state
 */
public open class StreamRef<B>(
    public var opaque: OpaqueStreamRef,
    public var sendBuffer: SendBuffer<B>,
) {
    override fun toString(): String = "StreamRef(opaque=$opaque, sendBuffer=$sendBuffer)"

    // ===== impl StreamRef =====
    public open fun sendTrailers(trailers: HeaderMap, trailerOrder: OriginalHttp1Headers): Result<Unit, UserError> {
        val me = this.opaque.inner.lock()
        val me1 = me.deref()
        val stream = (me1).deref().store.resolve(this.opaque.key)
        val actions = (me1).deref().actions
        val sendBuffer = this.sendBuffer.inner.lock()
        val sendBuffer1 = sendBuffer.deref()
        return (me1).deref().counts.transition(stream, { counts, stream1 ->
            // Create the trailers frame
            val frame = Headers.trailers(stream1.id, trailers, trailerOrder)
            // Send the trailers frame
            actions.send.sendTrailers(frame, sendBuffer1, stream1, counts, actions.task)
        })
    }

    public open fun sendReset(reason: Reason) {
        val me = this.opaque.inner.lock()
        val me1 = me.deref()
        val stream = (me1).deref().store.resolve(this.opaque.key)
        val sendBuffer = this.sendBuffer.inner.lock()
        val sendBuffer1 = sendBuffer.deref()
        run {
            val matchVal = (me1).deref().actions.sendReset(stream, reason, Initiator.User, (me1).deref().counts, sendBuffer1)
            when {
                matchVal is Result.Ok -> Unit
                matchVal is Result.Err && matchVal.errValue() is GoAway -> {
                    // this should never happen, because Initiator.User resets do
                    // not count toward the local limit.
                    // we could perhaps make this state impossible, if we made the
                    // initiator argument a generic, and so this could return
                    // Infallible instead of an impossible GoAway, but oh well.
                    error("Initiator::User should not error sending reset")
                }
                else -> error("unreachable")
            }
        }
    }

    public open fun sendInformationalHeaders(frame: Headers): Result<Unit, UserError> {
        val me = this.opaque.inner.lock()
        val me1 = me.deref()
        val stream = (me1).deref().store.resolve(this.opaque.key)
        val actions = (me1).deref().actions
        val sendBuffer = this.sendBuffer.inner.lock()
        val sendBuffer1 = sendBuffer.deref()
        return (me1).deref().counts.transition(stream, closure@{ counts, stream1 ->
            // For informational responses (1xx), we need to send headers without
            // changing the stream state. This allows multiple informational responses
            // to be sent before the final response.
            // Validate that this is actually an informational response
            check(frame.isInformational()) { "Frame must be informational after conversion from informational response" }
            // Ensure the frame is not marked as endStream for informational responses
            if (frame.isEndStream()) {
                return@closure Result.Err<Unit, UserError>(UserError.UnexpectedFrameType)
            }
            // Send the interim informational headers directly to the buffer without state changes
            // This bypasses the normal sendHeaders flow that would transition the stream state
            actions.send.sendInterimInformationalHeaders(frame, sendBuffer1, stream1, counts, actions.task)
        })
    }

    public open fun sendResponse(response: Response<Unit>, endOfStream: Boolean): Result<Unit, UserError> {
        // We need to only drop extensions after we release our locks or there is risk for deadlocking
        var extensionsRef: Option? = null
        val me = this.opaque.inner.lock()
        val me1 = me.deref()
        val stream = (me1).deref().store.resolve(this.opaque.key)
        val actions = (me1).deref().actions
        val sendBuffer = this.sendBuffer.inner.lock()
        val sendBuffer1 = sendBuffer.deref()
        return (me1).deref().counts.transition(stream, { counts, stream1 ->
            val (frame, extensions) = io.github.kotlinmania.ramahttpcore.h2.server.Peer.convertSendMessage(stream1.id, response, endOfStream)
            extensionsRef = extensions
            actions.send.sendHeaders(frame, sendBuffer1, stream1, counts, actions.task)
        })
    }

    public open fun sendPushPromise(request: Request<Unit>): Result<StreamRef<B>, Error> {
        // We need to keep extensions around so they are dropped after our locks or we risk deadlocking
        request.extensions().clone()
        val me = this.opaque.inner.lock()
        val me1 = me.deref()
        var sendBuffer = this.sendBuffer.inner.lock()
        val sendBuffer1 = sendBuffer.deref()
        val actions = (me1).deref().actions
        val promisedId = when (val tryResult = actions.send.reserveLocal()) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<StreamRef<B>, Error>(Error.from(tryResult.errValue())) }
        val childKey = run {
            var childStream =
                (me1).deref().store.insert(promisedId, when (val tryResult = Stream.tryNew(promisedId, actions.send.initWindowSz(), actions.recv.initWindowSz(), (me1).deref().extensions.clone()).mapErr({ err ->
                    warn("failed to create stream for promised id {promised_id:?} in send_push_promise: {err}; library GO AWAY")
                    Error.libraryGoAway(err)
                })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<StreamRef<B>, Error>(tryResult.errValue()) })
            when (val tryResult = childStream.state.reserveLocal()) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err<StreamRef<B>, Error>(tryResult.errValue())
            }
            childStream.isPendingPush = true
            childStream.key()
        }
        val pushed = run {
            val stream = (me1).deref().store.resolve(this.opaque.key)
            val frame = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.server.Peer.convertPushMessage(stream.id, promisedId, request)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<StreamRef<B>, Error>(Error.from(tryResult.errValue())) }
            actions.send.sendPushPromise(frame, sendBuffer1, stream, actions.task)
        }
        if (pushed is Result.Err) {
            val err = pushed.errValue()
            val childStream1 = (me1).deref().store.resolve(childKey)
            childStream1.unlink()
            childStream1.remove()
            return Result.Err<StreamRef<B>, Error>(Error.from(err))
        }
        (me1).deref().refs += 1
        val opaque = OpaqueStreamRef.new(this.opaque.inner.clone(), (me1).deref().store.resolve(childKey))
        return Result.Ok<StreamRef<B>, Error>(StreamRef(opaque = opaque, sendBuffer = this.sendBuffer.clone()))
    }

    /**
     * Called by the server after the stream is accepted. Given that clients
     * initialize streams by sending HEADERS, the request will always be
     * available.
     *
     * # Panics
     *
     * This function panics if the request isn't present.
     */
    public open fun takeRequest(): Request<Unit> {
        val me = this.opaque.inner.lock()
        val me1 = me.deref()
        val stream = (me1).deref().store.resolve(this.opaque.key)
        val request = (me1).deref().actions.recv.takeRequest(stream)
        when (val matchVal = (me1).deref().earlyFrameCtx.freezeRecorder()) {
            null -> {}
            else -> {
                val capture = matchVal
                request.extensionsMut().insert(capture)
            }
        }
        return request
    }

    /**
     * Called by a client to see if the current stream is pending open
     */
    public open fun isPendingOpen(): Boolean {
        val me = this.opaque.inner.lock()
        return (me).deref().store.resolve(this.opaque.key).isPendingOpen
    }

    /**
     * Request capacity to send data
     */
    public open fun reserveCapacity(capacity: WindowSize) {
        val me = this.opaque.inner.lock()
        val me1 = me.deref()
        val stream = (me1).deref().store.resolve(this.opaque.key)
        (me1).deref().actions.send.reserveCapacity(capacity, stream, (me1).deref().counts)
    }

    /**
     * Returns the stream's current send capacity.
     */
    public open fun capacity(): WindowSize {
        val me = this.opaque.inner.lock()
        val me1 = me.deref()
        val stream = (me1).deref().store.resolve(this.opaque.key)
        return (me1).deref().actions.send.capacity(stream)
    }

    /**
     * Request to be notified when the stream's capacity increases
     */
    public open fun pollCapacity(cx: Context): Poll<Result<WindowSize, UserError>?> {
        val me = this.opaque.inner.lock()
        val me1 = me.deref()
        val stream = (me1).deref().store.resolve(this.opaque.key)
        return (me1).deref().actions.send.pollCapacity(cx, stream)
    }

    /**
     * Request to be notified for if a `RST_STREAM` is received for this stream.
     */
    public open fun pollReset(cx: Context, mode: PollReset): Poll<Result<Reason, io.github.kotlinmania.ramahttpcore.h2.error.Error>> {
        val me = this.opaque.inner.lock()
        val me1 = me.deref()
        val stream = (me1).deref().store.resolve(this.opaque.key)
        return (me1).deref().actions.send.pollReset(cx, stream.deref(), mode)
    }

    public open fun cloneToOpaque(): OpaqueStreamRef = this.opaque.clone()

    public open fun streamId(): StreamId = this.opaque.streamId()

    public open fun clone(): StreamRef<B> = StreamRef(opaque = this.opaque.clone(), sendBuffer = this.sendBuffer.clone())

    public companion object
}

/**
 * Reference to the stream state that hides the send data chunk generic
 */
public open class OpaqueStreamRef internal constructor(
    innerCtorArg: Mutex<Inner>,
    public var key: Key,
) : AutoCloseable {
    public var inner: Mutex<Inner> = innerCtorArg
        internal set

    override fun close() {
        this.drop()
    }

    // ===== impl OpaqueStreamRef =====

    /**
     * Called by a client to check for a received response.
     */
    public open fun pollResponse(cx: Context): Poll<Result<Response<Unit>, Error>> {
        val me = this.inner.lock()
        val me1 = me.deref()
        val stream = (me1).deref().store.resolve(this.key)
        return (me1).deref().actions.recv.pollResponse(cx, stream)
    }

    /**
     * Called by a client to check for informational responses (1xx status codes)
     */
    public open fun pollInformational(cx: Context): Poll<Result<Response<Unit>, Error>?> {
        val me = this.inner.lock()
        val me1 = me.deref()
        val stream = (me1).deref().store.resolve(this.key)
        return (me1).deref().actions.recv.pollInformational(cx, stream)
    }

    /**
     * Called by a client to check for a pushed request.
     */
    public open fun pollPushed(cx: Context): Poll<Result<Pair<Request<Unit>, OpaqueStreamRef>, Error>?> {
        val me = this.inner.lock()
        val me1 = me.deref()
        val stream = (me1).deref().store.resolve(this.key)
        return (me1).deref().actions.recv.pollPushed(cx, stream).mapOk({ (h, key) ->
            (me1).deref().refs += 1
            val opaqueRef = OpaqueStreamRef.new(this.inner.clone(), (me1).deref().store.resolve(key))
            Pair(h, opaqueRef)
        })
    }

    public open fun isEndStream(): Boolean {
        val me = this.inner.lock()
        val me1 = me.deref()
        val stream = (me1).deref().store.resolve(this.key)
        return (me1).deref().actions.recv.isEndStream(stream)
    }

    public open fun pollData(cx: Context): Poll<Result<Bytes, Error>?> {
        val me = this.inner.lock()
        val me1 = me.deref()
        val stream = (me1).deref().store.resolve(this.key)
        return (me1).deref().actions.recv.pollData(cx, stream.deref())
    }

    public open fun pollTrailers(cx: Context): Poll<Result<HeaderMap, Error>?> {
        val me = this.inner.lock()
        val me1 = me.deref()
        val stream = (me1).deref().store.resolve(this.key)
        return (me1).deref().actions.recv.pollTrailers(cx, stream.deref())
    }

    public open fun availableRecvCapacity(): Int {
        val me = this.inner.lock()
        val me1 = me.deref()
        val stream = (me1).deref().store[this.key]
        return stream.recvFlow.available().into()
    }

    public open fun usedRecvCapacity(): WindowSize {
        val me = this.inner.lock()
        val me1 = me.deref()
        val stream = (me1).deref().store[this.key]
        return stream.inFlightRecvData
    }

    /**
     * Releases recv capacity back to the peer. This may result in sending
     * WINDOW_UPDATE frames on both the stream and connection.
     */
    public open fun releaseCapacity(capacity: WindowSize): Result<Unit, UserError> {
        val me = this.inner.lock()
        val me1 = me.deref()
        val stream = (me1).deref().store.resolve(this.key)
        return (me1).deref().actions.recv.releaseCapacity(capacity, stream, (me1).deref().actions.task)
    }

    /**
     * Clear the receive queue and set the status to no longer receive data frames.
     */
    public open fun clearRecvBuffer() {
        val me = this.inner.lock()
        val me1 = me.deref()
        val stream = (me1).deref().store.resolve(this.key)
        stream.isRecv = false
        (me1).deref().actions.recv.clearRecvBuffer(stream.deref())
    }

    public open fun streamId(): StreamId = (this.inner.lock()).deref().store[this.key].id

    public open fun fmt(fmt: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        when (val matchVal = this.inner.tryLock()) {
            null -> {
                run {
                    debugStructNew(fmt, "OpaqueStreamRef").field("inner", "<Locked>").finish()
                    Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
                }
            }
            else -> {
                val me = matchVal
                val stream = me.store[this.key]
                run {
                    debugStructNew(fmt, "OpaqueStreamRef")
                        .field("stream_id", stream.id)
                        .field("ref_count", stream.refCount)
                        .finish()
                    Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
                }
            }
        }

    public open fun clone(): OpaqueStreamRef {
        // Increment the ref count
        var inner = this.inner.lock()
        (inner).deref().store.resolve(this.key).deref().refInc()
        (inner).deref().refs += 1
        return OpaqueStreamRef(inner = this.inner.clone(), key = this.key)
    }

    public open fun drop() {
        dropStreamRef(this.inner, this.key)
    }

    public companion object {
        public operator fun invoke(
            inner: Mutex<Inner>,
            key: Key,
        ): OpaqueStreamRef = OpaqueStreamRef(
            innerCtorArg = inner,
            key = key,
        )

        public fun new(inner: Mutex<Inner>, stream: Ptr): OpaqueStreamRef {
            stream.deref().refInc()
            return OpaqueStreamRef(inner = inner, key = stream.key())
        }
    }
}

/**
 * Fields needed to manage state related to managing the set of streams. This
 * is mostly split out to make ownership happy.
 *
 * Note: better name
 */
public open class Inner(
    public var extensions: Extensions,
    /**
     * Tracks send & recv stream concurrency.
     */
    public var counts: Counts,
    /**
     * Connection level state and performs actions on streams
     */
    public var actions: Actions,
    /**
     * Stores stream state
     */
    public var store: Store,
    /**
     * The number of stream refs to this shared state.
     */
    public var refs: Int,
    /**
     * Pseudo order of the headers stream
     */
    public var headersPseudoOrder: PseudoHeaderOrder?,
    /**
     * early frame ctx
     */
    public var earlyFrameCtx: EarlyFrameStreamContext,
) {
    override fun toString(): String = "Inner(extensions=$extensions, counts=$counts, actions=$actions, store=$store, refs=$refs, headersPseudoOrder=$headersPseudoOrder, earlyFrameCtx=$earlyFrameCtx)"

    public open fun <B> recvHeaders(peer: Dyn, sendBuffer: SendBuffer<B>, frame: Headers): Result<Unit, Error> {
        val id = frame.streamId()
        // The GOAWAY process has begun. All streams with a greater ID than
        // specified as part of GOAWAY should be ignored.
        if (id > this.actions.recv.maxStreamId()) {
            trace("id ({:?}) > max_stream_id ({:?}), ignoring HEADERS", id, this.actions.recv.maxStreamId())
            return Result.Ok<Unit, Error>(Unit)
        }
        val key =
            when (val matchVal = this.store.findEntry(id)) {
                is Entry.Occupied -> {
                    val (e) = matchVal
                    e.key()
                }
                is Entry.Vacant -> {
                    var (e1) = matchVal
                    try {
                        // Client: it's possible to send a request, and then send
                        // a RST_STREAM while the response HEADERS were in transit.
                        //
                        // Server: we can't reset a stream before having received
                        // the request headers, so don't allow.
                        if (!peer.isServer()) {
                            // This may be response headers for a stream we've already
                            // forgotten about...
                            if (this.actions.mayHaveForgottenStream(peer, id)) {
                                debug("recv_headers for old stream={:?}, sending STREAM_CLOSED", id)
                                return Result.Err<Unit, Error>(Error.libraryReset(id, Reason.STREAM_CLOSED))
                            }
                        }
                        when (val matchVal1 = when (val tryResult = this.actions.recv.open(id, Open.Headers, this.counts)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue()) }) {
                            null -> {
                                return Result.Ok<Unit, Error>(Unit)
                            }
                            else -> {
                                val streamId = matchVal1
                                val stream =
                                    when (val tryResult = Stream.tryNew(streamId, this.actions.send.initWindowSz(), this.actions.recv.initWindowSz(), this.extensions.clone()).mapErr({ err ->
                                        warn("failed to create recv stream for id {stream_id:?}: {err}; library GO AWAY")
                                        Error.libraryGoAway(err)
                                    })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue()) }
                                e1.insert(stream)
                            }
                        }
                    } finally {
                                        matchVal.value = e1
                    }
                }
            }
        val stream1 = this.store.resolve(key)
        if (stream1.state.isLocalError()) {
            // Locally reset streams must ignore frames "for some time".
            // This is because the remote may have sent trailers before
            // receiving the RST_STREAM frame.
            trace("recv_headers; ignoring trailers on {:?}", stream1.id)
            return Result.Ok<Unit, Error>(Unit)
        }
        val actions = this.actions
        val sendBuffer1 = sendBuffer.inner.lock()
        val sendBuffer2 = sendBuffer1.deref()
        return this.counts.transition(stream1, closure1@{ counts, stream2 ->
            trace("recv_headers; stream={:?}; state={:?}", stream2.id, stream2.state)
            val res =
                if (stream2.state.isRecvHeaders()) {
                    run {
                        val matchVal2 = actions.recv.recvHeaders(frame, stream2, counts)
                        when {
                            matchVal2 is Result.Ok -> Result.Ok<Unit, Error>(Unit)
                            matchVal2 is Result.Err && matchVal2.errValue() is RecvHeaderBlockError.Oversize -> {
                                val errValueVal = matchVal2.errValue()
                                check(errValueVal is RecvHeaderBlockError.Oversize)
                                val (resp) = errValueVal
                                if (resp != null) {
                                    val resp1 = resp
                                    val sent = actions.send.sendHeaders(resp1, sendBuffer2, stream2, counts, actions.task)
                                    check(sent.isOk()) { "oversize response should not fail" }
                                    actions.send.scheduleImplicitReset(stream2, Reason.PROTOCOL_ERROR, counts, actions.task)
                                    actions.recv.enqueueResetExpiration(stream2, counts)
                                    Result.Ok<Unit, Error>(Unit)
                                } else {
                                    Result.Err<Unit, Error>(Error.libraryReset(stream2.id, Reason.PROTOCOL_ERROR))
                                }
                            }
                            matchVal2 is Result.Err && matchVal2.errValue() is RecvHeaderBlockError.State -> {
                                val errValueVal1 = matchVal2.errValue()
                                check(errValueVal1 is RecvHeaderBlockError.State)
                                val (err) = errValueVal1
                                Result.Err<Unit, Error>(err)
                            }
                            else -> error("unreachable")
                        }
                    }
                } else {
                    if (!frame.isEndStream()) {
                        debug("stream error PROTOCOL_ERROR -- {};", "recv_headers: trailers frame was not EOS; stream=${stream2.id}")
                        return@closure1 Result.Err<Unit, Error>(Error.libraryReset(stream2.id, Reason.PROTOCOL_ERROR))
                    }
                    actions.recv.recvTrailers(frame, stream2)
                }
            actions.resetOnRecvStreamErr(sendBuffer2, stream2, counts, res)
        })
    }

    public open fun <B> recvData(peer: Dyn, sendBuffer: SendBuffer<B>, frame: Data): Result<Unit, Error> {
        val id = frame.streamId()
        val stream = this.store.findMut(id) ?: run {
            // The GOAWAY process has begun. All streams with a greater ID
            // than specified as part of GOAWAY should be ignored.
            if (id > this.actions.recv.maxStreamId()) {
                trace("id ({:?}) > max_stream_id ({:?}), ignoring DATA", id, this.actions.recv.maxStreamId())
                return Result.Ok<Unit, Error>(Unit)
            }
            if (this.actions.mayHaveForgottenStream(peer, id)) {
                debug("recv_data for old stream={:?}, sending STREAM_CLOSED", id)
                val sz = frame.payload().len()
                // This should have been enforced at the codec.FramedRead layer, so
                // this is just a sanity check.
                check(sz <= MAX_WINDOW_SIZE.toInt())
                val sz1 = sz.toUInt()
                when (val tryResult = this.actions.recv.ignoreData(sz1)) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue())
                }
                return Result.Err<Unit, Error>(Error.libraryReset(id, Reason.STREAM_CLOSED))
            }
            debug("connection error PROTOCOL_ERROR -- {};", "recv_data: stream not found; id=$id")
            return Result.Err<Unit, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
        }
        val actions = this.actions
        val sendBuffer1 = sendBuffer.inner.lock()
        val sendBuffer2 = sendBuffer1.deref()
        return this.counts.transition(stream, { counts, stream1 ->
            val sz2 = frame.payload().len()
            val res = actions.recv.recvData(frame, stream1)
            // Any stream error after receiving a DATA frame means
            // we won't give the data to the user, and so they can't
            // release the capacity. We do it automatically.
            if (res is Result.Err && res.errValue() is Error.Reset) {
                actions.recv.releaseConnectionCapacity(sz2.toUInt(), null)
            }
            actions.resetOnRecvStreamErr(sendBuffer2, stream1, counts, res)
        })
    }

    public open fun <B> recvReset(sendBuffer: SendBuffer<B>, frame: Reset): Result<Unit, Error> {
        val id = frame.streamId()
        if (id.isZero()) {
            debug("connection error PROTOCOL_ERROR -- {};", "recv_reset: invalid stream ID 0")
            return Result.Err<Unit, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
        }
        // The GOAWAY process has begun. All streams with a greater ID than
        // specified as part of GOAWAY should be ignored.
        if (id > this.actions.recv.maxStreamId()) {
            trace("id ({:?}) > max_stream_id ({:?}), ignoring RST_STREAM", id, this.actions.recv.maxStreamId())
            return Result.Ok<Unit, Error>(Unit)
        }
        val stream = this.store.findMut(id) ?: run {
            // Note: Are there other error cases?
            when (val tryResult = this.actions.ensureNotIdle(this.counts.peer(), id).mapErr({ Error.libraryGoAway(it) })) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue())
            }
            return Result.Ok<Unit, Error>(Unit)
        }
        val sendBuffer1 = sendBuffer.inner.lock()
        val sendBuffer2 = sendBuffer1.deref()
        val actions = this.actions
        return this.counts.transition(stream, closure2@{ counts, stream1 ->
            when (val tryResult = actions.recv.recvReset(frame, stream1.deref(), counts)) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return@closure2 Result.Err<Unit, Error>(tryResult.errValue())
            }
            actions.send.handleError(sendBuffer2, stream1, counts)
            check(stream1.state.isClosed())
            Result.Ok<Unit, Error>(Unit)
        })
    }

    public open fun <B> recvWindowUpdate(sendBuffer: SendBuffer<B>, frame: WindowUpdate): Result<Unit, Error> {
        val id = frame.streamId
        val sendBuffer1 = sendBuffer.inner.lock()
        val sendBuffer2 = sendBuffer1.deref()
        if (id.isZero()) {
            when (val tryResult = this.actions.send.recvConnectionWindowUpdate(frame, this.store, this.counts).mapErr({ Error.libraryGoAway(it) })) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue())
            }
        } else {
            // The remote may send window updates for streams that the local now
            // considers closed. It's ok...
            when (val matchVal = this.store.findMut(id)) {
                null -> {
                    when (val tryResult = this.actions.ensureNotIdle(this.counts.peer(), id).mapErr({ Error.libraryGoAway(it) })) {
                        is Result.Ok<*, *> -> tryResult.okValue()
                        is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue())
                    }
                }
                else -> {
                    val stream = matchVal
                    val res = this.actions.send.recvStreamWindowUpdate(frame.sizeIncrement, sendBuffer2, stream, this.counts, this.actions.task).mapErr({ reason -> Error.libraryReset(id, reason) })
                    return this.actions.resetOnRecvStreamErr(sendBuffer2, stream, this.counts, res)
                }
            }
        }
        return Result.Ok<Unit, Error>(Unit)
    }

    public open fun <B> handleError(sendBuffer: SendBuffer<B>, err: Error): StreamId {
        val actions = this.actions
        val counts = this.counts
        val sendBuffer1 = sendBuffer.inner.lock()
        val sendBuffer2 = sendBuffer1.deref()
        val lastProcessedId = actions.recv.lastProcessedId()
        this.store.forEach({ stream ->
            counts.transition(stream, { counts1, stream1 ->
                actions.recv.handleError(err, stream1.deref())
                actions.send.handleError(sendBuffer2, stream1, counts1)
            })
        })
        actions.connError = err
        return lastProcessedId
    }

    public open fun <B> recvGoAway(sendBuffer: SendBuffer<B>, frame: io.github.kotlinmania.ramahttptypes.proto.h2.frame.GoAway): Result<Unit, Error> {
        val actions = this.actions
        val counts = this.counts
        val sendBuffer1 = sendBuffer.inner.lock()
        val sendBuffer2 = sendBuffer1.deref()
        val lastStreamId = frame.lastStreamId()
        when (val tryResult = actions.send.recvGoAway(lastStreamId)) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue())
        }
        val err = Error.remoteGoAway(frame.debugData().clone(), frame.reason())
        this.store.forEach({ stream ->
            if (stream.id > lastStreamId) {
                counts.transition(stream, { counts1, stream1 ->
                    actions.recv.handleError(err, stream1.deref())
                    actions.send.handleError(sendBuffer2, stream1, counts1)
                })
            }
        })
        actions.connError = err
        return Result.Ok<Unit, Error>(Unit)
    }

    public open fun <B> recvPushPromise(sendBuffer: SendBuffer<B>, frame: PushPromise): Result<Unit, Error> {
        val id = frame.streamId()
        val promisedId = frame.promisedId()
        // First, ensure that the initiating stream is still in a valid state.
        val parentKey =
            when (val matchVal = this.store.findMut(id)) {
                null -> {
                    debug("connection error PROTOCOL_ERROR -- {};", "recv_push_promise: initiating stream is in an invalid state")
                    return Result.Err<Unit, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                }
                else -> {
                    val stream = matchVal
                    // The GOAWAY process has begun. All streams with a greater ID
                    // than specified as part of GOAWAY should be ignored.
                    if (id > this.actions.recv.maxStreamId()) {
                        trace("id ({:?}) > max_stream_id ({:?}), ignoring PUSH_PROMISE", id, this.actions.recv.maxStreamId())
                        return Result.Ok<Unit, Error>(Unit)
                    }
                    // The stream must be receive open
                    if (!when (val tryResult = stream.state.ensureRecvOpen()) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue()) }) {
                        debug("connection error PROTOCOL_ERROR -- {};", "recv_push_promise: initiating stream is not opened")
                        return Result.Err<Unit, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                    }
                    stream.key()
                }
            }
        // Note: Streams in the reserved states do not count towards the concurrency
        // limit. However, it seems like there should be a cap otherwise this
        // could grow in memory indefinitely.
        // Ensure that we can reserve streams
        when (val tryResult = this.actions.recv.ensureCanReserve()) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue())
        }
        // Next, open the stream.
        //
        // If `None` is returned, then the stream is being refused. There is no
        // further work to be done.
        if (when (val tryResult = this.actions.recv.open(promisedId, Open.PushPromise, this.counts)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue()) } == null) {
            return Result.Ok<Unit, Error>(Unit)
        }
        // Try to handle the frame and create a corresponding key for the pushed stream
        // this requires a bit of indirection to make the borrow checker happy.
        val childKey: Key? = run {
            // Create state for the stream
            val stream1 =
                this.store.insert(promisedId, when (val tryResult = Stream.tryNew(promisedId, this.actions.send.initWindowSz(), this.actions.recv.initWindowSz(), this.extensions.clone()).mapErr({ err ->
                    warn("failed to create pushed stream for promised id {promised_id:?}: {err}; library GO AWAY")
                    Error.libraryGoAway(err)
                })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue()) })
            val actions = this.actions
            when (val tryResult = this.counts.transition(stream1, { counts, stream2 ->
                val streamValid = actions.recv.recvPushPromise(frame, stream2)
                if (
                    when (streamValid) { is Result.Ok<*, *> -> {
                        true
                    }; is Result.Err<*, *> -> {
                        false
                    } }
                ) {
                    Result.Ok(stream2.key())
                } else {
                    val sendBuffer1 = sendBuffer.inner.lock()
                    actions.resetOnRecvStreamErr(sendBuffer1.deref(), stream2, counts, streamValid).map({ null })
                }
            })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, Error>((tryResult.errValue() as Error)); else -> error("Unexpected Result variant: $tryResult") }
        }
        // If we're successful, push the headers and stream...
        if (childKey != null) {
            val child = childKey
            val ppp = this.store[parentKey].pendingPushPromises.take()
            ppp.push(this.store.resolve(child))
            val parent = this.store.resolve(parentKey)
            parent.pendingPushPromises = ppp
            parent.deref().notifyPush()
        }
        return Result.Ok<Unit, Error>(Unit)
    }

    public open fun <B> recvEof(sendBuffer: SendBuffer<B>, clearPendingAccept: Boolean) {
        val actions = this.actions
        val counts = this.counts
        val sendBuffer1 = sendBuffer.inner.lock()
        val sendBuffer2 = sendBuffer1.deref()
        if (actions.connError == null) {
            actions.connError = io.github.kotlinmania.rustlang.core.io.error.Error.new(ErrorKind.BrokenPipe, "connection closed because of a broken pipe")
        }
        trace("Streams::recv_eof")
        this.store.forEach({ stream ->
            counts.transition(stream, { counts1, stream1 ->
                actions.recv.recvEof(stream1.deref())
                // This handles resetting send state associated with the
                // stream
                actions.send.handleError(sendBuffer2, stream1, counts1)
            })
        })
        actions.clearQueues(clearPendingAccept, this.store, counts)
    }

    public open fun <T, B> pollComplete(sendBuffer: SendBuffer<B>, cx: Context, dst: Codec<T, Prioritized<B>>): Poll<Result<Unit, Error>> where T : AsyncWrite, B : Buf {
        val sendBuffer1 = sendBuffer.inner.lock()
        val sendBuffer2 = sendBuffer1.deref()
        when (val tryResult = when (val matchVal = this.actions.recv.pollComplete(cx, this.store, this.counts, dst)) {
            is Poll.Ready -> {
                val (r) = matchVal
                r
            }
            Poll.Pending -> {
                return Poll.Pending
            }
        }) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
        }
        when (val tryResult = when (val matchVal1 = this.actions.send.pollComplete(cx, sendBuffer2, this.store, this.counts, dst)) {
            is Poll.Ready -> {
                val (r1) = matchVal1
                r1
            }
            Poll.Pending -> {
                return Poll.Pending
            }
        }) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
        }
        // Nothing else to do, track the task
        this.actions.task = cx.waker().clone()
        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    }

    public open fun <B> sendReset(sendBuffer: SendBuffer<B>, id: StreamId, reason: Reason): Result<Unit, GoAway> {
        val key =
            when (val matchVal = this.store.findEntry(id)) {
                is Entry.Occupied -> {
                    val (e) = matchVal
                    e.key()
                }
                is Entry.Vacant -> {
                    var (e1) = matchVal
                    try {
                        // Resetting a stream we don't know about? That could be OK...
                        //
                        // 1. As a server, we just received a request, but that request
                        // was bad, so we're resetting before even accepting it.
                        // This is totally fine.
                        //
                        // 2. The remote may have sent us a frame on new stream that
                        // it's *not* supposed to have done, and thus, we don't know
                        // the stream. In that case, sending a reset will "open" the
                        // stream in our store. Maybe that should be a connection
                        // error instead? At least for now, we need to update what
                        // our vision of the next stream is.
                        if (this.counts.peer().isLocalInit(id)) {
                            // We normally would open this stream, so update our
                            // next-send-id record.
                            this.actions.send.maybeResetNextStreamId(id)
                        } else {
                            // We normally would recv this stream, so update our
                            // next-recv-id record.
                            this.actions.recv.maybeResetNextStreamId(id)
                        }
                        run {
                            val matchVal1 = Stream.tryNew(id, 0u, 0u, this.extensions.clone())
                            when (matchVal1) { is Result.Ok<*, *> -> {
                                val stream = matchVal1.okValue()
                                e1.insert(stream)
                            }; is Result.Err<*, *> -> {
                                val reason1 = matchVal1.errValue()
                                debug("h2 streams: failed to create new stream in send_reset: reason = {reason}; go away")
                                return Result.Err<Unit, GoAway>(GoAway(debugData = Bytes.default(), reason = reason1))
                            } }
                        }
                    } finally {
                                        matchVal.value = e1
                    }
                }
            }
        val stream1 = this.store.resolve(key)
        val sendBuffer1 = sendBuffer.inner.lock()
        val sendBuffer2 = sendBuffer1.deref()
        return this.actions.sendReset(stream1, reason, Initiator.Library, this.counts, sendBuffer2)
    }

    public companion object {
        public fun tryNew(peer: Dyn, config: Config, extensions: Extensions): Result<Mutex<Inner>, Error> {
            return Result.Ok<Mutex<Inner>, Error>(Mutex.new(Inner(counts = Counts.new(peer, config), extensions = extensions, actions = Actions(recv = when (val tryResult = Recv.tryNew(peer, config)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Mutex<Inner>, Error>(tryResult.errValue()) }, send = when (val tryResult = Send.tryNew(config)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Mutex<Inner>, Error>(tryResult.errValue()) }, task = null, connError = null), store = Store.new(), refs = 1, headersPseudoOrder = config.headersPseudoOrder, earlyFrameCtx = config.earlyFrameCtx)))
        }
    }
}

public open class Actions(
    /**
     * Manages state transitions initiated by receiving frames
     */
    public var recv: Recv,
    /**
     * Manages state transitions initiated by sending frames
     */
    public var send: Send,
    /**
     * Task that calls `pollComplete`.
     */
    public var task: Waker?,
    /**
     * If the connection errors, a copy is kept for any StreamRefs.
     */
    public var connError: Error?,
) {
    override fun toString(): String = "Actions(recv=$recv, send=$send, task=$task, connError=$connError)"

    // ===== impl Actions =====
    public open fun <B> sendReset(stream: Ptr, reason: Reason, initiator: Initiator, counts: Counts, sendBuffer: Buffer<Frame<B>>): Result<Unit, GoAway> {
        return counts.transition(stream, closure3@{ counts1, stream1 ->
            if (initiator.isLibrary()) {
                if (counts1.canIncNumLocalErrorResets()) {
                    counts1.incNumLocalErrorResets()
                } else {
                    warn("locally-reset streams reached limit ({:?})", counts1.maxLocalErrorResets())
                    return@closure3 Result.Err<Unit, GoAway>(GoAway(reason = Reason.ENHANCE_YOUR_CALM, debugData = "too_many_internal_resets"))
                }
            }
            this.send.sendReset(reason, initiator, sendBuffer, stream1, counts1, this.task)
            this.recv.enqueueResetExpiration(stream1, counts1)
            // if a RecvStream is parked, ensure it's notified
            stream1.deref().notifyRecv()
            Result.Ok<Unit, GoAway>(Unit)
        })
    }

    public open fun <B> resetOnRecvStreamErr(buffer: Buffer<Frame<B>>, stream: Ptr, counts: Counts, res: Result<Unit, Error>): Result<Unit, Error> =
        if (res is Result.Err && res.errValue() is Error.Reset) {
            val errValueVal = res.errValue()
            val (streamId, reason, initiator) = errValueVal as Error.Reset
            check(streamId == stream.id)
            if (counts.canIncNumLocalErrorResets()) {
                counts.incNumLocalErrorResets()
                // Reset the stream.
                this.send.sendReset(reason, initiator, buffer, stream, counts, this.task)
                this.recv.enqueueResetExpiration(stream, counts)
                // if a RecvStream is parked, ensure it's notified
                stream.deref().notifyRecv()
                Result.Ok<Unit, Error>(Unit)
            } else {
                warn("reset_on_recv_stream_err; locally-reset streams reached limit ({:?})", counts.maxLocalErrorResets())
                Result.Err<Unit, Error>(Error.libraryGoAwayData(Reason.ENHANCE_YOUR_CALM, "too_many_internal_resets"))
            }
        } else {
            res
        }

    public open fun ensureNotIdle(peer: Dyn, id: StreamId): Result<Unit, Reason> =
        if (peer.isLocalInit(id)) {
            this.send.ensureNotIdle(id)
        } else {
            this.recv.ensureNotIdle(id)
        }

    public open fun ensureNoConnError(): Result<Unit, Error> =
        when (val matchVal = this.connError) {
            null -> {
                Result.Ok<Unit, Error>(Unit)
            }
            else -> {
                val err = matchVal
                Result.Err<Unit, Error>(err.clone())
            }
        }

    /**
     * Check if we possibly could have processed and since forgotten this stream.
     *
     * If we send a RST_STREAM for a stream, we will eventually "forget" about
     * the stream to free up memory. It's possible that the remote peer had
     * frames in-flight, and by the time we receive them, our own state is
     * gone. We *could* tear everything down by sending a GOAWAY, but it
     * is more likely to be latency/memory constraints that caused this,
     * and not a bad actor. So be less catastrophic, the spec allows
     * us to send another RST_STREAM of STREAM_CLOSED.
     */
    public open fun mayHaveForgottenStream(peer: Dyn, id: StreamId): Boolean {
        if (id.isZero()) {
            return false
        }
        return if (peer.isLocalInit(id)) {
            this.send.mayHaveCreatedStream(id)
        } else {
            this.recv.mayHaveCreatedStream(id)
        }
    }

    public open fun clearQueues(clearPendingAccept: Boolean, store: Store, counts: Counts) {
        this.recv.clearQueues(clearPendingAccept, store, counts)
        this.send.clearQueues(store, counts)
    }

    public companion object
}

/**
 * Contains the buffer of frames to be written to the wire.
 */
public open class SendBuffer<B> internal constructor(
    innerCtorArg: Mutex<Buffer<Frame<B>>>,
) {
    public var inner: Mutex<Buffer<Frame<B>>> = innerCtorArg
        internal set

    override fun toString(): String = "SendBuffer(inner=$inner)"

    // ===== impl SendBuffer =====
    public open fun isEmpty(): Boolean {
        val buf = this.inner.lock()
        return buf.deref().isEmpty()
    }

    public companion object {
        public operator fun <B> invoke(
            inner: Mutex<Buffer<Frame<B>>>,
        ): SendBuffer<B> = SendBuffer<B>(
            innerCtorArg = inner,
        )

        public fun <B> new(): SendBuffer<B> {
            val inner = Mutex.new(Buffer.new())
            return SendBuffer(inner = inner)
        }
    }
}

public fun <Poll, B, P> Streams<B, P, Poll>.setTargetConnectionWindowSize(size: WindowSize): Result<Unit, Reason> where B : Buf, P : Peer<Poll> {
    val me = this.inner.lock()
    val me1 = me.deref()
    return (me1).deref().actions.recv.setTargetConnectionWindow(size, (me1).deref().actions.task)
}

public fun <Poll, B, P> Streams<B, P, Poll>.nextIncoming(): StreamRef<B>? where B : Buf, P : Peer<Poll> {
    val me = this.inner.lock()
    val me1 = me.deref()
    return (me1).deref().actions.recv.nextIncoming((me1).deref().store)?.let({ key ->
        val stream = (me1).deref().store.resolve(key)
        trace("next_incoming; id={:?}, state={:?}", stream.id, stream.state)
        // Note: ideally, OpaqueStreamRefs.new would do this, but we're holding
        // the lock, so it can't.
        (me1).deref().refs += 1
        // Pending-accepted remotely-reset streams are counted.
        if (stream.state.isRemoteReset()) {
            (me1).deref().counts.decNumRemoteResetStreams()
        }
        StreamRef(opaque = OpaqueStreamRef.new(this.inner.clone(), stream), sendBuffer = this.sendBuffer.clone())
    })
}

public fun <Poll, B, P, T> Streams<B, P, Poll>.sendPending(cx: Context, dst: Codec<T, Prioritized<B>>): Poll<Result<Settings?, Error>> where B : Buf, P : Peer<Poll>, T : AsyncWrite {
    val me = this.inner.lock()
    val me1 = me.deref()
    when (val tryResult = when (val matchVal = (me1).deref().actions.recv.sendPendingRefusal(cx, dst)) {
        is Poll.Ready -> {
            val (r) = matchVal
            r
        }
        Poll.Pending -> {
            return Poll.Pending
        }
    }) {
        is Result.Ok<*, *> -> tryResult.okValue()
        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
    }
    val nextStreamId = (me1).deref().actions.send.peekNextId()
    return when (val matchVal1 = (me1).deref().earlyFrameCtx.replayNextFrame(nextStreamId)) {
        null -> Poll.Ready(Result.Ok(null))
        else -> {
            val earlyFrame = matchVal1
            val frame: Frame<Prioritized<B>> =
                when (earlyFrame) {
                    is EarlyFrame.Priority -> {
                        val (priority) = earlyFrame
                        priority.into()
                    }
                    is EarlyFrame.Settings -> {
                        val (settings) = earlyFrame
                        // NOTE: if ever issues, we might need to do something locally with settings as well
                        return Poll.Ready(Result.Ok(if ((!settings.flags.isAck())) (settings) else null))
                    }
                    // NOTE: this can cause issues in case regular logic would also send a windows update soon afterwards
                    is EarlyFrame.WindowUpdate -> {
                        val (windowUpdate) = earlyFrame
                        trace("replay: increment h2 window update size w/ {}", windowUpdate.sizeIncrement)
                        when (val matchVal2 = (me1).deref().actions.recv.setTargetConnectionWindow(windowUpdate.sizeIncrement, (me1).deref().actions.task)) {
                            is Result.Err -> {
                                val reason = matchVal2.errValue()
                                debug("h2 streams: failed to replay window update (set_target_connection_window): reason = {reason}; go away")
                                return Poll.Ready(Result.Err(Error.libraryGoAway(reason)))
                            }
                            else -> {}
                        }
                        return Poll.Ready(Result.Ok(null))
                    }
                }
            Poll.Ready(run {
                val matchVal3 = dst.buffer(frame)
                when (matchVal3) { is Result.Ok<*, *> -> {
                    Result.Ok(null)
                }; is Result.Err<*, *> -> {
                    val err = matchVal3.errValue()
                    Result.Err(err.into())
                } }
            })
        }
    }
}

public fun <Poll, B, P> Streams<B, P, Poll>.clearExpiredResetStreams() where B : Buf, P : Peer<Poll> {
    val me = this.inner.lock()
    val me1 = me.deref()
    (me1).deref().actions.recv.clearExpiredResetStreams((me1).deref().store, (me1).deref().counts)
}

public fun <Poll, B, P, T> Streams<B, P, Poll>.pollComplete(cx: Context, dst: Codec<T, Prioritized<B>>): Poll<Result<Unit, Error>> where B : Buf, P : Peer<Poll>, T : AsyncWrite {
    val me = this.inner.lock()
    return me.deref().pollComplete(this.sendBuffer, cx, dst)
}

public fun <Poll, B, P> Streams<B, P, Poll>.applyRemoteSettings(frame: Settings, isInitial: Boolean): Result<Unit, Error> where B : Buf, P : Peer<Poll> {
    val me = this.inner.lock()
    val me1 = me.deref()
    val sendBuffer = this.sendBuffer.inner.lock()
    val sendBuffer1 = sendBuffer.deref()
    (me1).deref().counts.applyRemoteSettings(frame, isInitial)
    when (val tryResult = (me1).deref().actions.send.applyRemoteSettings(frame, sendBuffer1, (me1).deref().store, (me1).deref().counts, (me1).deref().actions.task)) {
        is Result.Ok<*, *> -> tryResult.okValue()
        is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue())
    }
    return Result.Ok<Unit, Error>(Unit)
}

public fun <Poll, B, P> Streams<B, P, Poll>.recordRemoteSettings(frame: Settings) where B : Buf, P : Peer<Poll> {
    val me = this.inner.lock()
    (me).deref().earlyFrameCtx.recordSettingsFrame(frame)
}

public fun <Poll, B, P> Streams<B, P, Poll>.applyLocalSettings(frame: Settings, ack: Settings): Result<Unit, Error> where B : Buf, P : Peer<Poll> {
    val me = this.inner.lock()
    (me).deref().earlyFrameCtx.recordSettingsFrame(ack)
    val me1 = me.deref()
    return (me1).deref().actions.recv.applyLocalSettings(frame, (me1).deref().store)
}

public fun <Poll, B, P> Streams<B, P, Poll>.sendRequest(request: Request<Unit>, endOfStream: Boolean, pending: OpaqueStreamRef?): Result<Pair<StreamRef<B>, Boolean>, io.github.kotlinmania.ramahttpcore.h2.error.Error> where B : Buf, P : Peer<Poll> {
    val protocol = request.extensionsMut().get<Protocol>()
    // Note: There is a hazard with assigning a stream ID before the
    // prioritize layer. If prioritization reorders new streams, this
    // implicitly closes the earlier stream IDs.
    //
    // See: hyperium/h2#11
    val me = this.inner.lock()
    val me1 = me.deref()
    var sendBuffer = this.sendBuffer.inner.lock()
    val sendBuffer1 = sendBuffer.deref()
    when (val tryResult = (me1).deref().actions.ensureNoConnError()) {
        is Result.Ok<*, *> -> tryResult.okValue()
        is Result.Err<*, *> -> return Result.Err<Pair<StreamRef<B>, Boolean>, io.github.kotlinmania.ramahttpcore.h2.error.Error>(io.github.kotlinmania.ramahttpcore.h2.error.Error.from(tryResult.errValue()))
    }
    when (val tryResult = (me1).deref().actions.send.ensureNextStreamId()) {
        is Result.Ok<*, *> -> tryResult.okValue()
        is Result.Err<*, *> -> return Result.Err<Pair<StreamRef<B>, Boolean>, io.github.kotlinmania.ramahttpcore.h2.error.Error>(io.github.kotlinmania.ramahttpcore.h2.error.Error.from(tryResult.errValue()))
    }
    // The `pending` argument is provided by the `Client`, and holds
    // a store `Key` of a `Stream` that may have been not been opened
    // yet.
    //
    // If that stream is still pending, the Client isn't allowed to
    // queue up another pending stream. They should use `pollReady`.
    run {
        val matchVal = pending
        if (matchVal != null) {
            val stream = matchVal
            if ((me1).deref().store.resolve(stream.key).isPendingOpen) {
                return Result.Err<Pair<StreamRef<B>, Boolean>, io.github.kotlinmania.ramahttpcore.h2.error.Error>(io.github.kotlinmania.ramahttpcore.h2.error.Error.from(UserError.Rejected))
            } else {}
        } else {}
    }
    if ((me1).deref().counts.peer().isServer()) {
        // Servers cannot open streams. PushPromise must first be reserved.
        return Result.Err<Pair<StreamRef<B>, Boolean>, io.github.kotlinmania.ramahttpcore.h2.error.Error>(io.github.kotlinmania.ramahttpcore.h2.error.Error.from(UserError.UnexpectedFrameType))
    }
    // Note: with a bit of trickery we can perhaps in future
    // do better than just cloning here...
    val requestHeaders = request.headers().clone()
    val requestHeaders1 = Http1HeaderMap.new(requestHeaders, request.extensions())
    request.extensionsMut().insert(RequestHeaders.from(requestHeaders1))
    val streamId = when (val tryResult = (me1).deref().actions.send.open()) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Pair<StreamRef<B>, Boolean>, io.github.kotlinmania.ramahttpcore.h2.error.Error>(io.github.kotlinmania.ramahttpcore.h2.error.Error.from(tryResult.errValue())) }
    // Convert the message
    val isContentLengthHead = request.method() == Method.HEAD
    val (headers, extensions) = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.client.Peer.convertSendMessage(streamId, request, protocol, endOfStream, (me1).deref().headersPseudoOrder, null)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Pair<StreamRef<B>, Boolean>, io.github.kotlinmania.ramahttpcore.h2.error.Error>(tryResult.errValue()) }
    var stream1 =
        when (val tryResult = Stream.tryNew(streamId, (me1).deref().actions.send.initWindowSz(), (me1).deref().actions.recv.initWindowSz(), extensions).mapErr({ err ->
            warn("failed to create stream for id {stream_id:?} in send_request: {err}; library GO AWAY")
            Error.libraryGoAway(err)
        })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Pair<StreamRef<B>, Boolean>, io.github.kotlinmania.ramahttpcore.h2.error.Error>(tryResult.errValue()) }
    if (isContentLengthHead) {
        stream1.contentLength = ContentLength.Head
    }
    val stream2 = (me1).deref().store.insert(stream1.id, stream1)
    val sent = (me1).deref().actions.send.sendHeaders(headers, sendBuffer1, stream2, (me1).deref().counts, (me1).deref().actions.task)
    // sendHeaders can return a UserError, if it does,
    // we should forget about this stream.
    if (sent is Result.Err) {
        val err = sent.errValue()
        stream2.unlink()
        stream2.remove()
        return Result.Err<Pair<StreamRef<B>, Boolean>, io.github.kotlinmania.ramahttpcore.h2.error.Error>(io.github.kotlinmania.ramahttpcore.h2.error.Error.from(err))
    }
    // Given that the stream has been initialized, it should not be in the
    // closed state.
    check(!stream2.state.isClosed())
    // Note: ideally, OpaqueStreamRefs.new would do this, but we're holding
    // the lock, so it can't.
    (me1).deref().refs += 1
    val isFull = (me1).deref().counts.nextSendStreamWillReachCapacity()
    return Result.Ok<Pair<StreamRef<B>, Boolean>, io.github.kotlinmania.ramahttpcore.h2.error.Error>(Pair(StreamRef(opaque = OpaqueStreamRef.new(this.inner.clone(), stream2), sendBuffer = this.sendBuffer.clone()), isFull))
}

public fun <Poll, B, P> Streams<B, P, Poll>.isExtendedConnectProtocolEnabled(): Boolean where B : Buf, P : Peer<Poll> = (this.inner.lock()).deref().actions.send.isExtendedConnectProtocolEnabled()

public fun <Poll, B, P> Streams<B, P, Poll>.currentMaxSendStreams(): Int where B : Buf, P : Peer<Poll> {
    val me = this.inner.lock()
    return (me).deref().counts.maxSendStreams()
}

public fun <Poll, B, P> Streams<B, P, Poll>.currentMaxRecvStreams(): Int where B : Buf, P : Peer<Poll> {
    val me = this.inner.lock()
    return (me).deref().counts.maxRecvStreams()
}

public fun <B> Streams<B, io.github.kotlinmania.ramahttpcore.h2.client.Peer, Poll>.pollPendingOpen(cx: Context, pending: OpaqueStreamRef?): Poll<Result<Unit, io.github.kotlinmania.ramahttpcore.h2.error.Error>> where B : Buf {
    val me = this.inner.lock()
    val me1 = me.deref()
    when (val tryResult = (me1).deref().actions.ensureNoConnError()) {
        is Result.Ok<*, *> -> tryResult.okValue()
        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
    }
    when (val tryResult = (me1).deref().actions.send.ensureNextStreamId()) {
        is Result.Ok<*, *> -> tryResult.okValue()
        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
    }
    if (pending != null) {
        val pending1 = pending
        val stream = (me1).deref().store.resolve(pending1.key)
        trace("poll_pending_open; stream = {:?}", stream.isPendingOpen)
        if (stream.isPendingOpen) {
            stream.deref().waitSend(cx)
            return Poll.Pending
        }
    }
    return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
}

public fun <B> StreamRef<B>.sendData(data: B, endStream: Boolean): Result<Unit, UserError> where B : Buf {
    val me = this.opaque.inner.lock()
    val me1 = me.deref()
    val stream = (me1).deref().store.resolve(this.opaque.key)
    val actions = (me1).deref().actions
    val sendBuffer = this.sendBuffer.inner.lock()
    val sendBuffer1 = sendBuffer.deref()
    return (me1).deref().counts.transition(stream, { counts, stream1 ->
        // Create the data frame
        var frame = Data.new(stream1.id, data)
        frame.setEndStream(endStream)
        // Send the data frame
        actions.send.sendData(frame, sendBuffer1, stream1, counts, actions.task)
    })
}

// Note: Move back in fn above
internal fun dropStreamRef(inner: Mutex<Inner>, key: Key) {
    val me = inner.lock()
    val me1 = me.deref()
    (me1).deref().refs -= 1
    val stream = (me1).deref().store.resolve(key)
    trace("drop_stream_ref; stream={:?}", stream)
    // decrement the stream's ref count by 1.
    stream.deref().refDec()
    val actions = (me1).deref().actions
    // If the stream is not referenced and it is already
    // closed (does not have to go through logic below
    // of canceling the stream), we should notify the task
    // (connection) so that it can close properly
    if (stream.refCount == 0) {
        if (stream.deref().isClosed()) {
            run {
                val matchVal = actions.task.also { actions.task = null }
                if (matchVal != null) {
                    val task = matchVal
                    task.wake()
                } else {}
            }
        } else {}
    } else {}
    (me1).deref().counts.transition(stream, { counts, stream1 ->
        maybeCancel(stream1, actions, counts)
        if (stream1.refCount == 0) {
            // Release any recv window back to connection, no one can access
            // it anymore.
            actions.recv.releaseClosedCapacity(stream1, actions.task)
            // We won't be able to reach our push promises anymore
            val ppp = stream1.pendingPushPromises.take()
            while (true) {
                val matchVal1 = ppp.pop(stream1.storeMut())
                if (matchVal1 == null) break
                val promise = matchVal1
                counts.transition(promise, { counts1, stream2 ->
                    maybeCancel(stream2, actions, counts1)
                })
            }
        }
    })
}

internal fun maybeCancel(stream: Ptr, actions: Actions, counts: Counts) {
    if (stream.deref().isCanceledInterest()) {
        // Server is allowed to early respond without fully consuming the client input stream
        // But per the RFC, must send a RST_STREAM(NO_ERROR) in such cases. https://www.rfc-editor.org/rfc/rfc7540#section-8.1
        // Some other http2 implementation may interpret other error code as fatal if not respected (i.e: nginx https://trac.nginx.org/nginx/ticket/2376)
        val reason =
            if (counts.peer().isServer() && stream.state.isSendClosed() && stream.state.isRecvStreaming()) {
                Reason.NO_ERROR
            } else {
                Reason.CANCEL
            }
        actions.send.scheduleImplicitReset(stream, reason, counts, actions.task)
        actions.recv.enqueueResetExpiration(stream, counts)
    }
}
