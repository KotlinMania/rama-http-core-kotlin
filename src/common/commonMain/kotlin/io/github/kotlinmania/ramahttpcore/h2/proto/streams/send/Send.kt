// port-lint: source h2/proto/streams/send.rs
package io.github.kotlinmania.ramahttpcore.h2.proto.streams.send

import io.github.kotlinmania.ramacore.bytes.Buf
import io.github.kotlinmania.ramacore.telemetry.tracing.debug
import io.github.kotlinmania.ramacore.telemetry.tracing.trace
import io.github.kotlinmania.ramahttpcore.h2.codec.Codec
import io.github.kotlinmania.ramahttpcore.h2.codec.error.UserError
import io.github.kotlinmania.ramahttpcore.h2.proto.WindowSize
import io.github.kotlinmania.ramahttpcore.h2.proto.error.Error
import io.github.kotlinmania.ramahttpcore.h2.proto.error.Initiator
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.Config
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.Frame
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.buffer.Buffer
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.counts.Counts
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.prioritize.Prioritize
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.prioritize.Prioritized
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.store.Ptr
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.store.Store
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.stream.Stream
import io.github.kotlinmania.ramahttptypes.HeaderMap
import io.github.kotlinmania.ramahttptypes.header.Connection
import io.github.kotlinmania.ramahttptypes.header.TE
import io.github.kotlinmania.ramahttptypes.header.TRANSFER_ENCODING
import io.github.kotlinmania.ramahttptypes.header.UPGRADE
import io.github.kotlinmania.ramahttptypes.proto.h2.frame
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Data
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Headers
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.PushPromise
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reset
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Settings
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.StreamId
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.StreamIdOverflow
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.WindowUpdate
import io.github.kotlinmania.rustlang.core.cmp.Ordering
import io.github.kotlinmania.rustlang.core.cmp.cmp
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.task.wake.Waker
import io.github.kotlinmania.tokio.io.AsyncWrite

/**
 * Manages state transitions related to outbound frames.
 */
public open class Send internal constructor(
    nextStreamIdCtorArg: Result<StreamId, StreamIdOverflow>,
    /**
     * Any streams with a higher ID are ignored.
     *
     * This starts as MAX, but is lowered when a GOAWAY is received.
     *
     * > After sending a GOAWAY frame, the sender can discard frames for
     * > streams initiated by the receiver with identifiers higher than
     * > the identified last stream.
     */
    public var maxStreamId: StreamId,
    /**
     * Initial window size of locally initiated streams
     */
    internal var initWindowSz: WindowSize,
    /**
     * Prioritization layer
     */
    public var prioritize: Prioritize,
    public var isPushEnabled: Boolean,
    /**
     * If extended connect protocol is enabled.
     */
    internal var isExtendedConnectProtocolEnabled: Boolean,
) {
    /**
     * Stream identifier to use for next initialized stream.
     */
    public var nextStreamId: Result<StreamId, StreamIdOverflow> = nextStreamIdCtorArg
        internal set

    override fun toString(): String = "Send(nextStreamId=$nextStreamId, maxStreamId=$maxStreamId, initWindowSz=$initWindowSz, prioritize=$prioritize, isPushEnabled=$isPushEnabled, isExtendedConnectProtocolEnabled=$isExtendedConnectProtocolEnabled)"

    /**
     * Returns the initial send window size
     */
    public open fun initWindowSz(): WindowSize = this.initWindowSz

    public open fun open(): Result<StreamId, UserError> {
        val streamId = when (val tryResult = this.ensureNextStreamId()) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<StreamId, UserError>(tryResult.errValue()) }
        this.nextStreamId = streamId.nextId()
        return Result.Ok<StreamId, UserError>(streamId)
    }

    public open fun reserveLocal(): Result<StreamId, UserError> {
        val streamId = when (val tryResult = this.ensureNextStreamId()) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<StreamId, UserError>(tryResult.errValue()) }
        this.nextStreamId = streamId.nextId()
        return Result.Ok<StreamId, UserError>(streamId)
    }

    public open fun <B> sendPushPromise(frame: PushPromise, buffer: Buffer<Frame<B>>, stream: Ptr, task: Waker?): Result<Unit, UserError> {
        if (!this.isPushEnabled) {
            return Result.Err<Unit, UserError>(UserError.PeerDisabledServerPush)
        }
        trace("send_push_promise; frame={:?}; init_window={:?}", frame, this.initWindowSz)
        when (val tryResult = Send.checkHeaders(frame.fields())) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Unit, UserError>(tryResult.errValue())
        }
        // Queue the frame for sending
        this.prioritize.queueFrame(frame.into(), buffer, stream, task)
        return Result.Ok<Unit, UserError>(Unit)
    }

    public open fun <B> sendHeaders(frame: Headers, buffer: Buffer<Frame<B>>, stream: Ptr, counts: Counts, task: Waker?): Result<Unit, UserError> {
        var task1 = task
        when (val tryResult = Send.checkHeaders(frame.fields())) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Unit, UserError>(tryResult.errValue())
        }
        val endStream = frame.isEndStream()
        // Update the state
        when (val tryResult = stream.state.sendOpen(endStream)) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Unit, UserError>(tryResult.errValue())
        }
        var pendingOpen = false
        if (counts.peer().isLocalInit(frame.streamId()) && !stream.isPendingPush) {
            this.prioritize.queueOpen(stream)
            pendingOpen = true
        }
        trace("send_headers; frame={:?}; init_window={:?}", frame, this.initWindowSz)
        // Queue the frame for sending
        //
        // This call expects that, since new streams are in the open queue, new
        // streams won't be pushed on pendingSend.
        this.prioritize.queueFrame(frame.into(), buffer, stream, task1)
        // Need to notify the connection when pushing onto pendingOpen since
        // queueFrame only notifies for pendingSend.
        if (pendingOpen) {
            run {
                val matchVal = task1.also { task1 = null }
                if (matchVal != null) {
                    val task2 = matchVal
                    task2.wake()
                } else {}
            }
        } else {}
        return Result.Ok<Unit, UserError>(Unit)
    }

    /**
     * Send interim informational headers (1xx responses) without changing stream state.
     * This allows multiple interim informational responses to be sent before the final response.
     */
    public open fun <B> sendInterimInformationalHeaders(frame: Headers, buffer: Buffer<Frame<B>>, stream: Ptr, counts: Counts, task: Waker?): Result<Unit, UserError> {
        trace("send_interim_informational_headers; frame={frame:?}; stream_id={:?}", frame.streamId())
        // Validate headers
        when (val tryResult = Send.checkHeaders(frame.fields())) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Unit, UserError>(tryResult.errValue())
        }
        check(frame.isInformational()) { "Frame must be informational (1xx status code) at this point. Validation should happen at the public API boundary." }
        check(!frame.isEndStream()) { "Informational frames must not have end_stream flag set. Validation should happen at the internal send informational header streams." }
        // Queue the frame for sending WITHOUT changing stream state
        // This is the key difference from sendHeaders - we don't call stream.state.sendOpen()
        this.prioritize.queueFrame(frame.into(), buffer, stream, task)
        return Result.Ok<Unit, UserError>(Unit)
    }

    /**
     * Send an explicit RST_STREAM frame
     */
    public open fun <B> sendReset(reason: Reason, initiator: Initiator, buffer: Buffer<Frame<B>>, stream: Ptr, counts: Counts, task: Waker?) {
        val isReset = stream.state.isReset()
        val isClosed = stream.state.isClosed()
        val isEmpty = stream.pendingSend.isEmpty()
        val streamId = stream.id
        trace("send_reset(..., reason={:?}, initiator={:?}, stream={:?}, ..., is_reset={:?}; is_closed={:?}; pending_send.is_empty={:?}; state={:?} ", reason, initiator, streamId, isReset, isClosed, isEmpty, stream.state)
        if (isReset) {
            // Don't double reset
            trace(" -> not sending RST_STREAM ({:?} is already reset)", streamId)
            return
        }
        // Transition the state to reset no matter what.
        stream.setReset(reason, initiator)
        // If closed AND the send queue is flushed, then the stream cannot be
        // reset explicitly, either. Implicit resets can still be queued.
        if (isClosed && isEmpty) {
            trace(" -> not sending explicit RST_STREAM ({:?} was closed and send queue was flushed)", streamId)
            return
        }
        // Clear all pending outbound frames.
        // Note that we don't call `self.recvErr` because we want to enqueue
        // the reset frame before transitioning the stream inside
        // `reclaimAllCapacity`.
        this.prioritize.clearQueue(buffer, stream)
        val frame = Reset.new(stream.id, reason)
        trace("send_reset -- queueing; frame={:?}", frame)
        this.prioritize.queueFrame(frame.into(), buffer, stream, task)
        this.prioritize.reclaimAllCapacity(stream, counts)
    }

    public open fun scheduleImplicitReset(stream: Ptr, reason: Reason, counts: Counts, task: Waker?) {
        if (stream.state.isClosed()) {
            // Stream is already closed, nothing more to do
            return
        }
        stream.state.setScheduledReset(reason)
        this.prioritize.reclaimReservedCapacity(stream, counts)
        this.prioritize.scheduleSend(stream, task)
    }

    public open fun <B> sendData(frame: Data<B>, buffer: Buffer<Frame<B>>, stream: Ptr, counts: Counts, task: Waker?): Result<Unit, UserError> where B : Buf = this.prioritize.sendData(frame, buffer, stream, counts, task)

    public open fun <B> sendTrailers(frame: Headers, buffer: Buffer<Frame<B>>, stream: Ptr, counts: Counts, task: Waker?): Result<Unit, UserError> {
        // Note: Should this logic be moved into state.rs?
        if (!stream.state.isSendStreaming()) {
            return Result.Err<Unit, UserError>(UserError.UnexpectedFrameType)
        }
        stream.state.sendClose()
        trace("send_trailers -- queuing; frame={:?}", frame)
        this.prioritize.queueFrame(frame.into(), buffer, stream, task)
        // Release any excess capacity
        this.prioritize.reserveCapacity(0u, stream, counts)
        return Result.Ok<Unit, UserError>(Unit)
    }

    public open fun <T, B> pollComplete(cx: Context, buffer: Buffer<Frame<B>>, store: Store, counts: Counts, dst: Codec<T, Prioritized<B>>): Poll<Result<Unit, Error>> where T : AsyncWrite, B : Buf = this.prioritize.pollComplete(cx, buffer, store, counts, dst)

    /**
     * Request capacity to send data
     */
    public open fun reserveCapacity(capacity: WindowSize, stream: Ptr, counts: Counts) {
        this.prioritize.reserveCapacity(capacity, stream, counts)
    }

    public open fun pollCapacity(cx: Context, stream: Ptr): Poll<Result<WindowSize, UserError>?> {
        if (!stream.state.isSendStreaming()) {
            return Poll.Ready(null)
        }
        if (!stream.sendCapacityInc) {
            stream.deref().waitSend(cx)
            return Poll.Pending
        }
        stream.sendCapacityInc = false
        return Poll.Ready(Result.Ok(this.capacity(stream)))
    }

    /**
     * Current available stream send capacity
     */
    public open fun capacity(stream: Ptr): WindowSize = stream.deref().capacity(this.prioritize.maxBufferSize())

    public open fun pollReset(cx: Context, stream: Stream, mode: PollReset): Poll<Result<Reason, io.github.kotlinmania.ramahttpcore.h2.error.Error>> {
        return when (val matchVal = when (val tryResult = stream.state.ensureReason(mode)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }) {
            null -> {
                stream.waitSend(cx)
                Poll.Pending
            }
            else -> {
                val reason = matchVal
                Poll.Ready(Result.Ok(reason))
            }
        }
    }

    public open fun recvConnectionWindowUpdate(frame: WindowUpdate, store: Store, counts: Counts): Result<Unit, Reason> = this.prioritize.recvConnectionWindowUpdate(frame.sizeIncrement, store, counts)

    public open fun <B> recvStreamWindowUpdate(sz: WindowSize, buffer: Buffer<Frame<B>>, stream: Ptr, counts: Counts, task: Waker?): Result<Unit, Reason> {
        when (val matchVal = this.prioritize.recvStreamWindowUpdate(sz, stream)) {
            is Result.Err -> {
                val e = matchVal.errValue()
                debug("recv_stream_window_update !!; err={:?}", e)
                this.sendReset(Reason.FLOW_CONTROL_ERROR, Initiator.Library, buffer, stream, counts, task)
                return Result.Err<Unit, Reason>(e)
            }
            else -> {}
        }
        return Result.Ok<Unit, Reason>(Unit)
    }

    public open fun recvGoAway(lastStreamId: StreamId): Result<Unit, Error> {
        if (lastStreamId > this.maxStreamId) {
            debug("connection error PROTOCOL_ERROR -- {};", "recv_go_away: last_stream_id ($lastStreamId) > max_stream_id (${this.maxStreamId})")
            return Result.Err<Unit, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
        }
        this.maxStreamId = lastStreamId
        return Result.Ok<Unit, Error>(Unit)
    }

    public open fun <B> handleError(buffer: Buffer<Frame<B>>, stream: Ptr, counts: Counts) {
        // Clear all pending outbound frames
        this.prioritize.clearQueue(buffer, stream)
        this.prioritize.reclaimAllCapacity(stream, counts)
    }

    public open fun <B> applyRemoteSettings(settings: Settings, buffer: Buffer<Frame<B>>, store: Store, counts: Counts, task: Waker?): Result<Unit, Error> {
        when (val matchVal = settings.config.enableConnectProtocol.map({ v -> v != 0 })) {
            null -> {}
            else -> {
                val value = matchVal
                this.isExtendedConnectProtocolEnabled = value
            }
        }
        // Applies an update to the remote endpoint's initial window size.
        //
        // Per RFC 7540 §6.9.2:
        //
        // In addition to changing the flow-control window for streams that are
        // not yet active, a SETTINGS frame can alter the initial flow-control
        // window size for streams with active flow-control windows (that is,
        // streams in the "open" or "half-closed (remote)" state). When the
        // value of SETTINGS_INITIAL_WINDOW_SIZE changes, a receiver MUST adjust
        // the size of all stream flow-control windows that it maintains by the
        // difference between the new value and the old value.
        //
        // A change to `SETTINGS_INITIAL_WINDOW_SIZE` can cause the available
        // space in a flow-control window to become negative. A sender MUST
        // track the negative flow-control window and MUST NOT send new
        // flow-controlled frames until it receives WINDOW_UPDATE frames that
        // cause the flow-control window to become positive.
        when (val matchVal1 = settings.config.initialWindowSize) {
            null -> {}
            else -> {
                val value1 = matchVal1
                val oldVal = this.initWindowSz
                this.initWindowSz = value1
                when (value1.cmp(oldVal)) {
                    Ordering.Less -> {
                        // We must decrease the (remote) window on every open stream.
                        val dec = oldVal - value1
                        trace("decrementing all windows; dec={}", dec)
                        var totalReclaimed = 0
                        when (val tryResult = store.tryForEach(
                            closure@{ stream ->
                                val stream1 = stream
                                if (stream1.state.isSendClosed() && stream1.bufferedSendData == 0) {
                                    trace("skipping send-closed stream; id={:?}; flow={:?}", stream1.id, stream1.sendFlow)
                                    return@closure Result.Ok<Unit, Error>(Unit)
                                }
                                trace("decrementing stream window; id={:?}; decr={}; flow={:?}", stream1.id, dec, stream1.sendFlow)
                                // Note: this decrement can underflow based on received frames!
                                when (val tryResult = stream1.sendFlow.decSendWindow(dec).mapErr({ Error.libraryGoAway(it) })) {
                                    is Result.Ok<*, *> -> tryResult.okValue()
                                    is Result.Err<*, *> -> return@closure Result.Err<Unit, Error>(tryResult.errValue())
                                }
                                // It's possible that decreasing the window causes
                                // `windowSize` (the stream-specific window) to fall below
                                // `available` (the portion of the connection-level window
                                // that we have allocated to the stream).
                                // In this case, we should take that excess allocation away
                                // and reassign it to other streams.
                                val windowSize = stream1.sendFlow.windowSize()
                                val available = stream1.sendFlow.available().asSize()
                                val reclaimed =
                                    if (available > windowSize) {
                                        // Drop down to `windowSize`.
                                        val reclaim = available - windowSize
                                        when (val tryResult = stream1.sendFlow.claimCapacity(reclaim).mapErr({ Error.libraryGoAway(it) })) {
                                            is Result.Ok<*, *> -> tryResult.okValue()
                                            is Result.Err<*, *> -> return@closure Result.Err<Unit, Error>(tryResult.errValue())
                                        }
                                        totalReclaimed += reclaim
                                        reclaim
                                    } else {
                                        0
                                    }
                                trace("decremented stream window; id={:?}; decr={}; reclaimed={}; flow={:?}", stream1.id, dec, reclaimed, stream1.sendFlow)
                                // Note: Should this notify the producer when the capacity
                                // of a stream is reduced? Maybe it should if the capacity
                                // is reduced to zero, allowing the producer to stop work.
                                Result.Ok<Any?, Error>(Unit)
                            },
                        )) {
                            is Result.Ok<*, *> -> tryResult.okValue()
                            is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue())
                        }
                        this.prioritize.assignConnectionCapacity(totalReclaimed, store, counts)
                    }
                    Ordering.Greater -> {
                        val inc = value1 - oldVal
                        when (val tryResult = store.tryForEach({ stream ->
                            this.recvStreamWindowUpdate(inc, buffer, stream, counts, task).mapErr({ Error.libraryGoAway(it) })
                        })) {
                            is Result.Ok<*, *> -> tryResult.okValue()
                            is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue())
                        }
                    }
                    Ordering.Equal -> Unit
                }
            }
        }
        when (val matchVal2 = settings.config.enablePush.map({ v -> v != 0 })) {
            null -> {}
            else -> {
                val value2 = matchVal2
                this.isPushEnabled = value2
            }
        }
        return Result.Ok<Unit, Error>(Unit)
    }

    public open fun clearQueues(store: Store, counts: Counts) {
        this.prioritize.clearPendingCapacity(store, counts)
        this.prioritize.clearPendingSend(store, counts)
        this.prioritize.clearPendingOpen(store, counts)
    }

    public open fun ensureNotIdle(id: StreamId): Result<Unit, Reason> {
        run {
            val matchVal = this.nextStreamId
            if (matchVal is Result.Ok) {
                val next = matchVal.okValue()
                if (id >= next) {
                    return Result.Err<Unit, Reason>(Reason.PROTOCOL_ERROR)
                } else {}
            } else {}
        }
        // if nextStreamId is overflowed, that's ok.
        return Result.Ok<Unit, Reason>(Unit)
    }

    public open fun ensureNextStreamId(): Result<StreamId, UserError> = this.nextStreamId.mapErr({ UserError.OverflowedStreamId })

    public open fun peekNextId(): StreamId? = this.nextStreamId.ok()

    public open fun mayHaveCreatedStream(id: StreamId): Boolean =
        when (val matchVal = this.nextStreamId) {
            is Result.Ok -> {
                val nextId = matchVal.okValue()
                // Peer.isLocalInit should have been called beforehand
                check(id.isServerInitiated() == nextId.isServerInitiated())
                id < nextId
            }
            else -> {
                true
            }
        }

    public open fun maybeResetNextStreamId(id: StreamId) {
        when (val matchVal = this.nextStreamId) {
            is Result.Ok -> {
                val nextId = matchVal.okValue()
                // Peer.isLocalInit should have been called beforehand
                check(id.isServerInitiated() == nextId.isServerInitiated())
                if (id >= nextId) {
                    this.nextStreamId = id.nextId()
                }
            }
            else -> {}
        }
    }

    public open fun isExtendedConnectProtocolEnabled(): Boolean = this.isExtendedConnectProtocolEnabled

    public companion object {
        public operator fun invoke(
            nextStreamId: Result<StreamId, StreamIdOverflow>,
            maxStreamId: StreamId,
            initWindowSz: WindowSize,
            prioritize: Prioritize,
            isPushEnabled: Boolean,
            isExtendedConnectProtocolEnabled: Boolean,
        ): Send = Send(
            nextStreamIdCtorArg = nextStreamId,
            maxStreamId = maxStreamId,
            initWindowSz = initWindowSz,
            prioritize = prioritize,
            isPushEnabled = isPushEnabled,
            isExtendedConnectProtocolEnabled = isExtendedConnectProtocolEnabled,
        )

        /**
         * Create a new `Send`
         */
        public fun tryNew(config: Config): Result<Send, Error> {
            return Result.Ok<Send, Error>(Send(initWindowSz = config.remoteInitWindowSz, maxStreamId = StreamId.MAX, nextStreamId = Result.Ok<StreamId, StreamIdOverflow>(config.localNextStreamId), prioritize = when (val tryResult = Prioritize.tryNew(config)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Send, Error>(tryResult.errValue()) }, isPushEnabled = true, isExtendedConnectProtocolEnabled = false))
        }

        public fun checkHeaders(fields: HeaderMap): Result<Unit, UserError> {
            // 8.1.2.2. Connection-Specific Header Fields
            if (fields.containsKey(Connection) || fields.containsKey(TRANSFER_ENCODING) || fields.containsKey(UPGRADE) || fields.containsKey("keep-alive") || fields.containsKey("proxy-connection")) {
                debug("illegal connection-specific headers found")
                return Result.Err<Unit, UserError>(UserError.MalformedHeaders)
            } else run {
                val matchVal = fields.get(TE)
                if (matchVal != null) {
                    val te = matchVal
                    if (te != "trailers") {
                        debug("illegal connection-specific headers found")
                        return Result.Err<Unit, UserError>(UserError.MalformedHeaders)
                    } else {}
                } else {}
            }
            return Result.Ok<Unit, UserError>(Unit)
        }
    }
}

/**
 * A value to detect which public API has called `pollReset`.
 */
public sealed class PollReset {
    public data object AwaitingHeaders : PollReset()
    public data object Streaming : PollReset()

    private fun kmDiscriminant(): Int =
        when (this) {
            AwaitingHeaders -> 0
            Streaming -> 1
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
