// port-lint: source h2/proto/streams/prioritize.rs
package io.github.kotlinmania.ramahttpcore.h2.proto.streams.prioritize

import io.github.kotlinmania.frame.Data
import io.github.kotlinmania.frame.Reset
import io.github.kotlinmania.ramacore.bytes.buf.Take
import io.github.kotlinmania.ramacore.telemetry.traceSpan
import io.github.kotlinmania.ramacore.telemetry.tracing
import io.github.kotlinmania.ramacore.telemetry.tracing.trace
import io.github.kotlinmania.ramahttpcore.h2.codec.Codec
import io.github.kotlinmania.ramahttpcore.h2.codec.buffer
import io.github.kotlinmania.ramahttpcore.h2.codec.error.UserError
import io.github.kotlinmania.ramahttpcore.h2.codec.flush
import io.github.kotlinmania.ramahttpcore.h2.codec.pollReady
import io.github.kotlinmania.ramahttpcore.h2.proto.MAX_WINDOW_SIZE
import io.github.kotlinmania.ramahttpcore.h2.proto.WindowSize
import io.github.kotlinmania.ramahttpcore.h2.proto.error.Error
import io.github.kotlinmania.ramahttpcore.h2.proto.error.Initiator
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.Config
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.buffer.Buffer
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.counts.Counts
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.flowcontrol.FlowControl
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.store.Key
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.store.Ptr
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.store.Queue
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.store.Resolve
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.store.Store
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.stream.NextOpen
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.stream.NextSend
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.stream.NextSendCapacity
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.streams.sendData
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason
import io.github.kotlinmania.rustlang.core.cmp.Ordering
import io.github.kotlinmania.rustlang.core.cmp.min
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.io.ioslice.IoSlice
import io.github.kotlinmania.rustlang.core.mem.kmCompareValues
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.task.wake.Waker

/**
 * # Warning
 *
 * Queued streams are ordered by stream ID, as we need to ensure that
 * lower-numbered streams are sent headers before higher-numbered ones.
 * This is because "idle" stream IDs – those which have been initiated but
 * have yet to receive frames – will be implicitly closed on receipt of a
 * frame on a higher stream ID. If these queues was not ordered by stream
 * IDs, some mechanism would be necessary to ensure that the lowest-numbered]
 * idle stream is opened first.
 */
public open class Prioritize internal constructor(
    pendingSendCtorArg: Queue<NextSend>,
    pendingCapacityCtorArg: Queue<NextSendCapacity>,
    pendingOpenCtorArg: Queue<NextOpen>,
    /**
     * Connection level flow control governing sent data
     */
    public var flow: FlowControl,
    /**
     * Stream ID of the last stream opened.
     */
    public var lastOpenedId: StreamId,
    /**
     * What `DATA` frame is currently being sent in the codec.
     */
    public var inFlightDataFrame: InFlightData,
    /**
     * The maximum amount of bytes a stream should buffer.
     */
    internal var maxBufferSize: UInt,
) {
    /**
     * Queue of streams waiting for socket capacity to send a frame.
     */
    public var pendingSend: Queue<NextSend> = pendingSendCtorArg
        internal set

    /**
     * Queue of streams waiting for window capacity to produce data.
     */
    public var pendingCapacity: Queue<NextSendCapacity> = pendingCapacityCtorArg
        internal set

    /**
     * Streams waiting for capacity due to max concurrency
     *
     * The `SendRequest` handle is `Clone`. This enables initiating requests
     * from many tasks. However, offering this capability while supporting
     * backpressure at some level is tricky. If there are many `SendRequest`
     * handles and a single stream becomes available, which handle gets
     * assigned that stream? Maybe that handle is no longer ready to send a
     * request.
     *
     * The strategy used is to allow each `SendRequest` handle one buffered
     * request. A `SendRequest` handle is ready to send a request if it has no
     * associated buffered requests. This is the same strategy as `mpsc` in the
     * futures library.
     */
    public var pendingOpen: Queue<NextOpen> = pendingOpenCtorArg
        internal set

    override fun toString(): String = "Prioritize(pendingSend=$pendingSend, pendingCapacity=$pendingCapacity, pendingOpen=$pendingOpen, flow=$flow, lastOpenedId=$lastOpenedId, inFlightDataFrame=$inFlightDataFrame, maxBufferSize=$maxBufferSize)"

    // ===== impl Prioritize =====
    public open fun maxBufferSize(): UInt = this.maxBufferSize

    /**
     * Queue a frame to be sent to the remote
     */
    public open fun <B> queueFrame(frame: Frame<B>, buffer: Buffer<Frame<B>>, stream: Ptr, task: Waker?) {
        val span = traceSpan("Prioritize::queue_frame", stream, id)
        span.enter()
        // Queue the frame in the buffer
        stream.pendingSend.pushBack(buffer, frame)
        this.scheduleSend(stream, task)
    }

    public open fun scheduleSend(stream: Ptr, task: Waker?) {
        var task1 = task
        // If the stream is waiting to be opened, nothing more to do.
        if (stream.deref().isSendReady()) {
            trace("schedule_send w/ stream id: {:?}", stream.id)
            // Queue the stream
            this.pendingSend.push(stream, { wArg0 -> NextSend.isQueued(wArg0) }, { wArg0 -> NextSend.next(wArg0) }, { wArg0, wArg1 -> NextSend.setNext(wArg0, wArg1) }, { wArg0, wArg1 -> NextSend.setQueued(wArg0, wArg1) })
            // Notify the connection.
            when (val matchVal = task1.also { task1 = null }) {
                null -> {}
                else -> {
                    val task2 = matchVal
                    task2.wake()
                }
            }
        }
    }

    public open fun queueOpen(stream: Ptr) {
        this.pendingOpen.push(stream, { wArg0 -> NextOpen.isQueued(wArg0) }, { wArg0 -> NextOpen.next(wArg0) }, { wArg0, wArg1 -> NextOpen.setNext(wArg0, wArg1) }, { wArg0, wArg1 -> NextOpen.setQueued(wArg0, wArg1) })
    }

    /**
     * Send a data frame
     */
    public open fun <B> sendData(frame: Data<B>, buffer: Buffer<Frame<B>>, stream: Ptr, counts: Counts, task: Waker?): Result<Unit, UserError> where B : Buf {
        val sz = frame.payload().remaining()
        if (sz > MAX_WINDOW_SIZE.toInt()) {
            return Result.Err<Unit, UserError>(UserError.PayloadTooBig)
        }
        val sz1 = sz.toUInt()
        if (!stream.state.isSendStreaming()) {
            if (stream.state.isClosed()) {
                return Result.Err<Unit, UserError>(UserError.InactiveStreamId)
            } else {
                return Result.Err<Unit, UserError>(UserError.UnexpectedFrameType)
            }
        }
        // Update the buffered data counter
        stream.bufferedSendData += sz1.toInt()
        val span = traceSpan("send_data", sz1, requested = stream.requestedSendCapacity)
        span.enter()
        trace("buffered = {}", stream.bufferedSendData)
        // Implicitly request more send capacity if not enough has been
        // requested yet.
        if ((stream.requestedSendCapacity.toInt()) < stream.bufferedSendData) {
            // Update the target requested capacity
            stream.requestedSendCapacity = minOf(stream.bufferedSendData, UInt.MAX_VALUE.toInt()).toUInt()
            // `tryAssignCapacity` will queue the stream to `pendingCapacity` if the capcaity
            // cannot be assigned at the time it is called.
            //
            // Streams over the max concurrent count will still call `sendData` so we should be
            // careful not to put it into `pendingCapacity` as it will starve the connection
            // capacity for other streams
            if (!stream.isPendingOpen) {
                this.tryAssignCapacity(stream)
            }
        }
        if (frame.isEndStream()) {
            stream.state.sendClose()
            this.reserveCapacity(0u, stream, counts)
        }
        trace("available = {}; buffered = {}", stream.sendFlow.available(), stream.bufferedSendData)
        // The `stream.bufferedSendData == 0` check is here so that, if a zero
        // length data frame is queued to the front (there is no previously
        // queued data), it gets sent out immediately even if there is no
        // available send window.
        //
        // Sending out zero length data frames can be done to signal
        // end-of-stream.
        //
        if (stream.sendFlow.available() > 0 || stream.bufferedSendData == 0) {
            // The stream currently has capacity to send the data frame, so
            // queue it up and notify the connection task.
            this.queueFrame(frame.into(), buffer, stream, task)
        } else {
            // The stream has no capacity to send the frame now, save it but
            // don't notify the connection task. Once additional capacity
            // becomes available, the frame will be flushed.
            stream.pendingSend.pushBack(buffer, frame.into())
        }
        return Result.Ok<Unit, UserError>(Unit)
    }

    /**
     * Request capacity to send data
     */
    public open fun reserveCapacity(capacity: WindowSize, stream: Ptr, counts: Counts) {
        val span = traceSpan("reserve_capacity", stream, id, requested = capacity, effective = (capacity.toInt()) + stream.bufferedSendData, curr = stream.requestedSendCapacity)
        span.enter()
        // Actual capacity is `capacity` + the current amount of buffered data.
        // If it were less, then we could never send out the buffered data.
        val capacity1 = (capacity.toInt()) + stream.bufferedSendData
        when (kmCompareValues(capacity1, (stream.requestedSendCapacity.toInt())).let { cmpSign ->
            when {
                cmpSign < 0 -> Ordering.Less
                cmpSign > 0 -> Ordering.Greater
                else -> Ordering.Equal
            }
        }) {
            Ordering.Equal -> {
                // Nothing to do
            }
            Ordering.Less -> {
                // Update the target requested capacity
                stream.requestedSendCapacity = capacity1.toUInt()
                // Currently available capacity assigned to the stream
                val available = stream.sendFlow.available().asSize()
                // If the stream has more assigned capacity than requested, reclaim
                // some for the connection
                if (available.toInt() > capacity1) {
                    val diff = available - capacity1.toUInt()
                    // Note: proper error handling
                    val res = stream.sendFlow.claimCapacity(diff)
                    check(res.isOk())
                    this.assignConnectionCapacity(diff, stream, counts)
                }
            }
            Ordering.Greater -> {
                // If trying to *add* capacity, but the stream send side is closed,
                // there's nothing to be done.
                if (stream.state.isSendClosed()) {
                    return
                }
                // Update the target requested capacity
                stream.requestedSendCapacity = minOf(capacity1, UInt.MAX_VALUE.toInt()).toUInt()
                // Try to assign additional capacity to the stream. If none is
                // currently available, the stream will be queued to receive some
                // when more becomes available.
                this.tryAssignCapacity(stream)
            }
        }
    }

    public open fun recvStreamWindowUpdate(inc: WindowSize, stream: Ptr): Result<Unit, Reason> {
        val span = traceSpan("recv_stream_window_update", stream, id, stream, state, inc, flow, stream, sendFlow)
        span.enter()
        if (stream.state.isSendClosed() && stream.bufferedSendData == 0) {
            // We can't send any data, so don't bother doing anything else.
            return Result.Ok<Unit, Reason>(Unit)
        }
        // Update the stream level flow control.
        when (val tryResult = stream.sendFlow.incWindow(inc)) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Unit, Reason>(tryResult.errValue())
        }
        // If the stream is waiting on additional capacity, then this will
        // assign it (if available on the connection) and notify the producer
        this.tryAssignCapacity(stream)
        return Result.Ok<Unit, Reason>(Unit)
    }

    public open fun recvConnectionWindowUpdate(inc: WindowSize, store: Store, counts: Counts): Result<Unit, Reason> {
        // Update the connection's window
        when (val tryResult = this.flow.incWindow(inc)) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Unit, Reason>(tryResult.errValue())
        }
        this.assignConnectionCapacity(inc, store, counts)
        return Result.Ok<Unit, Reason>(Unit)
    }

    /**
     * Reclaim all capacity assigned to the stream and re-assign it to the
     * connection
     */
    public open fun reclaimAllCapacity(stream: Ptr, counts: Counts) {
        val available = stream.sendFlow.available().asSize()
        if (available > 0) {
            // Note: proper error handling
            val res = stream.sendFlow.claimCapacity(available)
            check(res.isOk())
            // Re-assign all capacity to the connection
            this.assignConnectionCapacity(available, stream, counts)
        }
    }

    /**
     * Reclaim just reserved capacity, not buffered capacity, and re-assign
     * it to the connection
     */
    public open fun reclaimReservedCapacity(stream: Ptr, counts: Counts) {
        // only reclaim reserved capacity that isn't already buffered
        if (stream.sendFlow.available().asSize().toInt() > stream.bufferedSendData) {
            val reserved = stream.sendFlow.available().asSize() - stream.bufferedSendData.toUInt()
            stream.sendFlow.claimCapacity(reserved).expect("window size should be greater than reserved")
            this.assignConnectionCapacity(reserved, stream, counts)
        }
    }

    public open fun clearPendingCapacity(store: Store, counts: Counts) {
        val span = traceSpan("clear_pending_capacity")
        span.enter()
        while (true) {
            val matchVal = this.pendingCapacity.pop(store, { wArg0 -> NextSendCapacity.isQueued(wArg0) }, { wArg0 -> NextSendCapacity.next(wArg0) }, { wArg0, wArg1 -> NextSendCapacity.setQueued(wArg0, wArg1) }, { wArg0 -> NextSendCapacity.takeNext(wArg0) })
            if (matchVal == null) break
            val stream = matchVal
            counts.transition(stream, { _, stream1 ->
                trace("clear_pending_capacity w/ stream id: {:?}", stream1.id)
            })
        }
    }

    public open fun <R> assignConnectionCapacity(inc: WindowSize, store: R, counts: Counts) where R : Resolve {
        val span = traceSpan("assign_connection_capacity", inc)
        span.enter()
        // Note: proper error handling
        val res = this.flow.assignCapacity(inc)
        check(res.isOk())
        // Assign newly acquired capacity to streams pending capacity.
        while (this.flow.available() > 0) {
            val stream = this.pendingCapacity.pop(store, { wArg0 -> NextSendCapacity.isQueued(wArg0) }, { wArg0 -> NextSendCapacity.next(wArg0) }, { wArg0, wArg1 -> NextSendCapacity.setQueued(wArg0, wArg1) }, { wArg0 -> NextSendCapacity.takeNext(wArg0) }) ?: return
            // Streams pending capacity may have been reset before capacity
            // became available. In that case, the stream won't want any
            // capacity, and so we shouldn't "transition" on it, but just evict
            // it and continue the loop.
            if (!(stream.state.isSendStreaming() || stream.bufferedSendData > 0)) {
                continue
            }
            counts.transition(stream, { _, stream1 ->
                // Try to assign capacity to the stream. This will also re-queue the
                // stream if there isn't enough connection level capacity to fulfill
                // the capacity request.
                this.tryAssignCapacity(stream1)
            })
        }
    }

    /**
     * Request capacity to send data
     */
    public open fun tryAssignCapacity(stream: Ptr) {
        val totalRequested = stream.requestedSendCapacity
        // Total requested should never go below actual assigned
        // (Note: the window size can go lower than assigned)
        check(stream.sendFlow.available() <= totalRequested.toInt())
        // The amount of additional capacity that the stream requests.
        // Don't assign more than the window has available!
        val additional = min(totalRequested - stream.sendFlow.available().asSize(), stream.sendFlow.windowSize() - stream.sendFlow.available().asSize())
        val span = traceSpan("try_assign_capacity", stream, id)
        span.enter()
        trace("requested = {}; additional = {}, buffered = {}, window = {}, conn = {}", totalRequested, additional, stream.bufferedSendData, stream.sendFlow.windowSize(), this.flow.available())
        if (additional == 0) {
            // Nothing more to do
            return
        }
        // If the stream has requested capacity, then it must be in the
        // streaming state (more data could be sent) or there is buffered data
        // waiting to be sent.
        check(stream.state.isSendStreaming() || stream.bufferedSendData > 0) { "state=${stream.state}" }
        // The amount of currently available capacity on the connection
        val connAvailable = this.flow.available().asSize()
        // First check if capacity is immediately available
        if (connAvailable > 0u) {
            // The amount of capacity to assign to the stream
            // Note: Should prioritization factor into this?
            val assign = minOf(connAvailable, additional)
            trace("assigning; capacity = {assign}")
            // Assign the capacity to the stream
            stream.deref().assignCapacity(assign, this.maxBufferSize)
            // Claim the capacity from the connection
            // Note: proper error handling
            val res = this.flow.claimCapacity(assign)
            check(res.isOk())
        }
        trace(available, stream, sendFlow, available, requested = stream.requestedSendCapacity, buffered = stream.bufferedSendData, hasUnavailable, stream, sendFlow, hasUnavailable)
        if (stream.sendFlow.available() < stream.requestedSendCapacity.toInt() && stream.sendFlow.hasUnavailable()) {
            // The stream requires additional capacity and the stream's
            // window has available capacity, but the connection window
            // does not.
            //
            // In this case, the stream needs to be queued up for when the
            // connection has more capacity.
            this.pendingCapacity.push(stream, { wArg0 -> NextSendCapacity.isQueued(wArg0) }, { wArg0 -> NextSendCapacity.next(wArg0) }, { wArg0, wArg1 -> NextSendCapacity.setNext(wArg0, wArg1) }, { wArg0, wArg1 -> NextSendCapacity.setQueued(wArg0, wArg1) })
        }
        // If data is buffered and the stream is send ready, then
        // schedule the stream for execution
        if (stream.bufferedSendData > 0 && stream.deref().isSendReady()) {
            // Note: This assertion isn't *exactly* correct. There can still be
            // buffered send data while the stream's pending send queue is
            // empty. This can happen when a large data frame is in the process
            // of being **partially** sent. Once the window has been sent, the
            // data frame will be returned to the prioritization layer to be
            // re-scheduled.
            //
            // That said, it would be nice to figure out how to make this
            // assertion correctly.
            //
            // debugAssert(!stream.pendingSend.isEmpty());
            this.pendingSend.push(stream, { wArg0 -> NextSend.isQueued(wArg0) }, { wArg0 -> NextSend.next(wArg0) }, { wArg0, wArg1 -> NextSend.setNext(wArg0, wArg1) }, { wArg0, wArg1 -> NextSend.setQueued(wArg0, wArg1) })
        }
    }

    public open fun <T, B> pollComplete(cx: Context, buffer: Buffer<Frame<B>>, store: Store, counts: Counts, dst: Codec<T, Prioritized<B>>): Poll<Result<Unit, Error>> where T : AsyncWrite, B : Buf {
        when (val tryResult = when (val matchVal = dst.pollReady(cx)) {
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
        // Reclaim any frame that has previously been written
        this.reclaimFrame(buffer, store, dst)
        // The max frame length
        val maxFrameLen = dst.maxSendFrameSize()
        trace("poll_complete")
        while (true) {
            when (val matchVal1 = this.popPendingOpen(store, counts)) {
                null -> {}
                else -> {
                    val stream = matchVal1
                    this.pendingSend.pushFront(stream, { wArg0 -> NextSend.isQueued(wArg0) }, { wArg0 -> NextSend.next(wArg0) }, { wArg0, wArg1 -> NextSend.setNext(wArg0, wArg1) }, { wArg0, wArg1 -> NextSend.setQueued(wArg0, wArg1) })
                    this.tryAssignCapacity(stream)
                }
            }
            when (val matchVal3 = when (val tryResult = this.popFrame(buffer, store, maxFrameLen, counts)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }) {
                null -> {
                    when (val tryResult = when (val matchVal2 = dst.flush(cx)) {
                        is Poll.Ready -> {
                            val (r1) = matchVal2
                            r1
                        }
                        Poll.Pending -> {
                            return Poll.Pending
                        }
                    }) {
                        is Result.Ok<*, *> -> tryResult.okValue()
                        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                    }
                    // This might release a data frame...
                    if (!this.reclaimFrame(buffer, store, dst)) {
                        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                    }
                    // No need to poll ready as pollComplete() does this for
                    // us...
                }
                else -> {
                    val frame = matchVal3
                    trace("writing; frame = {frame:?}")
                    check(this.inFlightDataFrame == InFlightData.Nothing)
                    if (frame is Frame.Data) {
                        val (frame1) = frame
                        this.inFlightDataFrame = InFlightData.DataFrame(frame1.payload().stream)
                    }
                    when (val tryResult = dst.buffer(frame)) {
                        is Result.Ok<*, *> -> tryResult.okValue()
                        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                    }
                    when (val tryResult = when (val matchVal4 = dst.pollReady(cx)) {
                        is Poll.Ready -> {
                            val (r2) = matchVal4
                            r2
                        }
                        Poll.Pending -> {
                            return Poll.Pending
                        }
                    }) {
                        is Result.Ok<*, *> -> tryResult.okValue()
                        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                    }
                    // Because, always try to reclaim...
                    this.reclaimFrame(buffer, store, dst)
                }
            }
        }
    }

    /**
     * Tries to reclaim a pending data frame from the codec.
     *
     * Returns true if a frame was reclaimed.
     *
     * When a data frame is written to the codec, it may not be written in its
     * entirety (large chunks are split up into potentially many data frames).
     * In this case, the stream needs to be reprioritized.
     */
    public open fun <T, B> reclaimFrame(buffer: Buffer<Frame<B>>, store: Store, dst: Codec<T, Prioritized<B>>): Boolean where B : Buf {
        val span = traceSpan("try_reclaim_frame")
        span.enter()
        // First check if there are any data chunks to take back
        return when (val matchVal = dst.takeLastDataFrame()) {
            null -> {
                false
            }
            else -> {
                val frame = matchVal
                this.reclaimFrameInner(buffer, store, frame)
            }
        }
    }

    public open fun <B> reclaimFrameInner(buffer: Buffer<Frame<B>>, store: Store, frame: Data<Prioritized<B>>): Boolean where B : Buf {
        trace("reclaimed (sz: {}): {frame:?}", frame.payload().inner.getRef().remaining())
        var eos = false
        val key = frame.payload().stream
        when (val matchVal = (this.inFlightDataFrame).also { this.inFlightDataFrame = InFlightData.Nothing }) {
            InFlightData.Nothing -> error("wasn't expecting a frame to reclaim")
            InFlightData.Drop -> {
                trace("not reclaiming frame for cancelled stream")
                return false
            }
            is InFlightData.DataFrame -> {
                val (k) = matchVal
                check(k == key)
            }
        }
        var frame1 =
            frame.map({ prioritized ->
                // Note: Ensure fully written
                eos = prioritized.endOfStream
                prioritized.inner.intoInner()
            })
        if (frame1.payload().hasRemaining()) {
            val stream = store.resolve(key)
            if (eos) {
                frame1.setEndStream(true)
            }
            this.pushBackFrame(frame1.into(), buffer, stream)
            return true
        }
        return false
    }

    /**
     * Push the frame to the front of the stream's deque, scheduling the
     * stream if needed.
     */
    public open fun <B> pushBackFrame(frame: Frame<B>, buffer: Buffer<Frame<B>>, stream: Ptr) {
        // Push the frame to the front of the stream's deque
        stream.pendingSend.pushFront(buffer, frame)
        // If needed, schedule the sender
        if (stream.sendFlow.available() > 0) {
            check(!stream.pendingSend.isEmpty())
            this.pendingSend.push(stream, { wArg0 -> NextSend.isQueued(wArg0) }, { wArg0 -> NextSend.next(wArg0) }, { wArg0, wArg1 -> NextSend.setNext(wArg0, wArg1) }, { wArg0, wArg1 -> NextSend.setQueued(wArg0, wArg1) })
        }
    }

    public open fun <B> clearQueue(buffer: Buffer<Frame<B>>, stream: Ptr) {
        val span = traceSpan("clear_queue", stream, id)
        span.enter()
        // Note: make this more efficient?
        while (true) {
            val matchVal = stream.pendingSend.popFront(buffer)
            if (matchVal == null) break
            val frame = matchVal
            trace(frame, "dropping: frame = {frame:?}")
        }
        stream.bufferedSendData = 0
        stream.requestedSendCapacity = 0
        run {
            val matchVal1 = this.inFlightDataFrame
            if (matchVal1 is InFlightData.DataFrame) {
                val (key) = matchVal1
                if (stream.key() == key) {
                    // This stream could get cleaned up now - don't allow the buffered frame to get reclaimed.
                    this.inFlightDataFrame = InFlightData.Drop
                } else {}
            } else {}
        }
    }

    public open fun clearPendingSend(store: Store, counts: Counts) {
        while (true) {
            val matchVal = this.pendingSend.pop(store, { wArg0 -> NextSend.isQueued(wArg0) }, { wArg0 -> NextSend.next(wArg0) }, { wArg0, wArg1 -> NextSend.setQueued(wArg0, wArg1) }, { wArg0 -> NextSend.takeNext(wArg0) })
            if (matchVal == null) break
            val stream = matchVal
            val isPendingReset = stream.deref().isPendingResetExpiration()
            when (val matchVal1 = stream.state.getScheduledReset()) {
                null -> {}
                else -> {
                    val reason = matchVal1
                    stream.setReset(reason, Initiator.Library)
                }
            }
            counts.transitionAfter(stream, isPendingReset)
        }
    }

    public open fun clearPendingOpen(store: Store, counts: Counts) {
        while (true) {
            val matchVal = this.pendingOpen.pop(store, { wArg0 -> NextOpen.isQueued(wArg0) }, { wArg0 -> NextOpen.next(wArg0) }, { wArg0, wArg1 -> NextOpen.setQueued(wArg0, wArg1) }, { wArg0 -> NextOpen.takeNext(wArg0) })
            if (matchVal == null) break
            val stream = matchVal
            val isPendingReset = stream.deref().isPendingResetExpiration()
            counts.transitionAfter(stream, isPendingReset)
        }
    }

    public open fun <B> popFrame(buffer: Buffer<Frame<B>>, store: Store, maxLen: Int, counts: Counts): Result<Frame<Prioritized<B>>?, Error> where B : Buf {
        val span = traceSpan("pop_frame")
        span.enter()
        while (true) {
            when (val matchVal = this.pendingSend.pop(store, { wArg0 -> NextSend.isQueued(wArg0) }, { wArg0 -> NextSend.next(wArg0) }, { wArg0, wArg1 -> NextSend.setQueued(wArg0, wArg1) }, { wArg0 -> NextSend.takeNext(wArg0) })) {
                null -> {
                    return Result.Ok<Frame<Prioritized<B>>?, Error>(null)
                }
                else -> {
                    var stream = matchVal
                    val span1 = traceSpan("popped", stream, id, stream, state)
                    span1.enter()
                    // It's possible that this stream, besides having data to send,
                    // is also queued to send a reset, and thus is already in the queue
                    // to wait for "some time" after a reset.
                    //
                    // To be safe, we just always ask the stream.
                    val isPendingReset = stream.deref().isPendingResetExpiration()
                    trace("{}", isPendingReset)
                    val frame9 =
                        when (val matchVal1 = stream.pendingSend.popFront(buffer)) {
                            is Frame.Data -> {
                                val (frame) = matchVal1
                                // Get the amount of capacity remaining for stream's
                                // window.
                                val streamCapacity = stream.sendFlow.available()
                                val sz = frame.payload().remaining()
                                trace("data frame: sz = {}; eos = {}; window = {}; available = {}; requested {} = buffered {}", sz, frame.isEndStream(), streamCapacity, stream.sendFlow.available(), stream.requestedSendCapacity, stream.bufferedSendData)
                                // Zero length data frames always have capacity to
                                // be sent.
                                if (sz > 0 && streamCapacity == 0) {
                                    trace("stream capacity is 0")
                                    // Ensure that the stream is waiting for
                                    // connection level capacity
                                    //
                                    // Note: uncomment
                                    // debugAssert(stream.isPendingSendCapacity);
                                    // The stream has no more capacity, this can
                                    // happen if the remote reduced the stream
                                    // window. In this case, we need to buffer the
                                    // frame and wait for a window update...
                                    stream.pendingSend.pushFront(buffer, frame.into())
                                    continue
                                }
                                // Only send up to the max frame length
                                val len = minOf(sz, maxLen)
                                // Only send up to the stream's window capacity
                                val len1 = minOf(len, streamCapacity.asSize().toInt()).toUInt()
                                // There *must* be be enough connection level
                                // capacity at this point.
                                check(len1 <= this.flow.windowSize())
                                // Check if the stream level window the peer knows is available. In some
                                // scenarios, maybe the window we know is available but the window which
                                // peer knows is not.
                                if (len1 > 0u && len1 > stream.sendFlow.windowSize()) {
                                    stream.pendingSend.pushFront(buffer, frame.into())
                                    continue
                                }
                                trace("sending data frame: len = {len}")
                                // Update the flow control
                                traceSpan("updating stream flow").inScope({
                                    stream.deref().sendData(len1, this.maxBufferSize)
                                    // Assign the capacity back to the connection that
                                    // was just consumed from the stream in the previous
                                    // line.
                                    // Note: proper error handling
                                    val res = this.flow.assignCapacity(len1)
                                    check(res.isOk())
                                })
                                val (eos, len2) =
                                    traceSpan("updating connection flow").inScope({
                                        // Note: proper error handling
                                        val res = this.flow.sendData(len1)
                                        check(res.isOk())
                                        // Wrap the frame's data payload to ensure that the
                                        // correct amount of data gets written.
                                        val eos = frame.isEndStream()
                                        val len2 = len1.toInt()
                                        if (frame.payload().remaining() > len2) {
                                            frame.setEndStream(false)
                                        }
                                        Pair(eos, len2)
                                    })
                                Frame.Data(frame.map({ buf -> Prioritized(inner = buf.take(len2), endOfStream = eos, stream = stream.key()) }))
                            }
                            is Frame.PushPromise -> {
                                val (pp) = matchVal1
                                val ppPromisedId = pp.promisedId()
                                var pushed = stream.storeMut().findMut(ppPromisedId) ?: run {
                                    warn("h2 proto: prioritize frame: no push Ptr found for PushPromise promised id: {pp_promised_id:?}")
                                    return Result.Err<Frame<Prioritized<B>>?, Error>(Error.libraryGoAway(Reason.INTERNAL_ERROR))
                                }
                                pushed.isPendingPush = false
                                // Transition stream from pendingPush to pendingOpen
                                // if possible
                                if (!pushed.pendingSend.isEmpty()) {
                                    if (counts.canIncNumSendStreams()) {
                                        counts.incNumSendStreams(pushed)
                                        this.pendingSend.push(pushed, { wArg0 -> NextSend.isQueued(wArg0) }, { wArg0 -> NextSend.next(wArg0) }, { wArg0, wArg1 -> NextSend.setNext(wArg0, wArg1) }, { wArg0, wArg1 -> NextSend.setQueued(wArg0, wArg1) })
                                    } else {
                                        this.queueOpen(pushed)
                                    }
                                }
                                Frame.PushPromise(pp)
                            }
                            is Frame.Headers -> {
                                val (frame1) = matchVal1
                                frame1.into()
                            }
                            is Frame.Priority -> {
                                val (frame2) = matchVal1
                                frame2.into()
                            }
                            is Frame.Settings -> {
                                val (frame3) = matchVal1
                                frame3.into()
                            }
                            is Frame.Ping -> {
                                val (frame4) = matchVal1
                                frame4.into()
                            }
                            is Frame.GoAway -> {
                                val (frame5) = matchVal1
                                frame5.into()
                            }
                            is Frame.WindowUpdate -> {
                                val (frame6) = matchVal1
                                frame6.into()
                            }
                            is Frame.Reset -> {
                                val (frame7) = matchVal1
                                frame7.into()
                            }
                            null -> {
                                when (val matchVal2 = stream.state.getScheduledReset()) {
                                    null -> {
                                        // If the stream receives a RESET from the peer, it may have
                                        // had data buffered to be sent, but all the frames are cleared
                                        // in clearQueue(). Instead of doing O(N) traversal through queue
                                        // to remove, lets just ignore the stream here.
                                        trace("removing dangling stream from pending_send")
                                        // Since this should only happen as a consequence of `clearQueue`,
                                        // we must be in a closed state of some kind.
                                        check(stream.state.isClosed())
                                        counts.transitionAfter(stream, isPendingReset)
                                        continue
                                    }
                                    else -> {
                                        val reason = matchVal2
                                        stream.setReset(reason, Initiator.Library)
                                        val frame8 = Reset.new(stream.id, reason)
                                        Frame.Reset(frame8)
                                    }
                                }
                            }
                        }
                    trace("pop_frame; frame={:?}", frame9)
                    if (false && stream.state.isIdle()) {
                        check(stream.id > this.lastOpenedId)
                        this.lastOpenedId = stream.id
                    }
                    if (!stream.pendingSend.isEmpty() || stream.state.isScheduledReset()) {
                        // Note: Only requeue the sender IF it is ready to send
                        // the next frame. i.e. don't requeue it if the next
                        // frame is a data frame and the stream does not have
                        // any more capacity.
                        this.pendingSend.push(stream, { wArg0 -> NextSend.isQueued(wArg0) }, { wArg0 -> NextSend.next(wArg0) }, { wArg0, wArg1 -> NextSend.setNext(wArg0, wArg1) }, { wArg0, wArg1 -> NextSend.setQueued(wArg0, wArg1) })
                    }
                    counts.transitionAfter(stream, isPendingReset)
                    return Result.Ok<Frame<Prioritized<B>>?, Error>(frame9)
                }
            }
        }
    }

    public open fun popPendingOpen(store: Store, counts: Counts): Ptr? {
        trace("schedule_pending_open")
        // check for any pending open streams
        if (counts.canIncNumSendStreams()) {
            run {
                val matchVal = this.pendingOpen.pop(store, { wArg0 -> NextOpen.isQueued(wArg0) }, { wArg0 -> NextOpen.next(wArg0) }, { wArg0, wArg1 -> NextOpen.setQueued(wArg0, wArg1) }, { wArg0 -> NextOpen.takeNext(wArg0) })
                if (matchVal != null) {
                    val stream = matchVal
                    trace("schedule_pending_open; stream={:?}", stream.id)
                    counts.incNumSendStreams(stream)
                    stream.deref().notifySend()
                    return stream
                } else {}
            }
        } else {}
        return null
    }

    public companion object {
        public operator fun invoke(
            pendingSend: Queue<NextSend>,
            pendingCapacity: Queue<NextSendCapacity>,
            pendingOpen: Queue<NextOpen>,
            flow: FlowControl,
            lastOpenedId: StreamId,
            inFlightDataFrame: InFlightData,
            maxBufferSize: UInt,
        ): Prioritize = Prioritize(
            pendingSendCtorArg = pendingSend,
            pendingCapacityCtorArg = pendingCapacity,
            pendingOpenCtorArg = pendingOpen,
            flow = flow,
            lastOpenedId = lastOpenedId,
            inFlightDataFrame = inFlightDataFrame,
            maxBufferSize = maxBufferSize,
        )

        public fun tryNew(config: Config): Result<Prioritize, Error> {
            var flow = FlowControl.new()
            when (val tryResult = flow.incWindow(config.remoteInitWindowSz).mapErr({ reason ->
                warn("h2 proto: prioritize stream: invalid initial window size: reason = {reason}; report bug to rama")
                Error.libraryGoAway(reason)
            })) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err<Prioritize, Error>(tryResult.errValue())
            }
            when (val tryResult = flow.assignCapacity(config.remoteInitWindowSz).mapErr({ reason ->
                warn("h2 proto: prioritize stream: failed to assign init window size as capacity: reason = {reason}; report bug to rama")
                Error.libraryGoAway(reason)
            })) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err<Prioritize, Error>(tryResult.errValue())
            }
            trace("Prioritize::new; flow={:?}", flow)
            return Result.Ok<Prioritize, Error>(Prioritize(pendingSend = Store.Queue.new(), pendingCapacity = Store.Queue.new(), pendingOpen = Store.Queue.new(), flow = flow, lastOpenedId = StreamId.ZERO, inFlightDataFrame = InFlightData.Nothing, maxBufferSize = config.localMaxBufferSize))
        }
    }
}

public sealed class InFlightData {
    /**
     * There is no `DATA` frame in flight.
     */
    public data object Nothing : InFlightData()

    /**
     * There is a `DATA` frame in flight belonging to the given stream.
     */
    public data class DataFrame(
        public var value: Key,
    ) : InFlightData()

    /**
     * There was a `DATA` frame, but the stream's queue was since cleared.
     */
    public data object Drop : InFlightData()

    public fun rustEquals(other: InFlightData): Boolean = this == other
}

public open class Prioritized<B>(
    // The buffer
    public var inner: Take<B>,
    public var endOfStream: Boolean,
    // The stream that this is associated with
    public var stream: Key,
) {
    public companion object
}

// ===== impl Prioritized =====
public fun <B> Prioritized<B>.remaining(): Int where B : Buf = this.inner.remaining()

public fun <B> Prioritized<B>.chunk(): List<UByte> where B : Buf = this.inner.chunk()

public fun <B> Prioritized<B>.chunksVectored(dst: MutableList<IoSlice>): Int where B : Buf = this.inner.chunksVectored(dst)

public fun <B> Prioritized<B>.advance(cnt: Int) where B : Buf {
    this.inner.advance(cnt)
}

public fun <B : Buf> Prioritized<B>.fmt(fmt: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
    run {
        debugStructNew(fmt, "Prioritized")
            .field("remaining", this.inner.getRef().remaining())
            .field("end_of_stream", this.endOfStream)
            .field("stream", this.stream)
            .finish()
        Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
    }
