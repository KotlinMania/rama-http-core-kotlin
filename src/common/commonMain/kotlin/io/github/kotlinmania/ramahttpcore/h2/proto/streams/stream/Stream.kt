// port-lint: source h2/proto/streams/stream.rs
package io.github.kotlinmania.ramahttpcore.h2.proto.streams.stream

import io.github.kotlinmania.ramacore.Extensions
import io.github.kotlinmania.ramacore.telemetry.tracing
import io.github.kotlinmania.ramacore.telemetry.tracing.trace
import io.github.kotlinmania.ramahttpcore.h2.proto.WindowSize
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.buffer.Buffer
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.buffer.Deque
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.flowcontrol.FlowControl
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.state.State
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.store.Key
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.store.Next
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.store.Queue
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.store.Store
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason
import io.github.kotlinmania.ramautils.macros.generateSetAndWith
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.num.checkedSub
import io.github.kotlinmania.rustlang.core.num.saturatingSub
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.task.wake.Waker
import io.github.kotlinmania.rustlang.std.time.Instant

/**
 * Tracks Stream related state
 *
 * # Reference counting
 *
 * There can be a number of outstanding handles to a single Stream. These are
 * tracked using reference counting. The `refCount` field represents the
 * number of outstanding userspace handles that can reach this stream.
 *
 * It's important to note that when the stream is placed in an internal queue
 * (such as an accept queue), this is **not** tracked by a reference count.
 * Thus, `refCount` can be zero and the stream still has to be kept around.
 */
public open class Stream internal constructor(
    /**
     * The h2 stream identifier
     */
    public var id: StreamId,
    /**
     * Current state of the stream
     */
    public var state: State,
    /**
     * Set to `true` when the stream is counted against the connection's max
     * concurrent streams.
     */
    public var isCounted: Boolean,
    /**
     * Number of outstanding handles pointing to this stream
     */
    public var refCount: Int,
    // ===== Fields related to sending =====
    /**
     * Next node in the accept linked list
     */
    public var nextPendingSend: Key?,
    /**
     * Set to true when the stream is pending accept
     */
    public var isPendingSend: Boolean,
    /**
     * Send data flow control
     */
    public var sendFlow: FlowControl,
    /**
     * Amount of send capacity that has been requested, but not yet allocated.
     */
    public var requestedSendCapacity: WindowSize,
    /**
     * Amount of data buffered at the prioritization layer.
     * Note: Technically this could be greater than the window size...
     */
    public var bufferedSendData: Int,
    /**
     * Task tracking additional send capacity (i.e. window updates).
     */
    public var sendTask: Waker?,
    /**
     * Frames pending for this stream being sent to the socket
     */
    public var pendingSend: Deque,
    /**
     * Next node in the linked list of streams waiting for additional
     * connection level capacity.
     */
    public var nextPendingSendCapacity: Key?,
    /**
     * True if the stream is waiting for outbound connection capacity
     */
    public var isPendingSendCapacity: Boolean,
    /**
     * Set to true when the send capacity has been incremented
     */
    public var sendCapacityInc: Boolean,
    /**
     * Next node in the open linked list
     */
    public var nextOpen: Key?,
    /**
     * Set to true when the stream is pending to be opened
     */
    public var isPendingOpen: Boolean,
    /**
     * Set to true when a push is pending for this stream
     */
    public var isPendingPush: Boolean,
    /**
     * The extensions of this stream
     */
    public var extensions: Extensions,
    // ===== Fields related to receiving =====
    /**
     * Next node in the accept linked list
     */
    public var nextPendingAccept: Key?,
    /**
     * Set to true when the stream is pending accept
     */
    public var isPendingAccept: Boolean,
    /**
     * Receive data flow control
     */
    public var recvFlow: FlowControl,
    public var inFlightRecvData: WindowSize,
    /**
     * Next node in the linked list of streams waiting to send window updates.
     */
    public var nextWindowUpdate: Key?,
    /**
     * True if the stream is waiting to send a window update
     */
    public var isPendingWindowUpdate: Boolean,
    /**
     * The time when this stream may have been locally reset.
     */
    public var resetAt: Instant?,
    /**
     * Next node in list of reset streams that should expire eventually
     */
    public var nextResetExpire: Key?,
    /**
     * Frames pending for this stream to read
     */
    public var pendingRecv: Deque,
    /**
     * When the RecvStream drop occurs, no data should be received.
     */
    public var isRecv: Boolean,
    /**
     * Task tracking receiving frames
     */
    public var recvTask: Waker?,
    /**
     * Task tracking pushed promises.
     */
    public var pushTask: Waker?,
    pendingPushPromisesCtorArg: Queue<NextAccept>,
    /**
     * Validate content-length headers
     */
    public var contentLength: ContentLength,
) {
    /**
     * The stream's pending push promises
     */
    public var pendingPushPromises: Queue<NextAccept> = pendingPushPromisesCtorArg
        internal set

    public open fun fmt(f: StringBuilder): Result<Unit, Error> =
        run {
            debugStructNew(f, "Stream")
                .field("id", this.id)
                .field("state", this.state)
                .field("is_counted", this.isCounted)
                .field("ref_count", this.refCount)
                .h2FieldSome("next_pending_send", this.nextPendingSend)
                .h2FieldIf("is_pending_send", this.isPendingSend)
                .field("send_flow", this.sendFlow)
                .field("requested_send_capacity", this.requestedSendCapacity)
                .field("buffered_send_data", this.bufferedSendData)
                .field("send_task", this.sendTask?.let({ Unit }))
                .field("pending_send", this.pendingSend)
                .field("next_pending_send_capacity", this.nextPendingSendCapacity)
                .h2FieldIf("is_pending_send_capacity", this.isPendingSendCapacity)
                .h2FieldIf("send_capacity_inc", this.sendCapacityInc)
                .h2FieldSome("next_open", this.nextOpen)
                .h2FieldIf("is_pending_open", this.isPendingOpen)
                .h2FieldIf("is_pending_push", this.isPendingPush)
                .h2FieldSome("next_pending_accept", this.nextPendingAccept)
                .h2FieldIf("is_pending_accept", this.isPendingAccept)
                .field("recv_flow", this.recvFlow)
                .field("in_flight_recv_data", this.inFlightRecvData)
                .h2FieldSome("next_window_update", this.nextWindowUpdate)
                .h2FieldIf("is_pending_window_update", this.isPendingWindowUpdate)
                .h2FieldSome("reset_at", this.resetAt)
                .h2FieldSome("next_reset_expire", this.nextResetExpire)
                .h2FieldIfThen("pending_recv", !this.pendingRecv.isEmpty(), this.pendingRecv)
                .h2FieldIf("is_recv", this.isRecv)
                .h2FieldSome("recv_task", this.recvTask?.let({ Unit }))
                .h2FieldSome("push_task", this.pushTask?.let({ Unit }))
                .h2FieldIfThen("pending_push_promises", !this.pendingPushPromises.isEmpty(), this.pendingPushPromises)
                .field("content_length", this.contentLength)
                .finish()
            Result.Ok<Unit, Error>(Unit)
        }

    /**
     * Increment the stream's ref count
     */
    public open fun refInc() {
        check(this.refCount < Int.MAX_VALUE)
        this.refCount += 1
    }

    /**
     * Decrements the stream's ref count
     */
    public open fun refDec() {
        check(this.refCount > 0)
        this.refCount -= 1
    }

    /**
     * Returns true if stream is currently being held for some time because of
     * a local reset.
     */
    public open fun isPendingResetExpiration(): Boolean = this.resetAt != null

    /**
     * Returns true if frames for this stream are ready to be sent over the wire
     */
    public open fun isSendReady(): Boolean {
        // Why do we check pendingOpen?
        //
        // We allow users to call sendRequest() which schedules a stream to be pendingOpen
        // if there is no room according to the concurrency limit (maxSendStreams), and we
        // also allow data to be buffered for send with sendData() if there is no capacity for
        // the stream to send the data, which attempts to place the stream in pendingSend.
        // If the stream is not open, we don't want the stream to be scheduled for
        // execution (pendingSend). Note that if the stream is in pendingOpen, it will be
        // pushed to pendingSend when there is room for an open stream.
        //
        // In pendingPush we track whether a PushPromise still needs to be sent
        // from a different stream before we can start sending frames on this one.
        // This is different from the "open" check because reserved streams don't count
        // toward the concurrency limit.
        // See https://httpwg.org/specs/rfc7540.html#rfc.section.5.1.2
        return !this.isPendingOpen && !this.isPendingPush
    }

    /**
     * Returns true if the stream is closed
     */
    public open fun isClosed(): Boolean {
        // The state has fully transitioned to closed.
        return this.state.isClosed() && this.pendingSend.isEmpty() && this.bufferedSendData == 0
    }

    /**
     * Returns true if the stream is no longer in use
     */
    public open fun isReleased(): Boolean {
        // The stream is closed and fully flushed
        return this.isClosed() && this.refCount == 0 && !this.isPendingSend && !this.isPendingSendCapacity && !this.isPendingAccept && !this.isPendingWindowUpdate && !this.isPendingOpen && this.resetAt == null
    }

    /**
     * Returns true when the consumer of the stream has dropped all handles
     * (indicating no further interest in the stream) and the stream state is
     * not actually closed.
     *
     * In this case, a reset should be sent.
     */
    public open fun isCanceledInterest(): Boolean = this.refCount == 0 && !this.state.isClosed()

    /**
     * Current available stream send capacity
     */
    public open fun capacity(maxBufferSize: UInt): WindowSize {
        val available = this.sendFlow.available().asSize().toInt()
        val buffered = this.bufferedSendData
        return minOf(available, maxBufferSize.toInt()).saturatingSub(buffered).toUInt()
    }

    public open fun assignCapacity(capacity: WindowSize, maxBufferSize: UInt) {
        val prevCapacity = this.capacity(maxBufferSize)
        check(capacity > 0u)
        // Note: proper error handling
        val res = this.sendFlow.assignCapacity(capacity)
        check(res.isOk())
        trace("  assigned capacity to stream; available={}; buffered={}; id={:?}; max_buffer_size={} prev={}", this.sendFlow.available(), this.bufferedSendData, this.id, maxBufferSize, prevCapacity)
        if (prevCapacity < this.capacity(maxBufferSize)) {
            this.notifyCapacity()
        }
    }

    public open fun sendData(len: WindowSize, maxBufferSize: UInt) {
        val prevCapacity = this.capacity(maxBufferSize)
        // Note: proper error handling
        val res = this.sendFlow.sendData(len)
        check(res.isOk())
        // Decrement the stream's buffered data counter
        check(this.bufferedSendData >= len.toInt())
        this.bufferedSendData -= len.toInt()
        this.requestedSendCapacity -= len
        trace("  sent stream data; available={}; buffered={}; id={:?}; max_buffer_size={} prev={}", this.sendFlow.available(), this.bufferedSendData, this.id, maxBufferSize, prevCapacity)
        if (prevCapacity < this.capacity(maxBufferSize)) {
            this.notifyCapacity()
        }
    }

    /**
     * If the capacity was limited because of the maxSendBufferSize,
     * then consider waking the send task again...
     */
    public open fun notifyCapacity() {
        this.sendCapacityInc = true
        trace("  notifying task")
        this.notifySend()
    }

    /**
     * Returns `Err` when the decrement cannot be completed due to overflow.
     */
    public open fun decContentLength(len: Int): Result<Unit, Unit> {
        when (val matchVal = this.contentLength) {
            is ContentLength.Remaining -> {
                var (rem) = matchVal
                try {
                    when (val matchVal1 = rem.checkedSub(len.toULong())) {
                        null -> {
                            return Result.Err<Unit, Unit>(Unit)
                        }
                        else -> {
                            val value = matchVal1
                            rem = value
                        }
                    }
                } finally {
                                    matchVal.value = rem
                }
            }
            ContentLength.Head -> {
                if (len != 0) {
                    return Result.Err<Unit, Unit>(Unit)
                }
            }
            ContentLength.Omitted -> {}
        }
        return Result.Ok<Unit, Unit>(Unit)
    }

    public open fun ensureContentLengthZero(): Result<Unit, Unit> =
        run {
            val matchVal = this.contentLength
            when {
                matchVal is ContentLength.Remaining && matchVal.value == 0 -> Result.Ok<Unit, Unit>(Unit)
                matchVal == ContentLength.Head -> Result.Ok<Unit, Unit>(Unit)
                matchVal == ContentLength.Omitted -> Result.Ok<Unit, Unit>(Unit)
                matchVal is ContentLength.Remaining -> Result.Err<Unit, Unit>(Unit)
                else -> error("unreachable")
            }
        }

    public open fun notifySend() {
        when (val matchVal = this.sendTask.also { this.sendTask = null }) {
            null -> {}
            else -> {
                val task = matchVal
                task.wake()
            }
        }
    }

    public open fun waitSend(cx: Context) {
        this.sendTask = cx.waker().clone()
    }

    public open fun notifyRecv() {
        when (val matchVal = this.recvTask.also { this.recvTask = null }) {
            null -> {}
            else -> {
                val task = matchVal
                task.wake()
            }
        }
    }

    public open fun notifyPush() {
        when (val matchVal = this.pushTask.also { this.pushTask = null }) {
            null -> {}
            else -> {
                val task = matchVal
                task.wake()
            }
        }
    }

    init {
        generateSetAndWith(doc, " Set the stream's state to `Closed` with the given reason and initiator.", doc, " Notify the send and receive tasks, if they exist.", reset, this, reason, Reason, initiator, Initiator, Stream, this, state, setReset, this, id, reason, initiator, this, notifyPush, this, notifyRecv, this)
    }

    public companion object {
        public operator fun invoke(
            id: StreamId,
            state: State,
            isCounted: Boolean,
            refCount: Int,
            nextPendingSend: Key?,
            isPendingSend: Boolean,
            sendFlow: FlowControl,
            requestedSendCapacity: WindowSize,
            bufferedSendData: Int,
            sendTask: Waker?,
            pendingSend: Deque,
            nextPendingSendCapacity: Key?,
            isPendingSendCapacity: Boolean,
            sendCapacityInc: Boolean,
            nextOpen: Key?,
            isPendingOpen: Boolean,
            isPendingPush: Boolean,
            extensions: Extensions,
            nextPendingAccept: Key?,
            isPendingAccept: Boolean,
            recvFlow: FlowControl,
            inFlightRecvData: WindowSize,
            nextWindowUpdate: Key?,
            isPendingWindowUpdate: Boolean,
            resetAt: Instant?,
            nextResetExpire: Key?,
            pendingRecv: Deque,
            isRecv: Boolean,
            recvTask: Waker?,
            pushTask: Waker?,
            pendingPushPromises: Queue<NextAccept>,
            contentLength: ContentLength,
        ): Stream = Stream(
            id = id,
            state = state,
            isCounted = isCounted,
            refCount = refCount,
            nextPendingSend = nextPendingSend,
            isPendingSend = isPendingSend,
            sendFlow = sendFlow,
            requestedSendCapacity = requestedSendCapacity,
            bufferedSendData = bufferedSendData,
            sendTask = sendTask,
            pendingSend = pendingSend,
            nextPendingSendCapacity = nextPendingSendCapacity,
            isPendingSendCapacity = isPendingSendCapacity,
            sendCapacityInc = sendCapacityInc,
            nextOpen = nextOpen,
            isPendingOpen = isPendingOpen,
            isPendingPush = isPendingPush,
            extensions = extensions,
            nextPendingAccept = nextPendingAccept,
            isPendingAccept = isPendingAccept,
            recvFlow = recvFlow,
            inFlightRecvData = inFlightRecvData,
            nextWindowUpdate = nextWindowUpdate,
            isPendingWindowUpdate = isPendingWindowUpdate,
            resetAt = resetAt,
            nextResetExpire = nextResetExpire,
            pendingRecv = pendingRecv,
            isRecv = isRecv,
            recvTask = recvTask,
            pushTask = pushTask,
            pendingPushPromisesCtorArg = pendingPushPromises,
            contentLength = contentLength,
        )

        public fun tryNew(id: StreamId, initSendWindow: WindowSize, initRecvWindow: WindowSize, extensions: Extensions): Result<Stream, Reason> {
            var sendFlow = FlowControl.new()
            var recvFlow = FlowControl.new()
            when (val matchVal = recvFlow.incWindow(initRecvWindow)) {
                is Result.Err -> {
                    val reason = matchVal.errValue()
                    warn("h2 new stream creation: recv flow: invalid initail recv window size: reason = {reason}; library go away")
                    return Result.Err<Stream, Reason>(reason)
                }
                else -> {}
            }
            when (val matchVal1 = recvFlow.assignCapacity(initRecvWindow)) {
                is Result.Err -> {
                    val reason1 = matchVal1.errValue()
                    warn("h2 new stream creation: recv flow: assign initial capacity: reason = {reason}; library go away")
                    return Result.Err<Stream, Reason>(reason1)
                }
                else -> {}
            }
            when (val matchVal2 = sendFlow.incWindow(initSendWindow)) {
                is Result.Err -> {
                    val reason2 = matchVal2.errValue()
                    warn("h2 new stream creation: send flow: invalid initial send window size: reason = {reason}; library go away")
                    return Result.Err<Stream, Reason>(reason2)
                }
                else -> {}
            }
            return Result.Ok<Stream, Reason>(Stream(id = id, state = State.default(), extensions = extensions, refCount = 0, isCounted = false, nextPendingSend = null, isPendingSend = false, sendFlow = sendFlow, requestedSendCapacity = 0u, bufferedSendData = 0, sendTask = null, pendingSend = Buffer.Deque.new(), isPendingSendCapacity = false, nextPendingSendCapacity = null, sendCapacityInc = false, isPendingOpen = false, nextOpen = null, isPendingPush = false, nextPendingAccept = null, isPendingAccept = false, recvFlow = recvFlow, inFlightRecvData = 0u, nextWindowUpdate = null, isPendingWindowUpdate = false, resetAt = null, nextResetExpire = null, pendingRecv = Buffer.Deque.new(), isRecv = true, recvTask = null, pushTask = null, pendingPushPromises = Store.Queue.new(), contentLength = ContentLength.Omitted))
        }
    }
}

/**
 * State related to validating a stream's content-length
 */
public sealed class ContentLength {
    public data object Omitted : ContentLength()
    public data object Head : ContentLength()
    public data class Remaining(
        public var value: ULong,
    ) : ContentLength()

    // ===== impl ContentLength =====
    public open fun isHead(): Boolean =
        when (this) {
            ContentLength.Head -> true
            else -> false
        }
}

public open class NextAccept : Next {
    override fun toString(): String = "NextAccept()"

    public override fun next(stream: Stream): Key? = Companion.next(stream)

    public override fun setNext(stream: Stream, key: Key?) {
        Companion.setNext(stream, key)
    }

    public override fun takeNext(stream: Stream): Key? = Companion.takeNext(stream)

    public override fun isQueued(stream: Stream): Boolean = Companion.isQueued(stream)

    public override fun setQueued(stream: Stream, value: Boolean) {
        Companion.setQueued(stream, value)
    }

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<NextAccept> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "NextAccept",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    NextAccept()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<NextAccept> = TYPE_LAYOUT

        public fun next(stream: Stream): Key? = stream.nextPendingAccept

        public fun setNext(stream: Stream, key: Key?) {
            stream.nextPendingAccept = key
        }

        public fun takeNext(stream: Stream): Key? = stream.nextPendingAccept.also { stream.nextPendingAccept = null }

        public fun isQueued(stream: Stream): Boolean = stream.isPendingAccept

        public fun setQueued(stream: Stream, value: Boolean) {
            stream.isPendingAccept = value
        }
    }
}

public open class NextSend : Next {
    override fun toString(): String = "NextSend()"

    public override fun next(stream: Stream): Key? = Companion.next(stream)

    public override fun setNext(stream: Stream, key: Key?) {
        Companion.setNext(stream, key)
    }

    public override fun takeNext(stream: Stream): Key? = Companion.takeNext(stream)

    public override fun isQueued(stream: Stream): Boolean = Companion.isQueued(stream)

    public override fun setQueued(stream: Stream, value: Boolean) {
        Companion.setQueued(stream, value)
    }

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<NextSend> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "NextSend",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    NextSend()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<NextSend> = TYPE_LAYOUT

        public fun next(stream: Stream): Key? = stream.nextPendingSend

        public fun setNext(stream: Stream, key: Key?) {
            stream.nextPendingSend = key
        }

        public fun takeNext(stream: Stream): Key? = stream.nextPendingSend.also { stream.nextPendingSend = null }

        public fun isQueued(stream: Stream): Boolean = stream.isPendingSend

        public fun setQueued(stream: Stream, value: Boolean) {
            if (value) {
                // ensure that stream is not queued for being opened
                // if it's being put into queue for sending data
                check(!stream.isPendingOpen)
            }
            stream.isPendingSend = value
        }
    }
}

public open class NextSendCapacity : Next {
    override fun toString(): String = "NextSendCapacity()"

    public override fun next(stream: Stream): Key? = Companion.next(stream)

    public override fun setNext(stream: Stream, key: Key?) {
        Companion.setNext(stream, key)
    }

    public override fun takeNext(stream: Stream): Key? = Companion.takeNext(stream)

    public override fun isQueued(stream: Stream): Boolean = Companion.isQueued(stream)

    public override fun setQueued(stream: Stream, value: Boolean) {
        Companion.setQueued(stream, value)
    }

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<NextSendCapacity> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "NextSendCapacity",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    NextSendCapacity()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<NextSendCapacity> = TYPE_LAYOUT

        public fun next(stream: Stream): Key? = stream.nextPendingSendCapacity

        public fun setNext(stream: Stream, key: Key?) {
            stream.nextPendingSendCapacity = key
        }

        public fun takeNext(stream: Stream): Key? = stream.nextPendingSendCapacity.also { stream.nextPendingSendCapacity = null }

        public fun isQueued(stream: Stream): Boolean = stream.isPendingSendCapacity

        public fun setQueued(stream: Stream, value: Boolean) {
            stream.isPendingSendCapacity = value
        }
    }
}

public open class NextWindowUpdate : Next {
    override fun toString(): String = "NextWindowUpdate()"

    public override fun next(stream: Stream): Key? = Companion.next(stream)

    public override fun setNext(stream: Stream, key: Key?) {
        Companion.setNext(stream, key)
    }

    public override fun takeNext(stream: Stream): Key? = Companion.takeNext(stream)

    public override fun isQueued(stream: Stream): Boolean = Companion.isQueued(stream)

    public override fun setQueued(stream: Stream, value: Boolean) {
        Companion.setQueued(stream, value)
    }

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<NextWindowUpdate> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "NextWindowUpdate",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    NextWindowUpdate()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<NextWindowUpdate> = TYPE_LAYOUT

        public fun next(stream: Stream): Key? = stream.nextWindowUpdate

        public fun setNext(stream: Stream, key: Key?) {
            stream.nextWindowUpdate = key
        }

        public fun takeNext(stream: Stream): Key? = stream.nextWindowUpdate.also { stream.nextWindowUpdate = null }

        public fun isQueued(stream: Stream): Boolean = stream.isPendingWindowUpdate

        public fun setQueued(stream: Stream, value: Boolean) {
            stream.isPendingWindowUpdate = value
        }
    }
}

public open class NextOpen : Next {
    override fun toString(): String = "NextOpen()"

    public override fun next(stream: Stream): Key? = Companion.next(stream)

    public override fun setNext(stream: Stream, key: Key?) {
        Companion.setNext(stream, key)
    }

    public override fun takeNext(stream: Stream): Key? = Companion.takeNext(stream)

    public override fun isQueued(stream: Stream): Boolean = Companion.isQueued(stream)

    public override fun setQueued(stream: Stream, value: Boolean) {
        Companion.setQueued(stream, value)
    }

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<NextOpen> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "NextOpen",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    NextOpen()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<NextOpen> = TYPE_LAYOUT

        public fun next(stream: Stream): Key? = stream.nextOpen

        public fun setNext(stream: Stream, key: Key?) {
            stream.nextOpen = key
        }

        public fun takeNext(stream: Stream): Key? = stream.nextOpen.also { stream.nextOpen = null }

        public fun isQueued(stream: Stream): Boolean = stream.isPendingOpen

        public fun setQueued(stream: Stream, value: Boolean) {
            if (value) {
                // ensure that stream is not queued for being sent
                // if it's being put into queue for opening the stream
                check(!stream.isPendingSend)
            }
            stream.isPendingOpen = value
        }
    }
}

public open class NextResetExpire : Next {
    override fun toString(): String = "NextResetExpire()"

    public override fun next(stream: Stream): Key? = Companion.next(stream)

    public override fun setNext(stream: Stream, key: Key?) {
        Companion.setNext(stream, key)
    }

    public override fun takeNext(stream: Stream): Key? = Companion.takeNext(stream)

    public override fun isQueued(stream: Stream): Boolean = Companion.isQueued(stream)

    public override fun setQueued(stream: Stream, value: Boolean) {
        Companion.setQueued(stream, value)
    }

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<NextResetExpire> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "NextResetExpire",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    NextResetExpire()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<NextResetExpire> = TYPE_LAYOUT

        public fun next(stream: Stream): Key? = stream.nextResetExpire

        public fun setNext(stream: Stream, key: Key?) {
            stream.nextResetExpire = key
        }

        public fun takeNext(stream: Stream): Key? = stream.nextResetExpire.also { stream.nextResetExpire = null }

        public fun isQueued(stream: Stream): Boolean = stream.resetAt != null

        public fun setQueued(stream: Stream, value: Boolean) {
            if (value) {
                stream.resetAt = Instant.now()
            } else {
                stream.resetAt = null
            }
        }
    }
}
