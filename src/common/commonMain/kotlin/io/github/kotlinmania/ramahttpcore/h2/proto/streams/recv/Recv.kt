// port-lint: source h2/proto/streams/recv.rs
package io.github.kotlinmania.ramahttpcore.h2.proto.streams.recv

import io.github.kotlinmania.frame.Pseudo
import io.github.kotlinmania.frame.Reset
import io.github.kotlinmania.frame.Settings
import io.github.kotlinmania.frame.WindowUpdate
import io.github.kotlinmania.frame.parseU64
import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramacore.telemetry.tracing
import io.github.kotlinmania.ramacore.telemetry.tracing.debug
import io.github.kotlinmania.ramacore.telemetry.tracing.trace
import io.github.kotlinmania.ramacore.telemetry.tracing.warn
import io.github.kotlinmania.ramahttpcore.h2.codec.Codec
import io.github.kotlinmania.ramahttpcore.h2.codec.buffer
import io.github.kotlinmania.ramahttpcore.h2.codec.error.UserError
import io.github.kotlinmania.ramahttpcore.h2.codec.pollReady
import io.github.kotlinmania.ramahttpcore.h2.proto.MAX_WINDOW_SIZE
import io.github.kotlinmania.ramahttpcore.h2.proto.WindowSize
import io.github.kotlinmania.ramahttpcore.h2.proto.error.Error
import io.github.kotlinmania.ramahttpcore.h2.proto.peer.Dyn
import io.github.kotlinmania.ramahttpcore.h2.proto.peer.PollMessage
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.Config
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.buffer.Buffer
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.counts.Counts
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.flowcontrol.FlowControl
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.prioritize.Prioritized
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.store.Key
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.store.Ptr
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.store.Queue
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.store.Store
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.stream.ContentLength
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.stream.NextAccept
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.stream.NextResetExpire
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.stream.NextWindowUpdate
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.stream.Stream
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.streams.sendData
import io.github.kotlinmania.ramahttpcore.h2.server.Peer
import io.github.kotlinmania.ramahttptypes.Header
import io.github.kotlinmania.ramahttptypes.HeaderMap
import io.github.kotlinmania.ramahttptypes.Request
import io.github.kotlinmania.ramahttptypes.Response
import io.github.kotlinmania.ramahttptypes.StatusCode
import io.github.kotlinmania.ramahttptypes.proto.h1.headers.original.OriginalHttp1Headers
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.DEFAULT_INITIAL_WINDOW_SIZE
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.PushPromiseHeaderError
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.cmp.Ordering
import io.github.kotlinmania.rustlang.core.cmp.cmp
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.task.wake.Waker
import io.github.kotlinmania.rustlang.std.time.Instant

public open class Recv internal constructor(
    /**
     * Initial window size of remote initiated streams
     */
    internal var initWindowSz: WindowSize,
    /**
     * Connection level flow control governing received data
     */
    public var flow: FlowControl,
    /**
     * Amount of connection window capacity currently used by outstanding streams.
     */
    public var inFlightData: WindowSize,
    /**
     * The lowest stream ID that is still idle
     */
    internal var nextStreamId: Result<StreamId, StreamIdOverflow>,
    /**
     * The stream ID of the last processed stream
     */
    internal var lastProcessedId: StreamId,
    /**
     * Any streams with a higher ID are ignored.
     *
     * This starts as MAX, but is lowered when a GOAWAY is received.
     *
     * > After sending a GOAWAY frame, the sender can discard frames for
     * > streams initiated by the receiver with identifiers higher than
     * > the identified last stream.
     */
    internal var maxStreamId: StreamId,
    pendingWindowUpdatesCtorArg: Queue<NextWindowUpdate>,
    pendingAcceptCtorArg: Queue<NextAccept>,
    pendingResetExpiredCtorArg: Queue<NextResetExpire>,
    /**
     * How long locally reset streams should ignore received frames
     */
    public var resetDuration: Duration,
    bufferCtorArg: Buffer<Event>,
    /**
     * Refused StreamId, this represents a frame that must be sent out.
     */
    public var refused: StreamId?,
    /**
     * If push promises are allowed to be received.
     */
    public var isPushEnabled: Boolean,
    /**
     * If extended connect protocol is enabled.
     */
    public var isExtendedConnectProtocolEnabled: Boolean,
) {
    /**
     * Streams that have pending window updates
     */
    public var pendingWindowUpdates: Queue<NextWindowUpdate> = pendingWindowUpdatesCtorArg
        internal set

    /**
     * New streams to be accepted
     */
    public var pendingAccept: Queue<NextAccept> = pendingAcceptCtorArg
        internal set

    /**
     * Locally reset streams that should be reaped when they expire
     */
    public var pendingResetExpired: Queue<NextResetExpire> = pendingResetExpiredCtorArg
        internal set

    /**
     * Holds frames that are waiting to be read
     */
    public var buffer: Buffer<Event> = bufferCtorArg
        internal set

    override fun toString(): String = "Recv(initWindowSz=$initWindowSz, flow=$flow, inFlightData=$inFlightData, nextStreamId=$nextStreamId, lastProcessedId=$lastProcessedId, maxStreamId=$maxStreamId, pendingWindowUpdates=$pendingWindowUpdates, pendingAccept=$pendingAccept, pendingResetExpired=$pendingResetExpired, resetDuration=$resetDuration, buffer=$buffer, refused=$refused, isPushEnabled=$isPushEnabled, isExtendedConnectProtocolEnabled=$isExtendedConnectProtocolEnabled)"

    /**
     * Returns the initial receive window size
     */
    public open fun initWindowSz(): WindowSize = this.initWindowSz

    /**
     * Returns the ID of the last processed stream
     */
    public open fun lastProcessedId(): StreamId = this.lastProcessedId

    /**
     * Update state reflecting a new, remotely opened stream
     *
     * Returns the stream state if successful. `None` if refused
     */
    public open fun open(id: StreamId, mode: Open, counts: Counts): Result<StreamId?, Error> {
        check(this.refused == null)
        when (val tryResult = counts.peer().ensureCanOpen(id, mode)) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<StreamId?, Error>(tryResult.errValue())
        }
        val nextId = when (val tryResult = this.nextStreamId()) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<StreamId?, Error>(tryResult.errValue()) }
        if (id < nextId) {
            debug("connection error PROTOCOL_ERROR -- {};", "id ($id) < next_id ($nextId)")
            return Result.Err<StreamId?, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
        }
        this.nextStreamId = id.nextId()
        if (!counts.canIncNumRecvStreams()) {
            this.refused = id
            return Result.Ok<StreamId?, Error>(null)
        }
        return Result.Ok<StreamId?, Error>(id)
    }

    // Note: revisit to see if we can avoid large result here

    /**
     * Transition the stream state based on receiving headers
     *
     * The caller ensures that the frame represents headers and not trailers.
     */
    public open fun recvHeaders(frame: io.github.kotlinmania.frame.Headers, stream: Ptr, counts: Counts): Result<Unit, RecvHeaderBlockError<io.github.kotlinmania.frame.Headers?>> {
        trace("opening stream; init_window={}", this.initWindowSz)
        val isInitial = when (val tryResult = stream.state.recvOpen(frame)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, RecvHeaderBlockError<io.github.kotlinmania.frame.Headers?>>(tryResult.errValue()) }
        if (isInitial) {
            // Note: be smarter about this logic
            if (frame.streamId() > this.lastProcessedId) {
                this.lastProcessedId = frame.streamId()
            }
            // Increment the number of concurrent streams
            counts.incNumRecvStreams(stream)
        }
        if (!stream.contentLength.isHead()) {
            when (val matchVal = frame.fields().get(Header.CONTENT_LENGTH)) {
                null -> {}
                else -> {
                    val contentLength = matchVal
                    val contentLength1 = when (val tryResult = parseU64(contentLength.encodeToByteArray().map { it.toUByte() })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> run {
                        debug("stream error PROTOCOL_ERROR -- {};", "could not parse content-length; stream=${stream.id}")
                        return Result.Err<Unit, RecvHeaderBlockError<io.github.kotlinmania.frame.Headers?>>(RecvHeaderBlockError.from(Error.libraryReset(stream.id, Reason.PROTOCOL_ERROR)))
                    } }
                    stream.contentLength = ContentLength.Remaining(contentLength1)
                    // END_STREAM on headers frame with non-zero content-length is malformed.
                    // https://datatracker.ietf.org/doc/html/rfc9113#section-8.1.1
                    if (frame.isEndStream() && contentLength1 > 0 && frame.pseudo().status.isNoneOr({ status -> status != 204 && status != 304 })) {
                        debug("stream error PROTOCOL_ERROR -- {};", "recv_headers with END_STREAM: content-length is not zero; stream=${stream.id};")
                        return Result.Err<Unit, RecvHeaderBlockError<io.github.kotlinmania.frame.Headers?>>(RecvHeaderBlockError.from(Error.libraryReset(stream.id, Reason.PROTOCOL_ERROR)))
                    }
                }
            }
        }
        if (frame.isOverSize()) {
            // A frame is over size if the decoded header block was bigger than
            // SETTINGS_MAX_HEADER_LIST_SIZE.
            //
            // > A server that receives a larger header block than it is willing
            // > to handle can send an HTTP 431 (Request Header Fields Too
            // > Large) status code [RFC6585]. A client can discard responses
            // > that it cannot process.
            //
            // So, if peer is a server, we'll send a 431. In either case,
            // an error is recorded, which will send a REFUSED_STREAM,
            // since we don't want any of the data frames either.
            debug("stream error REQUEST_HEADER_FIELDS_TOO_LARGE -- recv_headers: frame is over size; stream={:?}", stream.id)
            return if (counts.peer().isServer() && isInitial) {
                val res = io.github.kotlinmania.frame.Headers.new(stream.id, Pseudo.response(StatusCode.REQUEST_HEADER_FIELDS_TOO_LARGE), HeaderMap.new(), OriginalHttp1Headers.new(), null)
                res.setEndStream()
                Result.Err<Unit, RecvHeaderBlockError<io.github.kotlinmania.frame.Headers?>>(RecvHeaderBlockError.Oversize(res))
            } else {
                Result.Err<Unit, RecvHeaderBlockError<io.github.kotlinmania.frame.Headers?>>(RecvHeaderBlockError.Oversize(null))
            }
        }
        val streamId = frame.streamId()
        val headerSize = frame.calculateHeaderListSize()
        val (pseudo, fields, fieldOrder) = frame.intoParts()
        if (pseudo.protocol != null && counts.peer().isServer() && !this.isExtendedConnectProtocolEnabled) {
            debug("stream error PROTOCOL_ERROR -- {};", "cannot use :protocol if extended connect protocol is disabled; stream=${stream.id}")
            return Result.Err<Unit, RecvHeaderBlockError<io.github.kotlinmania.frame.Headers?>>(RecvHeaderBlockError.from(Error.libraryReset(stream.id, Reason.PROTOCOL_ERROR)))
        }
        if (pseudo.status != null && counts.peer().isServer()) {
            debug("stream error PROTOCOL_ERROR -- {};", "cannot use :status header for requests; stream=${stream.id}")
            return Result.Err<Unit, RecvHeaderBlockError<io.github.kotlinmania.frame.Headers?>>(RecvHeaderBlockError.from(Error.libraryReset(stream.id, Reason.PROTOCOL_ERROR)))
        }
        if (!pseudo.isInformational()) {
            val extensions = stream.extensions.clone()
            val message = when (val tryResult = counts.peer().convertPollMessage(pseudo, fields, fieldOrder, headerSize, streamId, extensions)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, RecvHeaderBlockError<io.github.kotlinmania.frame.Headers?>>(RecvHeaderBlockError.from(tryResult.errValue())) }
            // Push the frame onto the stream's recv buffer
            stream.pendingRecv.pushBack(this.buffer, Event.Headers(message))
            stream.deref().notifyRecv()
            // Only servers can receive a headers frame that initiates the stream.
            // This is verified in `Streams` before calling this function.
            if (counts.peer().isServer()) {
                // Correctness: never push a stream to `pendingAccept` without having the
                // corresponding headers frame pushed to `stream.pendingRecv`.
                this.pendingAccept.push(stream, { wArg0 -> NextAccept.isQueued(wArg0) }, { wArg0 -> NextAccept.next(wArg0) }, { wArg0, wArg1 -> NextAccept.setNext(wArg0, wArg1) }, { wArg0, wArg1 -> NextAccept.setQueued(wArg0, wArg1) })
            }
        } else {
            // This is an informational response (1xx status code)
            // Convert to response and store it for polling
            val extensions1 = stream.extensions.clone()
            val message1 = when (val tryResult = counts.peer().convertPollMessage(pseudo, fields, fieldOrder, headerSize, streamId, extensions1)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, RecvHeaderBlockError<io.github.kotlinmania.frame.Headers?>>(RecvHeaderBlockError.from(tryResult.errValue())) }
            trace("Received informational response: stream_id={:?}", streamId)
            // Push the informational response onto the stream's recv buffer
            // with a special event type so it can be polled separately
            stream.pendingRecv.pushBack(this.buffer, Event.InformationalHeaders(message1))
            stream.deref().notifyRecv()
        }
        return Result.Ok<Unit, RecvHeaderBlockError<io.github.kotlinmania.frame.Headers?>>(Unit)
    }

    /**
     * Called by the server to get the request
     *
     * # Panics
     *
     * Panics if `stream.pendingRecv` has no `Event.Headers` queued.
     */
    public open fun takeRequest(stream: Ptr): Request<Unit> =
        run {
            val matchVal = stream.pendingRecv.popFront(this.buffer)
            when {
                matchVal != null && matchVal is Event.Headers && matchVal.value is PollMessage.Server -> {
                    val (request) = (matchVal as Event.Headers).value as PollMessage.Server
                    request
                }
                else -> error("server stream queue must start with Headers")
            }
        }

    /**
     * Called by the client to get pushed response
     */
    public open fun pollPushed(cx: Context, stream: Ptr): Poll<Result<Pair<Request<Unit>, Key>, Error>?> {
        val ppp = stream.pendingPushPromises.take()
        val pushed =
            ppp.pop(stream.storeMut())?.let({ pushed ->
                run {
                    val matchVal = pushed.pendingRecv.popFront(this.buffer)
                    when {
                        matchVal != null && matchVal is Event.Headers && matchVal.value is PollMessage.Server -> {
                            val (headers) = (matchVal as Event.Headers).value as PollMessage.Server
                            Pair(headers, pushed.key())
                        }
                        // When frames are pushed into the queue, it is verified that
                        // the first frame is a HEADERS frame.
                        else -> error("Headers not set on pushed stream")
                    }
                }
            })
        stream.pendingPushPromises = ppp
        return if (pushed != null) {
            val p = pushed
            Poll.Ready(Result.Ok(p))
        } else {
            val isOpen = when (val tryResult = stream.state.ensureRecvOpen()) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
            if (isOpen) {
                stream.pushTask = cx.waker().clone()
                Poll.Pending
            } else {
                Poll.Ready(null)
            }
        }
    }

    /**
     * Called by the client to get the response
     */
    public open fun pollResponse(cx: Context, stream: Ptr): Poll<Result<Response<Unit>, Error>> {
        // Skip over any interim informational headers to find the main response
        while (true) {
            run {
                val matchVal = stream.pendingRecv.popFront(this.buffer)
                when {
                    matchVal != null && matchVal is Event.Headers && matchVal.value is PollMessage.Client -> {
                        val (response) = (matchVal as Event.Headers).value as PollMessage.Client
                        return Poll.Ready(Result.Ok(response))
                    }
                    matchVal != null && matchVal is Event.InformationalHeaders -> {
                        trace("Skipping informational response in poll_response - should be consumed via poll_informational; stream_id={:?}", stream.id)
                    }
                    matchVal != null -> {
                        val evt = matchVal
                        warn("poll_response called after response returned: {evt:?}")
                        return Poll.Ready(Result.Err(Error.libraryGoAway(Reason.INTERNAL_ERROR)))
                    }
                    else -> {
                        if (!when (val tryResult = stream.state.ensureRecvOpen()) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }) {
                            debug("stream error PROTOCOL_ERROR -- {};", "poll_response: stream=${stream.id} is not opened;")
                            return Poll.Ready(Result.Err(Error.libraryReset(stream.id, Reason.PROTOCOL_ERROR)))
                        }
                        stream.recvTask = cx.waker().clone()
                        return Poll.Pending
                    }
                }
            }
        }
    }

    /**
     * Called by the client to get informational responses (1xx status codes)
     */
    public open fun pollInformational(cx: Context, stream: Ptr): Poll<Result<Response<Unit>, Error>?> {
        // Try to pop the front event and check if it's an informational response
        // If it's not, we put it back
        when (val matchVal = stream.pendingRecv.popFront(this.buffer)) {
            null -> {}
            else -> {
                val event = matchVal
                when {
                    event is Event.InformationalHeaders && event.value is PollMessage.Client -> {
                        val (response) = event.value as PollMessage.Client
                        // Found an informational response, return it
                        return Poll.Ready(Result.Ok(response))
                    }
                    else -> {
                        val other = event
                        // Not an informational response, put it back at the front
                        stream.pendingRecv.pushFront(this.buffer, other)
                    }
                }
            }
        }
        // No informational response available at the front
        return if (when (val tryResult = stream.state.ensureRecvOpen()) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }) {
            // Request to get notified once more frames arrive
            stream.recvTask = cx.waker().clone()
            Poll.Pending
        } else {
            // No more frames will be received
            Poll.Ready(null)
        }
    }

    /**
     * Transition the stream based on receiving trailers
     */
    public open fun recvTrailers(frame: io.github.kotlinmania.frame.Headers, stream: Ptr): Result<Unit, Error> {
        // Transition the state
        when (val tryResult = stream.state.recvClose()) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue())
        }
        if (stream.deref().ensureContentLengthZero().isErr()) {
            debug("stream error PROTOCOL_ERROR -- {};", "recv_trailers: content-length is not zero; stream=${stream.id};")
            return Result.Err<Unit, Error>(Error.libraryReset(stream.id, Reason.PROTOCOL_ERROR))
        }
        val trailers = frame.intoFields()
        // Push the frame onto the stream's recv buffer
        stream.pendingRecv.pushBack(this.buffer, Event.Trailers(trailers))
        stream.deref().notifyRecv()
        return Result.Ok<Unit, Error>(Unit)
    }

    /**
     * Releases capacity of the connection
     */
    public open fun releaseConnectionCapacity(capacity: WindowSize, task: Waker?) {
        var task1 = task
        trace("release_connection_capacity; size={}, connection in_flight_data={}", capacity, this.inFlightData)
        // Decrement in-flight data
        this.inFlightData -= capacity
        // Assign capacity to connection
        // Note: proper error handling
        val res = this.flow.assignCapacity(capacity)
        check(res.isOk())
        if (this.flow.unclaimedCapacity() != null) {
            run {
                val matchVal = task1.also { task1 = null }
                if (matchVal != null) {
                    val task2 = matchVal
                    task2.wake()
                } else {}
            }
        } else {}
    }

    /**
     * Releases capacity back to the connection & stream
     */
    public open fun releaseCapacity(capacity: WindowSize, stream: Ptr, task: Waker?): Result<Unit, UserError> {
        var task1 = task
        trace("release_capacity; size={}", capacity)
        if (capacity > stream.inFlightRecvData) {
            return Result.Err<Unit, UserError>(UserError.ReleaseCapacityTooBig)
        }
        this.releaseConnectionCapacity(capacity, task1)
        // Decrement in-flight data
        stream.inFlightRecvData -= capacity
        // Assign capacity to stream
        // Note: proper error handling
        val res = stream.recvFlow.assignCapacity(capacity)
        check(res.isOk())
        if (stream.recvFlow.unclaimedCapacity() != null) {
            // Queue the stream for sending the WINDOW_UPDATE frame.
            this.pendingWindowUpdates.push(stream, { wArg0 -> NextWindowUpdate.isQueued(wArg0) }, { wArg0 -> NextWindowUpdate.next(wArg0) }, { wArg0, wArg1 -> NextWindowUpdate.setNext(wArg0, wArg1) }, { wArg0, wArg1 -> NextWindowUpdate.setQueued(wArg0, wArg1) })
            when (val matchVal = task1.also { task1 = null }) {
                null -> {}
                else -> {
                    val task2 = matchVal
                    task2.wake()
                }
            }
        }
        return Result.Ok<Unit, UserError>(Unit)
    }

    /**
     * Release any unclaimed capacity for a closed stream.
     */
    public open fun releaseClosedCapacity(stream: Ptr, task: Waker?) {
        check(stream.refCount == 0)
        if (stream.inFlightRecvData == 0) {
            return
        }
        trace("auto-release closed stream ({:?}) capacity: {:?}", stream.id, stream.inFlightRecvData)
        this.releaseConnectionCapacity(stream.inFlightRecvData, task)
        stream.inFlightRecvData = 0
        this.clearRecvBuffer(stream.deref())
    }

    /**
     * Set the "target" connection window size.
     *
     * By default, all new connections start with 64kb of window size. As
     * streams used and release capacity, we will send WindowUpdates for the
     * connection to bring it back up to the initial "target".
     *
     * Setting a target means that we will try to tell the peer about
     * WindowUpdates so the peer knows it has about `target` window to use
     * for the whole connection.
     *
     * The `task` is an optional parked task for the `Connection` that might
     * be blocked on needing more window capacity.
     */
    public open fun setTargetConnectionWindow(target: WindowSize, task: Waker?): Result<Unit, Reason> {
        var task1 = task
        trace("set_target_connection_window; target={}; available={}, reserved={}", target, this.flow.available(), this.inFlightData)
        // The current target connection window is our `available` plus any
        // in-flight data reserved by streams.
        //
        // Update the flow controller with the difference between the new
        // target and the current target.
        val current = when (val tryResult = this.flow.available().add(this.inFlightData)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, Reason>((tryResult.errValue() as Reason)); else -> error("Unexpected Result variant: $tryResult") }.checkedSize()
        if (target > current) {
            when (val tryResult = this.flow.assignCapacity(target - current)) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err<Unit, Reason>(tryResult.errValue())
            }
        } else {
            when (val tryResult = this.flow.claimCapacity(current - target)) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err<Unit, Reason>(tryResult.errValue())
            }
        }
        // If changing the target capacity means we gained a bunch of capacity,
        // enough that we went over the update threshold, then schedule sending
        // a connection WINDOW_UPDATE.
        if (this.flow.unclaimedCapacity() != null) {
            run {
                val matchVal = task1.also { task1 = null }
                if (matchVal != null) {
                    val task2 = matchVal
                    task2.wake()
                } else {}
            }
        } else {}
        return Result.Ok<Unit, Reason>(Unit)
    }

    public open fun applyLocalSettings(settings: Settings, store: Store): Result<Unit, Error> {
        when (val matchVal = settings.config.enableConnectProtocol.map({ v -> v != 0 })) {
            null -> {}
            else -> {
                val value = matchVal
                this.isExtendedConnectProtocolEnabled = value
            }
        }
        when (val matchVal1 = settings.config.initialWindowSize) {
            null -> {}
            else -> {
                val target = matchVal1
                val oldSz = this.initWindowSz
                this.initWindowSz = target
                trace("update_initial_window_size; new={}; old={}", target, oldSz)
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
                when (target.cmp(oldSz)) {
                    Ordering.Less -> {
                        // We must decrease the (local) window on every open stream.
                        val dec = oldSz - target
                        trace("decrementing all windows; dec={}", dec)
                        when (val tryResult = store.tryForEach(
                            closure@{ stream ->
                                when (val tryResult = stream.recvFlow.decRecvWindow(dec).mapErr({ Error.libraryGoAway(it) })) {
                                    is Result.Ok<*, *> -> tryResult.okValue()
                                    is Result.Err<*, *> -> return@closure Result.Err<Unit, Error>(tryResult.errValue())
                                }
                                Result.Ok<Any?, Error>(Unit)
                            },
                        )) {
                            is Result.Ok<*, *> -> tryResult.okValue()
                            is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue())
                        }
                    }
                    Ordering.Greater -> {
                        // We must increase the (local) window on every open stream.
                        val inc = target - oldSz
                        trace("incrementing all windows; inc={}", inc)
                        when (val tryResult = store.tryForEach(
                            closure1@{ stream ->
                                // Note: Shouldn't the peer have already noticed our
                                // overflow and sent us a GOAWAY?
                                when (val tryResult = stream.recvFlow.incWindow(inc).mapErr({ Error.libraryGoAway(it) })) {
                                    is Result.Ok<*, *> -> tryResult.okValue()
                                    is Result.Err<*, *> -> return@closure1 Result.Err<Unit, Error>(tryResult.errValue())
                                }
                                when (val tryResult = stream.recvFlow.assignCapacity(inc).mapErr({ Error.libraryGoAway(it) })) {
                                    is Result.Ok<*, *> -> tryResult.okValue()
                                    is Result.Err<*, *> -> return@closure1 Result.Err<Unit, Error>(tryResult.errValue())
                                }
                                Result.Ok<Any?, Error>(Unit)
                            },
                        )) {
                            is Result.Ok<*, *> -> tryResult.okValue()
                            is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue())
                        }
                    }
                    Ordering.Equal -> Unit
                }
            }
        }
        return Result.Ok<Unit, Error>(Unit)
    }

    public open fun isEndStream(stream: Ptr): Boolean {
        if (!stream.state.isRecvEndStream()) {
            return false
        }
        return stream.pendingRecv.isEmpty()
    }

    public open fun recvData(frame: io.github.kotlinmania.frame.Data, stream: Ptr): Result<Unit, Error> {
        // could include padding
        val sz = frame.flowControlledLen()
        // This should have been enforced at the codec.FramedRead layer, so
        // this is just a sanity check.
        check(sz <= MAX_WINDOW_SIZE.toInt())
        val sz1 = sz.toUInt()
        val isIgnoringFrame = stream.state.isLocalError()
        if (!isIgnoringFrame && !stream.state.isRecvStreaming()) {
            debug("connection error PROTOCOL_ERROR -- {};", "unexpected DATA frame; stream=${stream.id}")
            return Result.Err<Unit, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
        }
        trace("recv_data; size={}; connection={}; stream={}", sz1, this.flow.windowSize(), stream.recvFlow.windowSize())
        if (isIgnoringFrame) {
            trace("recv_data; frame ignored on locally reset {:?} for some time", stream.id)
            return this.ignoreData(sz1)
        }
        // Ensure that there is enough capacity on the connection before acting
        // on the stream.
        when (val tryResult = this.consumeConnectionWindow(sz1)) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue())
        }
        if (stream.recvFlow.windowSize() < sz1) {
            // http://httpwg.org/specs/rfc7540.html#WINDOW_UPDATE
            // > A receiver MAY respond with a stream error (Section 5.4.2) or
            // > connection error (Section 5.4.1) of type FLOW_CONTROL_ERROR if
            // > it is unable to accept a frame.
            //
            // So, for violating the **stream** window, we can send either a
            // stream or connection error. We've opted to send a stream
            // error.
            return Result.Err<Unit, Error>(Error.libraryReset(stream.id, Reason.FLOW_CONTROL_ERROR))
        }
        // use payload len, padding doesn't count for content-length
        if (stream.deref().decContentLength(frame.payload().len()).isErr()) {
            debug("stream error PROTOCOL_ERROR -- {};", "recv_data: content-length overflow; stream=${stream.id}; len=${frame.payload().len()}")
            return Result.Err<Unit, Error>(Error.libraryReset(stream.id, Reason.PROTOCOL_ERROR))
        }
        if (frame.isEndStream()) {
            if (stream.deref().ensureContentLengthZero().isErr()) {
                debug("stream error PROTOCOL_ERROR -- {};", "recv_data: content-length underflow; stream=${stream.id}; len=${frame.payload().len()}")
                return Result.Err<Unit, Error>(Error.libraryReset(stream.id, Reason.PROTOCOL_ERROR))
            }
            if (stream.state.recvClose().isErr()) {
                debug("connection error PROTOCOL_ERROR -- {};", "recv_data: failed to transition to closed state; stream=${stream.id}")
                return Result.Err<Unit, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
            }
        }
        // Received a frame, but no one cared about it. fix issue#648
        if (!stream.isRecv) {
            trace("recv_data; frame ignored on stream release {:?} for some time", stream.id)
            this.releaseConnectionCapacity(sz1, null)
            return Result.Ok<Unit, Error>(Unit)
        }
        // Update stream level flow control
        when (val tryResult = stream.recvFlow.sendData(sz1).mapErr({ Error.libraryGoAway(it) })) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue())
        }
        // Track the data as in-flight
        stream.inFlightRecvData += sz1
        // We auto-release the padded length, since the user cannot.
        when (val matchVal = frame.paddedLen()) {
            null -> {}
            else -> {
                val paddedLen = matchVal
                trace("recv_data; auto-releasing padded length of {:?} for {:?}", paddedLen, stream.id)
                val res = this.releaseCapacity(paddedLen.into(), stream, null)
                // cannot fail, we JUST added more inFlight data above.
                check(res.isOk())
            }
        }
        val event = Event.Data(frame.intoPayload())
        // Push the frame onto the recv buffer
        stream.pendingRecv.pushBack(this.buffer, event)
        stream.deref().notifyRecv()
        return Result.Ok<Unit, Error>(Unit)
    }

    public open fun ignoreData(sz: WindowSize): Result<Unit, Error> {
        // Ensure that there is enough capacity on the connection...
        when (val tryResult = this.consumeConnectionWindow(sz)) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue())
        }
        // Since we are ignoring this frame,
        // we aren't returning the frame to the user. That means they
        // have no way to release the capacity back to the connection. So
        // we have to release it automatically.
        //
        // This call doesn't send a WINDOW_UPDATE immediately, just marks
        // the capacity as available to be reclaimed. When the available
        // capacity meets a threshold, a WINDOW_UPDATE is then sent.
        this.releaseConnectionCapacity(sz, null)
        return Result.Ok<Unit, Error>(Unit)
    }

    public open fun consumeConnectionWindow(sz: WindowSize): Result<Unit, Error> {
        if (this.flow.windowSize() < sz) {
            debug("connection error FLOW_CONTROL_ERROR -- window_size ({:?}) < sz ({:?});", this.flow.windowSize(), sz)
            return Result.Err<Unit, Error>(Error.libraryGoAway(Reason.FLOW_CONTROL_ERROR))
        }
        // Update connection level flow control
        when (val tryResult = this.flow.sendData(sz).mapErr({ Error.libraryGoAway(it) })) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue())
        }
        // Track the data as in-flight
        this.inFlightData += sz
        return Result.Ok<Unit, Error>(Unit)
    }

    public open fun recvPushPromise(frame: io.github.kotlinmania.frame.PushPromise, stream: Ptr): Result<Unit, Error> {
        when (val tryResult = stream.state.reserveRemote()) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue())
        }
        if (frame.isOverSize()) {
            // A frame is over size if the decoded header block was bigger than
            // SETTINGS_MAX_HEADER_LIST_SIZE.
            //
            // > A server that receives a larger header block than it is willing
            // > to handle can send an HTTP 431 (Request Header Fields Too
            // > Large) status code [RFC6585]. A client can discard responses
            // > that it cannot process.
            //
            // So, if peer is a server, we'll send a 431. In either case,
            // an error is recorded, which will send a PROTOCOL_ERROR,
            // since we don't want any of the data frames either.
            debug("stream error PROTOCOL_ERROR -- recv_push_promise: headers frame is over size; promised_id={:?};", frame.promisedId())
            return Result.Err<Unit, Error>(Error.libraryReset(frame.promisedId(), Reason.PROTOCOL_ERROR))
        }
        val promisedId = frame.promisedId()
        val headerSize = frame.calculateHeaderListSize()
        val (pseudo, fields, fieldOrder) = frame.intoParts()
        // Note we can probably mem.take them here, but will need to be tested for side-effects
        val req = when (val tryResult = Peer.convertPollMessage(pseudo, fields, fieldOrder, headerSize, promisedId, stream.extensions.clone())) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue()) }
        when (val matchVal = io.github.kotlinmania.frame.PushPromise.validateRequest(req)) {
            is Result.Err -> {
                val e = matchVal.errValue()
                when (e) {
                    PushPromiseHeaderError.NotSafeAndCacheable -> debug("stream error PROTOCOL_ERROR -- {};", "recv_push_promise: method ${req.method()} is not safe and cacheable; promised_id=$promisedId")
                    is PushPromiseHeaderError.InvalidContentLength -> {
                        val (e1) = e
                        debug("stream error PROTOCOL_ERROR -- {};", "recv_push_promise; promised request has invalid content-length $e1; promised_id=$promisedId")
                    }
                }
                return Result.Err<Unit, Error>(Error.libraryReset(promisedId, Reason.PROTOCOL_ERROR))
            }
            else -> {}
        }
        stream.pendingRecv.pushBack(this.buffer, Event.Headers(peer.PollMessage.Server(req)))
        stream.deref().notifyRecv()
        stream.deref().notifyPush()
        return Result.Ok<Unit, Error>(Unit)
    }

    /**
     * Ensures that `id` is not in the `Idle` state.
     */
    public open fun ensureNotIdle(id: StreamId): Result<Unit, Reason> {
        run {
            val matchVal = this.nextStreamId
            if (matchVal is Result.Ok) {
                val next = matchVal.okValue()
                if (id >= next) {
                    debug("stream ID implicitly closed, PROTOCOL_ERROR; stream={:?}", id)
                    return Result.Err<Unit, Reason>(Reason.PROTOCOL_ERROR)
                } else {}
            } else {}
        }
        // if nextStreamId is overflowed, that's ok.
        return Result.Ok<Unit, Reason>(Unit)
    }

    /**
     * Handle remote sending an explicit RST_STREAM.
     */
    public open fun recvReset(frame: Reset, stream: Stream, counts: Counts): Result<Unit, Error> {
        // Reseting a stream that the user hasn't accepted is possible,
        // but should be done with care. These streams will continue
        // to take up memory in the accept queue, but will no longer be
        // counted as "concurrent" streams.
        //
        // So, we have a separate limit for these.
        //
        // See https://github.com/hyperium/hyper/issues/2877
        if (stream.isPendingAccept) {
            if (counts.canIncNumRemoteResetStreams()) {
                counts.incNumRemoteResetStreams()
            } else {
                warn("recv_reset; remotely-reset pending-accept streams reached limit ({:?})", counts.maxRemoteResetStreams())
                return Result.Err<Unit, Error>(Error.libraryGoAwayData(Reason.ENHANCE_YOUR_CALM, "too_many_resets"))
            }
        }
        // Notify the stream
        stream.state.recvReset(frame, stream.isPendingSend)
        stream.notifySend()
        stream.notifyRecv()
        stream.notifyPush()
        return Result.Ok<Unit, Error>(Unit)
    }

    /**
     * Handle a connection-level error
     */
    public open fun handleError(err: Error, stream: Stream) {
        // Receive an error
        stream.state.handleError(err)
        // If a receiver is waiting, notify it
        stream.notifySend()
        stream.notifyRecv()
        stream.notifyPush()
    }

    public open fun goAway(lastProcessedId: StreamId) {
        check(this.maxStreamId >= lastProcessedId)
        this.maxStreamId = lastProcessedId
    }

    public open fun recvEof(stream: Stream) {
        stream.state.recvEof()
        stream.notifySend()
        stream.notifyRecv()
        stream.notifyPush()
    }

    public open fun clearRecvBuffer(stream: Stream) {
        while (stream.pendingRecv.popFront(this.buffer) != null) {
            // drop it
        }
    }

    /**
     * Get the max ID of streams we can receive.
     *
     * This gets lowered if we send a GOAWAY frame.
     */
    public open fun maxStreamId(): StreamId = this.maxStreamId

    public open fun nextStreamId(): Result<StreamId, Error> =
        when (val matchVal = this.nextStreamId) {
            is Result.Ok -> {
                val id = matchVal.okValue()
                Result.Ok<StreamId, Error>(id)
            }
            else -> {
                Result.Err<StreamId, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
            }
        }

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
                // !Peer.isLocalInit should have been called beforehand
                check(id.isServerInitiated() == nextId.isServerInitiated())
                if (id >= nextId) {
                    this.nextStreamId = id.nextId()
                }
            }
            else -> {}
        }
    }

    /**
     * Returns true if the remote peer can reserve a stream with the given ID.
     */
    public open fun ensureCanReserve(): Result<Unit, Error> {
        if (!this.isPushEnabled) {
            debug("connection error PROTOCOL_ERROR -- {};", "recv_push_promise: push is disabled")
            return Result.Err<Unit, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
        }
        return Result.Ok<Unit, Error>(Unit)
    }

    /**
     * Add a locally reset stream to queue to be eventually reaped.
     */
    public open fun enqueueResetExpiration(stream: Ptr, counts: Counts) {
        if (!stream.state.isLocalError() || stream.deref().isPendingResetExpiration()) {
            return
        }
        if (counts.canIncNumResetStreams()) {
            counts.incNumResetStreams()
            trace("enqueue_reset_expiration; {:?}", stream.id)
            this.pendingResetExpired.push(stream, { wArg0 -> NextResetExpire.isQueued(wArg0) }, { wArg0 -> NextResetExpire.next(wArg0) }, { wArg0, wArg1 -> NextResetExpire.setNext(wArg0, wArg1) }, { wArg0, wArg1 -> NextResetExpire.setQueued(wArg0, wArg1) })
        } else {
            trace("enqueue_reset_expiration; dropped {:?}, over max_concurrent_reset_streams", stream.id)
        }
    }

    /**
     * Send any pending refusals.
     */
    public open fun <T, B> sendPendingRefusal(cx: Context, dst: Codec<T, Prioritized<B>>): Poll<Result<Unit, Error>> where T : AsyncWrite, B : Buf {
        when (val matchVal = this.refused) {
            null -> {}
            else -> {
                val streamId = matchVal
                when (val tryResult = when (val matchVal1 = dst.pollReady(cx)) {
                    is Poll.Ready -> {
                        val (r) = matchVal1
                        r
                    }
                    Poll.Pending -> {
                        return Poll.Pending
                    }
                }) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                }
                // Create the RST_STREAM frame
                val frame = Reset.new(streamId, Reason.REFUSED_STREAM)
                // Buffer the frame
                when (val tryResult = dst.buffer(frame.into())) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                }
            }
        }
        this.refused = null
        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    }

    public open fun clearExpiredResetStreams(store: Store, counts: Counts) {
        if (!this.pendingResetExpired.isEmpty()) {
            val now = Instant.now()
            val resetDuration = this.resetDuration
            while (true) {
                val matchVal = this.pendingResetExpired.popIf(store, closure2@{ stream ->
                    val resetAt = stream.resetAt ?: run {
                        warn("h2 proto stream: reset_at must be set if in queue; force expired; report bug to rama")
                        return@closure2 true
                    }
                    // rust-lang/rust#86470 tracks a bug in the standard library where `Instant`
                    // subtraction can panic (because, on some platforms, `Instant` isn't actually
                    // monotonic). We use a saturating operation to avoid this panic here.
                    now.saturatingDurationSince(resetAt) > resetDuration
                }, { wArg0 -> NextResetExpire.isQueued(wArg0) }, { wArg0 -> NextResetExpire.next(wArg0) }, { wArg0, wArg1 -> NextResetExpire.setQueued(wArg0, wArg1) }, { wArg0 -> NextResetExpire.takeNext(wArg0) })
                if (matchVal == null) break
                val stream = matchVal
                counts.transitionAfter(stream, true)
            }
        }
    }

    public open fun clearQueues(clearPendingAccept: Boolean, store: Store, counts: Counts) {
        this.clearStreamWindowUpdateQueue(store, counts)
        this.clearAllResetStreams(store, counts)
        if (clearPendingAccept) {
            this.clearAllPendingAccept(store, counts)
        }
    }

    public open fun clearStreamWindowUpdateQueue(store: Store, counts: Counts) {
        while (true) {
            val matchVal = this.pendingWindowUpdates.pop(store, { wArg0 -> NextWindowUpdate.isQueued(wArg0) }, { wArg0 -> NextWindowUpdate.next(wArg0) }, { wArg0, wArg1 -> NextWindowUpdate.setQueued(wArg0, wArg1) }, { wArg0 -> NextWindowUpdate.takeNext(wArg0) })
            if (matchVal == null) break
            val stream = matchVal
            counts.transition(stream, { _, stream1 ->
                trace("clear_stream_window_update_queue; stream={:?}", stream1.id)
            })
        }
    }

    /**
     * Called on EOF
     */
    public open fun clearAllResetStreams(store: Store, counts: Counts) {
        while (true) {
            val matchVal = this.pendingResetExpired.pop(store, { wArg0 -> NextResetExpire.isQueued(wArg0) }, { wArg0 -> NextResetExpire.next(wArg0) }, { wArg0, wArg1 -> NextResetExpire.setQueued(wArg0, wArg1) }, { wArg0 -> NextResetExpire.takeNext(wArg0) })
            if (matchVal == null) break
            val stream = matchVal
            counts.transitionAfter(stream, true)
        }
    }

    public open fun clearAllPendingAccept(store: Store, counts: Counts) {
        while (true) {
            val matchVal = this.pendingAccept.pop(store, { wArg0 -> NextAccept.isQueued(wArg0) }, { wArg0 -> NextAccept.next(wArg0) }, { wArg0, wArg1 -> NextAccept.setQueued(wArg0, wArg1) }, { wArg0 -> NextAccept.takeNext(wArg0) })
            if (matchVal == null) break
            val stream = matchVal
            counts.transitionAfter(stream, false)
        }
    }

    public open fun <T, B> pollComplete(cx: Context, store: Store, counts: Counts, dst: Codec<T, Prioritized<B>>): Poll<Result<Unit, Error>> where T : AsyncWrite, B : Buf {
        when (val tryResult = when (val matchVal = this.sendConnectionWindowUpdate(cx, dst)) {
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
        when (val tryResult = when (val matchVal1 = this.sendStreamWindowUpdates(cx, store, counts, dst)) {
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
        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    }

    /**
     * Send connection level window update
     */
    public open fun <T, B> sendConnectionWindowUpdate(cx: Context, dst: Codec<T, Prioritized<B>>): Poll<Result<Unit, Error>> where T : AsyncWrite, B : Buf {
        when (val matchVal = this.flow.unclaimedCapacity()) {
            null -> {}
            else -> {
                val incr = matchVal
                val frame = WindowUpdate.new(StreamId.zero(), incr)
                when (val tryResult = when (val matchVal1 = dst.pollReady(cx)) {
                    is Poll.Ready -> {
                        val (r) = matchVal1
                        r
                    }
                    Poll.Pending -> {
                        return Poll.Pending
                    }
                }) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                }
                // Buffer the WINDOW_UPDATE frame
                when (val tryResult = dst.buffer(frame.into())) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                }
                // Update flow control
                when (val tryResult = this.flow.incWindow(incr).mapErr({ reason ->
                    warn("h2 stream recv: unexpected update flow control error: reason = {reason}")
                    Error.libraryGoAway(reason)
                })) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                }
            }
        }
        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    }

    /**
     * Send stream level window update
     */
    public open fun <T, B> sendStreamWindowUpdates(cx: Context, store: Store, counts: Counts, dst: Codec<T, Prioritized<B>>): Poll<Result<Unit, Error>> where T : AsyncWrite, B : Buf {
        while (true) {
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
            // Get the next stream
            val stream = this.pendingWindowUpdates.pop(store, { wArg0 -> NextWindowUpdate.isQueued(wArg0) }, { wArg0 -> NextWindowUpdate.next(wArg0) }, { wArg0, wArg1 -> NextWindowUpdate.setQueued(wArg0, wArg1) }, { wArg0 -> NextWindowUpdate.takeNext(wArg0) }) ?: return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
            when (val tryResult = counts.transition(stream, closure3@{ _, stream1 ->
                trace("pending_window_updates -- pop; stream={:?}", stream1.id)
                check(!stream1.isPendingWindowUpdate)
                if (!stream1.state.isRecvStreaming()) {
                    // No need to send window updates on the stream if the stream is
                    // no longer receiving data.
                    //
                    // Note: is this correct? We could possibly send a window
                    // update on a ReservedRemote stream if we already know
                    // we want to stream the data faster...
                    return@closure3 Result.Ok<Any?, Error>(Unit)
                }
                // Note: de-dup
                when (val matchVal1 = stream1.recvFlow.unclaimedCapacity()) {
                    null -> {}
                    else -> {
                        val incr = matchVal1
                        // Create the WINDOW_UPDATE frame
                        val frame = WindowUpdate.new(stream1.id, incr)
                        // Buffer it
                        when (val tryResult = dst.buffer(frame.into())) {
                            is Result.Ok<*, *> -> tryResult.okValue()
                            is Result.Err<*, *> -> return@closure3 Result.Err(tryResult.errValue())
                        }
                        // Update flow control
                        when (val tryResult = stream1.recvFlow.incWindow(incr).mapErr({ reason ->
                            warn("h2 proto stream: unexpected flow control state error: reason = {reason}")
                            Error.libraryGoAway(reason)
                        })) {
                            is Result.Ok<*, *> -> tryResult.okValue()
                            is Result.Err<*, *> -> return@closure3 Result.Err(tryResult.errValue())
                        }
                    }
                }
                Result.Ok<Unit, Any?>(Unit)
            })) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                else -> error("Unexpected Result variant: $tryResult")
            }
        }
    }

    public open fun nextIncoming(store: Store): Key? = this.pendingAccept.pop(store, { wArg0 -> NextAccept.isQueued(wArg0) }, { wArg0 -> NextAccept.next(wArg0) }, { wArg0, wArg1 -> NextAccept.setQueued(wArg0, wArg1) }, { wArg0 -> NextAccept.takeNext(wArg0) })?.let({ ptr -> ptr.key() })

    public open fun pollData(cx: Context, stream: Stream): Poll<Result<Bytes, Error>?> =
        run {
            val matchVal = stream.pendingRecv.popFront(this.buffer)
            when {
                matchVal != null && matchVal is Event.Data -> {
                    val (payload) = matchVal as Event.Data
                    Poll.Ready(Result.Ok(payload))
                }
                matchVal != null -> {
                    val event = matchVal
                    // Frame is trailer
                    stream.pendingRecv.pushFront(this.buffer, event)
                    // Notify the recv task. This is done just in case
                    // `pollTrailers` was called.
                    //
                    // It is very likely that `notifyRecv` will just be a no-op (as
                    // the task will be None), so this isn't really much of a
                    // performance concern. It also means we don't have to track
                    // state to see if `pollTrailers` was called before `pollData`
                    // returned `None`.
                    stream.notifyRecv()
                    // No more data frames
                    Poll.Ready(null)
                }
                else -> this.scheduleRecv(cx, stream)
            }
        }

    public open fun pollTrailers(cx: Context, stream: Stream): Poll<Result<HeaderMap, Error>?> =
        run {
            val matchVal = stream.pendingRecv.popFront(this.buffer)
            when {
                matchVal != null && matchVal is Event.Trailers -> {
                    val (trailers) = matchVal as Event.Trailers
                    Poll.Ready(Result.Ok(trailers))
                }
                matchVal != null -> {
                    val event = matchVal
                    // Frame is not trailers.. not ready to poll trailers yet.
                    stream.pendingRecv.pushFront(this.buffer, event)
                    Poll.Pending
                }
                else -> this.scheduleRecv(cx, stream)
            }
        }

    public open fun <T> scheduleRecv(cx: Context, stream: Stream): Poll<Result<T, Error>?> {
        return if (when (val tryResult = stream.state.ensureRecvOpen()) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }) {
            // Request to get notified once more frames arrive
            stream.recvTask = cx.waker().clone()
            Poll.Pending
        } else {
            // No more frames will be received
            Poll.Ready(null)
        }
    }

    public companion object {
        public operator fun invoke(
            initWindowSz: WindowSize,
            flow: FlowControl,
            inFlightData: WindowSize,
            nextStreamId: Result<StreamId, StreamIdOverflow>,
            lastProcessedId: StreamId,
            maxStreamId: StreamId,
            pendingWindowUpdates: Queue<NextWindowUpdate>,
            pendingAccept: Queue<NextAccept>,
            pendingResetExpired: Queue<NextResetExpire>,
            resetDuration: Duration,
            buffer: Buffer<Event>,
            refused: StreamId?,
            isPushEnabled: Boolean,
            isExtendedConnectProtocolEnabled: Boolean,
        ): Recv = Recv(
            initWindowSz = initWindowSz,
            flow = flow,
            inFlightData = inFlightData,
            nextStreamId = nextStreamId,
            lastProcessedId = lastProcessedId,
            maxStreamId = maxStreamId,
            pendingWindowUpdatesCtorArg = pendingWindowUpdates,
            pendingAcceptCtorArg = pendingAccept,
            pendingResetExpiredCtorArg = pendingResetExpired,
            resetDuration = resetDuration,
            bufferCtorArg = buffer,
            refused = refused,
            isPushEnabled = isPushEnabled,
            isExtendedConnectProtocolEnabled = isExtendedConnectProtocolEnabled,
        )

        public fun tryNew(peer: Dyn, config: Config): Result<Recv, Error> {
            val nextStreamId =
                if (peer.isServer()) {
                    1
                } else {
                    2
                }
            var flow = FlowControl.new()
            // connections always have the default window size,
            // regardless of settings
            when (val tryResult = flow.incWindow(DEFAULT_INITIAL_WINDOW_SIZE).mapErr({ reason ->
                warn("h2 proto: stream recv: invalid initial remote window size: reason = {reason}; report bug to rama")
                Error.libraryGoAway(reason)
            })) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err<Recv, Error>(tryResult.errValue())
            }
            when (val tryResult = flow.assignCapacity(DEFAULT_INITIAL_WINDOW_SIZE).mapErr({ reason ->
                warn("h2 proto: stream recv: failed to assign initial window size capacity: reason = {reason}; report bug to rama")
                Error.libraryGoAway(reason)
            })) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err<Recv, Error>(tryResult.errValue())
            }
            return Result.Ok<Recv, Error>(Recv(initWindowSz = DEFAULT_INITIAL_WINDOW_SIZE, flow = flow, inFlightData = 0.toUInt(), nextStreamId = Result.Ok<StreamId, StreamIdOverflow>(nextStreamId.into()), pendingWindowUpdates = Store.Queue.new(), lastProcessedId = StreamId.ZERO, maxStreamId = StreamId.MAX, pendingAccept = Store.Queue.new(), pendingResetExpired = Store.Queue.new(), resetDuration = config.localResetDuration, buffer = Buffer.new(), refused = null, isPushEnabled = config.localPushEnabled, isExtendedConnectProtocolEnabled = config.extendedConnectProtocolEnabled))
        }
    }
}

public sealed class Event {
    public data class Headers(
        public var value: PollMessage,
    ) : Event()
    public data class Data(
        public var value: Bytes,
    ) : Event()
    public data class Trailers(
        public var value: HeaderMap,
    ) : Event()
    public data class InformationalHeaders(
        public var value: PollMessage,
    ) : Event()
}

public sealed class RecvHeaderBlockError<T> {
    public data class Oversize<T>(
        public var value: T,
    ) : RecvHeaderBlockError<T>()
    public data class State<T>(
        public var value: Error,
    ) : RecvHeaderBlockError<T>()

    public companion object {
        // ===== impl RecvHeaderBlockError =====
        public fun <T> from(err: Error): RecvHeaderBlockError<T> = RecvHeaderBlockError.State(err)
    }
}

public sealed class Open {
    public data object PushPromise : Open()
    public data object Headers : Open()

    private fun kmDiscriminant(): Int =
        when (this) {
            PushPromise -> 0
            Headers -> 1
        }

    public fun toByte(): Byte = kmDiscriminant().toByte()

    public fun toUByte(): UByte = kmDiscriminant().toUByte()

    public fun toShort(): Short = kmDiscriminant().toShort()

    public fun toUShort(): UShort = kmDiscriminant().toUShort()

    public fun toInt(): Int = kmDiscriminant()

    public fun toUInt(): UInt = kmDiscriminant().toUInt()

    public fun toLong(): Long = kmDiscriminant().toLong()

    public fun toULong(): ULong = kmDiscriminant().toULong()

    // ===== impl Open =====
    public open fun isPushPromise(): Boolean =
        when (this) {
            Open.PushPromise -> true
            else -> false
        }
}
