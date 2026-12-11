// port-lint: source h2/share.rs
package io.github.kotlinmania.ramahttpcore.h2.share

import io.github.kotlinmania.ramacore.bytes.Buf
import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramacore.stream.Stream
import io.github.kotlinmania.ramahttp.proto.h2.frame.StreamId
import io.github.kotlinmania.ramahttpcore.h2.codec.error.UserError
import io.github.kotlinmania.ramahttpcore.h2.error.Error
import io.github.kotlinmania.ramahttpcore.h2.pollFn
import io.github.kotlinmania.ramahttpcore.h2.proto.MAX_WINDOW_SIZE
import io.github.kotlinmania.ramahttpcore.h2.proto.pingpong.UserPings
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.send.PollReset
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.streams.OpaqueStreamRef
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.streams.StreamRef
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.streams.sendData
import io.github.kotlinmania.ramahttptypes.HeaderMap
import io.github.kotlinmania.ramahttptypes.proto.h1.headers.original.OriginalHttp1Headers
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.poll.mapErr
import io.github.kotlinmania.rustlang.core.task.poll.mapOk
import io.github.kotlinmania.rustlang.core.task.wake.Context

public typealias Item = Result<Bytes, Error>

/**
 * Sends the body stream and trailers to the remote peer.
 *
 * # Overview
 *
 * A `SendStream` is provided by [SendRequest] and [SendResponse] once the
 * HTTP/2 message header has been sent sent. It is used to stream the message
 * body and send the message trailers. See method level documentation for more
 * details.
 *
 * The `SendStream` instance is also used to manage outbound flow control.
 *
 * If a `SendStream` is dropped without explicitly closing the send stream, a
 * `RST_STREAM` frame will be sent. This essentially cancels the request /
 * response exchange.
 *
 * The ways to explicitly close the send stream are:
 *
 * * Set `endOfStream` to true when calling [sendRequest],
 *   [sendResponse], or [sendData].
 * * Send trailers with [sendTrailers].
 * * Explicitly reset the stream with [sendReset].
 *
 * # Flow control
 *
 * In HTTP/2, data cannot be sent to the remote peer unless there is
 * available window capacity on both the stream and the connection. When a data
 * frame is sent, both the stream window and the connection window are
 * decremented. When the stream level window reaches zero, no further data can
 * be sent on that stream. When the connection level window reaches zero, no
 * further data can be sent on any stream for that connection.
 *
 * When the remote peer is ready to receive more data, it sends `WINDOW_UPDATE`
 * frames. These frames increment the windows. See the [specification] for more
 * details on the principles of HTTP/2 flow control.
 *
 * The implications for sending data are that the caller **should** ensure that
 * both the stream and the connection has available window capacity before
 * loading the data to send into memory. The `SendStream` instance provides the
 * necessary APIs to perform this logic. This, however, is not an obligation.
 * If the caller attempts to send data on a stream when there is no available
 * window capacity, the library will buffer the data until capacity becomes
 * available, at which point the buffer will be flushed to the connection.
 *
 * **NOTE**: There is no bound on the amount of data that the library will
 * buffer. If you are sending large amounts of data, you really should hook
 * into the flow control lifecycle. Otherwise, you risk using up significant
 * amounts of memory.
 *
 * To hook into the flow control lifecycle, the caller signals to the library
 * that it intends to send data by calling [reserveCapacity], specifying the
 * amount of data, in octets, that the caller intends to send. After this,
 * `pollCapacity` is used to be notified when the requested capacity is
 * assigned to the stream. Once [pollCapacity] returns `Ready` with the number
 * of octets available to the stream, the caller is able to actually send the
 * data using [sendData].
 *
 * Because there is also a connection level window that applies to **all**
 * streams on a connection, when capacity is assigned to a stream (indicated by
 * `pollCapacity` returning `Ready`), this capacity is reserved on the
 * connection and will **not** be assigned to any other stream. If data is
 * never written to the stream, that capacity is effectively lost to other
 * streams and this introduces the risk of deadlocking a connection.
 *
 * To avoid throttling data on a connection, the caller should not reserve
 * capacity until ready to send data and once any capacity is assigned to the
 * stream, the caller should immediately send data consuming this capacity.
 * There is no guarantee as to when the full capacity requested will become
 * available. For example, if the caller requests 64 KB of data and 512 bytes
 * become available, the caller should immediately send 512 bytes of data.
 *
 * See [reserveCapacity] documentation for more details.
 *
 * [SendRequest]: client/struct.SendRequest.html
 * [SendResponse]: server/struct.SendResponse.html
 * [specification]: http://httpwg.org/specs/rfc7540.html#FlowControl
 * [reserveCapacity]: #method.reserveCapacity
 * [pollCapacity]: #method.pollCapacity
 * [sendData]: #method.sendData
 * [sendRequest]: client/struct.SendRequest.html#method.sendRequest
 * [sendResponse]: server/struct.SendResponse.html#method.sendResponse
 * [sendData]: #method.sendData
 * [sendTrailers]: #method.sendTrailers
 * [sendReset]: #method.sendReset
 */
public open class SendStream<B>(
    public var inner: StreamRef<B>,
) {
    override fun toString(): String = "SendStream(inner=$inner)"

    public companion object {
        // ===== impl SendStream =====
        public fun <B : Buf> new(inner: StreamRef<B>): SendStream<B> = SendStream(inner = inner)
    }
}

/**
 * Receives the body stream and trailers from the remote peer.
 *
 * A `RecvStream` is provided by [client.ResponseFuture] and
 * [server.Connection] with the received HTTP/2 message head (the response
 * and request head respectively).
 *
 * A `RecvStream` instance is used to receive the streaming message body and
 * any trailers from the remote peer. It is also used to manage inbound flow
 * control.
 *
 * See method level documentation for more details on receiving data. See
 * [FlowControl] for more details on inbound flow control.
 *
 * [client.ResponseFuture]: client/struct.ResponseFuture.html
 * [server.Connection]: server/struct.Connection.html
 * [FlowControl]: struct.FlowControl.html
 * [Stream]: https://docs.rs/futures/0.1/futures/stream/trait.Stream.html
 */
public open class RecvStream(
    public var inner: FlowControl,
) : Stream,
    AutoCloseable {
    override fun close() {
        this.drop()
    }

    // ===== impl RecvStream =====

    /**
     * Get the next data frame.
     */
    public open fun data(): Result<Bytes, Error>? = pollFn({ cx: Context -> this.pollData(cx) })

    /**
     * Get optional trailers for this stream.
     */
    public open fun trailers(): Result<HeaderMap?, Error> = pollFn({ cx: Context -> this.pollTrailers(cx) })

    /**
     * Poll for the next data frame.
     */
    public open fun pollData(cx: Context): Poll<Result<Bytes, Error>?> = this.inner.inner.pollData(cx).mapErr(Into::into)

    public open fun pollTrailers(cx: Context): Poll<Result<HeaderMap?, Error>> {
        return when (val matchVal1 = when (val matchVal = this.inner.inner.pollTrailers(cx)) {
            is Poll.Ready -> {
                val (r) = matchVal
                r
            }
            Poll.Pending -> {
                return Poll.Pending
            }
        }) {
            is Result.Ok -> {
                val map = matchVal1.okValue()
                Poll.Ready(Result.Ok(map))
            }
            is Result.Err -> {
                val e = matchVal1.errValue()
                Poll.Ready(Result.Err(e.into()))
            }
            null -> Poll.Ready(Result.Ok(null))
        }
    }

    /**
     * Returns true if the receive half has reached the end of stream.
     *
     * A return value of `true` means that calls to `poll` and `pollTrailers`
     * will both return `None`.
     */
    public open fun isEndStream(): Boolean = this.inner.inner.isEndStream()

    /**
     * Get a mutable reference to this stream's `FlowControl`.
     *
     * It can be used immediately, or cloned to be used later.
     */
    public open fun flowControl(): kotlin.reflect.KMutableProperty0<FlowControl> {
        return this::inner
    }

    /**
     * Returns the stream ID of this stream.
     *
     * # Panics
     *
     * If the lock on the stream store has been poisoned.
     */
    public open fun streamId(): StreamId = this.inner.streamId()

    public open fun pollNext(cx: Context): Poll<Result<Bytes, Error>?> = this.pollData(cx)

    public open fun fmt(fmt: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            debugStructNew(fmt, "RecvStream").field("inner", this.inner).finish()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    public open fun drop() {
        // Eagerly clear any received DATA frames now, since its no longer
        // possible to retrieve them. However, this will be called
        // again once *all* stream refs have been dropped, since
        // this won't send a RST_STREAM frame, in case the user wishes to
        // still *send* DATA.
        this.inner.inner.clearRecvBuffer()
    }

    public companion object {
        public fun new(inner: FlowControl): RecvStream = RecvStream(inner = inner)
    }
}

/**
 * A handle to release window capacity to a remote stream.
 *
 * This type allows the caller to manage inbound data [flow control]. The
 * caller is expected to call [releaseCapacity] after dropping data frames.
 *
 * # Overview
 *
 * Each stream has a window size. This window size is the maximum amount of
 * inbound data that can be in-flight. In-flight data is defined as data that
 * has been received, but not yet released.
 *
 * When a stream is created, the window size is set to the connection's initial
 * window size value. When a data frame is received, the window size is then
 * decremented by size of the data frame before the data is provided to the
 * caller. As the caller finishes using the data, [releaseCapacity] must be
 * called. This will then increment the window size again, allowing the peer to
 * send more data.
 *
 * There is also a connection level window as well as the stream level window.
 * Received data counts against the connection level window as well and calls
 * to [releaseCapacity] will also increment the connection level window.
 *
 * # Sending `WINDOW_UPDATE` frames
 *
 * `WINDOW_UPDATE` frames will not be sent out for **every** call to
 * `releaseCapacity`, as this would end up slowing down the protocol. Instead,
 * `h2` waits until the window size is increased to a certain threshold and
 * then sends out a single `WINDOW_UPDATE` frame representing all the calls to
 * `releaseCapacity` since the last `WINDOW_UPDATE` frame.
 *
 * This essentially batches window updating.
 *
 * # Scenarios
 *
 * Following is a basic scenario with an HTTP/2 connection containing a
 * single active stream.
 *
 * * A new stream is activated. The receive window is initialized to 1024 (the
 *   value of the initial window size for this connection).
 * * A `DATA` frame is received containing a payload of 600 bytes.
 * * The receive window size is reduced to 424 bytes.
 * * [releaseCapacity] is called with 200.
 * * The receive window size is now 624 bytes. The peer may send no more than
 *   this.
 * * A `DATA` frame is received with a payload of 624 bytes.
 * * The window size is now 0 bytes. The peer may not send any more data.
 * * [releaseCapacity] is called with 1024.
 * * The receive window size is now 1024 bytes. The peer may now send more
 *   data.
 *
 * [flow control]: ../index.html#flow-control
 * [releaseCapacity]: struct.FlowControl.html#method.releaseCapacity
 */
public open class FlowControl(
    public var inner: OpaqueStreamRef,
) {
    public open fun clone(): FlowControl = FlowControl(inner)

    override fun toString(): String = "FlowControl(inner=$inner)"

    // ===== impl FlowControl =====

    /**
     * Returns the stream ID of the stream whose capacity will
     * be released by this `FlowControl`.
     */
    public open fun streamId(): StreamId = this.inner.streamId()

    /**
     * Get the current available capacity of data this stream *could* receive.
     */
    public open fun availableCapacity(): Int = this.inner.availableRecvCapacity()

    /**
     * Get the currently *used* capacity for this stream.
     *
     * This is the amount of bytes that can be released back to the remote.
     */
    public open fun usedCapacity(): Int = this.inner.usedRecvCapacity().toInt()

    /**
     * Release window capacity back to remote stream.
     *
     * This releases capacity back to the stream level and the connection level
     * windows. Both window sizes will be increased by `sz`.
     *
     * See [struct level] documentation for more details.
     *
     * # Errors
     *
     * This function errors if increasing the receive window size by `sz` would
     * result in a window size greater than the target window size. In other
     * words, the caller cannot release more capacity than data has been
     * received. If 1024 bytes of data have been received, at most 1024 bytes
     * can be released.
     *
     * [struct level]: #
     */
    public open fun releaseCapacity(sz: Int): Result<Unit, Error> {
        if (sz > MAX_WINDOW_SIZE.toInt()) {
            return Result.Err<Unit, Error>(Error.from(UserError.ReleaseCapacityTooBig))
        }
        return this.inner.releaseCapacity(sz.toUInt()).mapErr(Into::into)
    }

    public companion object {
        public fun new(inner: OpaqueStreamRef): FlowControl = FlowControl(inner = inner)
    }
}

// NOT Clone on purpose

/**
 * A handle to send and receive PING frames with the peer.
 */
public open class PingPong(
    public var inner: UserPings,
) {
    // ===== impl PingPong =====

    /**
     * Send a PING frame and wait for the peer to send the pong.
     */
    public open fun ping(ping: Ping): Result<Pong, Error> {
        when (val tryResult = this.sendPing(ping)) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Pong, Error>(tryResult.errValue())
        }
        return pollFn({ cx: Context -> this.pollPong(cx) })
    }

    public open fun sendPing(ping: Ping): Result<Unit, Error> {
        // Passing a `Ping` here is just to be forwards-compatible with
        // eventually allowing choosing a ping payload. For now, we can
        // just ignore it.
        return this.inner.sendPing().mapErr({ err -> when (err) {
            null -> Error.from(UserError.SendPingWhilePending)
            else -> {
                val err1 = err
                err1
            }
        } })
    }

    public open fun pollPong(cx: Context): Poll<Result<Pong, Error>> {
        when (val tryResult = when (val matchVal = this.inner.pollPong(cx)) {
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
        return Poll.Ready(Result.Ok(Pong()))
    }

    public open fun fmt(fmt: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            debugStructNew(fmt, "PingPong").finish()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    public companion object {
        public fun new(inner: UserPings): PingPong = PingPong(inner = inner)
    }
}

/**
 * Sent via [`PingPong`][] to send a PING frame to a peer.
 *
 * [PingPong]: struct.PingPong.html
 */
public open class Ping {
    public open fun clone(): Ping = Ping()

    override fun toString(): String = "Ping()"

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<Ping> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "Ping",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    Ping()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<Ping> = TYPE_LAYOUT

        // ===== impl Ping =====

        /**
         * Creates a new opaque `Ping` to be sent via a [`PingPong`][].
         *
         * The payload is "opaque", such that it shouldn't be depended on.
         *
         * [PingPong]: struct.PingPong.html
         */
        public fun opaque(): Ping = Ping
    }
}

/**
 * Received via [`PingPong`][] when a peer acknowledges a [`Ping`][].
 *
 * [PingPong]: struct.PingPong.html
 * [Ping]: struct.Ping.html
 */
public open class Pong {
    public open fun clone(): Pong = Pong()

    override fun toString(): String = "Pong()"

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<Pong> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "Pong",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    Pong()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<Pong> = TYPE_LAYOUT
    }
}

/**
 * Requests capacity to send data.
 *
 * This function is used to express intent to send data. This requests
 * connection level capacity. Once the capacity is available, it is
 * assigned to the stream and not reused by other streams.
 *
 * This function may be called repeatedly. The `capacity` argument is the
 * **total** amount of requested capacity. Sequential calls to
 * `reserveCapacity` are *not* additive. Given the following:
 *
 * ```kotlin
 * sendStream.reserveCapacity(100)
 * sendStream.reserveCapacity(200)
 * ```
 *
 * After the second call to `reserveCapacity`, the *total* requested
 * capacity will be 200.
 *
 * `reserveCapacity` is also used to cancel previous capacity requests.
 * Given the following:
 *
 * ```kotlin
 * sendStream.reserveCapacity(100)
 * sendStream.reserveCapacity(0)
 * ```
 *
 * After the second call to `reserveCapacity`, the *total* requested
 * capacity will be 0, i.e. there is no requested capacity for the stream.
 *
 * If `reserveCapacity` is called with a lower value than the amount of
 * capacity **currently** assigned to the stream, this capacity will be
 * returned to the connection to be re-assigned to other streams.
 *
 * Also, the amount of capacity that is reserved gets decremented as data
 * is sent. For example:
 *
 * ```kotlin
 * sendStream.reserveCapacity(100)
 * sendStream.sendData("hello".encodeToByteArray(), false).unwrap()
 * // At this point, the total amount of requested capacity is 95 bytes.
 * // Calling `reserveCapacity` with `100` again essentially requests an
 * // additional 5 bytes.
 * sendStream.reserveCapacity(100)
 * ```
 *
 * See [Flow control](struct.SendStream.html#flow-control) for an overview
 * of how send flow control works.
 */
public fun <B : Buf> SendStream<B>.reserveCapacity(capacity: Int) {
    // Note: Check for overflow
    this.inner.reserveCapacity(capacity.toUInt())
}

/**
 * Returns the stream's current send capacity.
 *
 * This allows the caller to check the current amount of available capacity
 * before sending data.
 */
public fun <B : Buf> SendStream<B>.capacity(): Int = this.inner.capacity().toInt()

/**
 * Requests to be notified when the stream's capacity increases.
 *
 * Before calling this, capacity should be requested with
 * `reserveCapacity`. Once capacity is requested, the connection will
 * assign capacity to the stream **as it becomes available**. There is no
 * guarantee as to when and in what increments capacity gets assigned to
 * the stream.
 *
 * To get notified when the available capacity increases, the caller calls
 * `pollCapacity`, which returns `Ready(Some(n))` when `n` has been
 * increased by the connection. Note that `n` here represents the **total**
 * amount of assigned capacity at that point in time. It is also possible
 * that `n` is lower than the previous call if, since then, the caller has
 * sent data.
 */
public fun <B : Buf> SendStream<B>.pollCapacity(cx: Context): Poll<Result<Int, Error>?> = this.inner.pollCapacity(cx).mapOk({ w -> w.toInt() }).mapErr(Into::into)

/**
 * Sends a single data frame to the remote peer.
 *
 * This function may be called repeatedly as long as `endOfStream` is set
 * to `false`. Setting `endOfStream` to `true` sets the end stream flag
 * on the data frame. Any further calls to `sendData` or `sendTrailers`
 * will return an [Error].
 *
 * `sendData` can be called without reserving capacity. In this case, the
 * data is buffered and the capacity is implicitly requested. Once the
 * capacity becomes available, the data is flushed to the connection.
 * However, this buffering is unbounded. As such, sending large amounts of
 * data without reserving capacity before hand could result in large
 * amounts of data being buffered in memory.
 *
 * [Error]: struct.Error.html
 */
public fun <B : Buf> SendStream<B>.sendData(data: B, endOfStream: Boolean): Result<Unit, Error> = this.inner.sendData(data, endOfStream).mapErr(Into::into)

/**
 * Sends trailers to the remote peer.
 *
 * Sending trailers implicitly closes the send stream. Once the send stream
 * is closed, no more data can be sent.
 */
public fun <B : Buf> SendStream<B>.sendTrailers(trailers: HeaderMap, trailerOrder: OriginalHttp1Headers): Result<Unit, Error> = this.inner.sendTrailers(trailers, trailerOrder).mapErr(Into::into)

/**
 * Resets the stream.
 *
 * This cancels the request / response exchange. If the response has not
 * yet been received, the associated `ResponseFuture` will return an
 * [Error] to reflect the canceled exchange.
 *
 * [Error]: struct.Error.html
 */
public fun <B : Buf> SendStream<B>.sendReset(reason: Reason) {
    this.inner.sendReset(reason)
}

/**
 * Polls to be notified when the client resets this stream.
 *
 * If stream is still open, this returns `Poll.Pending`, and
 * registers the task to be notified if a `RST_STREAM` is received.
 *
 * If a `RST_STREAM` frame is received for this stream, calling this
 * method will yield the `Reason` for the reset.
 *
 * # Error
 *
 * If connection sees an error, this returns that error instead of a
 * `Reason`.
 */
public fun <B : Buf> SendStream<B>.pollReset(cx: Context): Poll<Result<Reason, Error>> = this.inner.pollReset(cx, PollReset.Streaming)

/**
 * Returns the stream ID of this `SendStream`.
 *
 * # Panics
 *
 * If the lock on the stream store has been poisoned.
 */
public fun <B : Buf> SendStream<B>.streamId(): StreamId = this.inner.streamId()
