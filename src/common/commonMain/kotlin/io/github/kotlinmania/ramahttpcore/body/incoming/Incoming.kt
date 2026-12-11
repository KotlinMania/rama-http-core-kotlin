// port-lint: source body/incoming.rs
package io.github.kotlinmania.ramahttpcore.body.incoming

import io.github.kotlinmania.futureschannel.mpsc
import io.github.kotlinmania.futureschannel.mpsc.channel
import io.github.kotlinmania.futureschannel.oneshot
import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramacore.futures.stream.FusedStream
import io.github.kotlinmania.ramacore.stream.Stream
import io.github.kotlinmania.ramahttpcore.body.length.DecodedLength
import io.github.kotlinmania.ramahttpcore.client.dispatch.Receiver
import io.github.kotlinmania.ramahttpcore.common.watch.CLOSED
import io.github.kotlinmania.ramahttpcore.common.watch.Closed
import io.github.kotlinmania.ramahttpcore.error.Error
import io.github.kotlinmania.ramahttpcore.h2.share.RecvStream
import io.github.kotlinmania.ramahttpcore.proto.h2.ping.Recorder
import io.github.kotlinmania.ramahttptypes.HeaderMap
import io.github.kotlinmania.ramahttptypes.body.Frame
import io.github.kotlinmania.ramahttptypes.body.SizeHint
import io.github.kotlinmania.ramahttptypes.body.StreamingBody
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.fmt.builders.debugTupleNew
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.poll.mapErr
import io.github.kotlinmania.rustlang.core.task.wake.Context

public typealias Data = Bytes

public typealias BodySender = io.github.kotlinmania.futureschannel.mpsc.Sender<Result<Bytes, Error>>

public typealias TrailersSender = io.github.kotlinmania.futureschannel.oneshot.Sender<HeaderMap>

/**
 * A stream of `Bytes`, used when receiving bodies from the network.
 *
 * Note that Users should not instantiate this struct directly. When working with the client,
 * `Incoming` is returned to you in responses. Similarly, when operating with the server,
 * it is provided within requests.
 */
public open class Incoming(
    public var kind: Kind,
) : StreamingBody {
    public open fun pollFrame(cx: Context): Poll<Result<Frame<Bytes>, Error>?> {
        return when (val matchVal = this.kind) {
            Kind.Empty -> Poll.Ready(null)
            is Kind.Chan -> {
                var len = matchVal.contentLength
                var dataRx = matchVal.dataRx
                var wantTx = matchVal.wantTx
                var trailersRx = matchVal.trailersRx
                wantTx.send(WANT_READY)
                if (!dataRx.isTerminated()) {
                    run {
                        val matchVal1 = io.github.kotlinmania.ramahttpcore.h2.ready(when (val tryResult = Pin.new(dataRx).pollNext(cx)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) })
                        if (matchVal1 != null) {
                            val chunk = matchVal1
                            len.subIf(chunk.len().toULong())
                            return Poll.Ready(Result.Ok(Frame.data(chunk)))
                        } else {}
                    }
                } else {}
                // check trailers after data is terminated
                run {
                    val matchVal2 = io.github.kotlinmania.ramahttpcore.h2.ready(Pin.new(trailersRx).poll(cx))
                    when (matchVal2) { is Result.Ok<*, *> -> {
                        val t = matchVal2.okValue()
                        Poll.Ready(Result.Ok(Frame.trailers(t)))
                    }; is Result.Err<*, *> -> {
                        Poll.Ready(null)
                    } }
                }
            }
            is Kind.H2 -> {
                var dataDone = matchVal.dataDone
                val ping = matchVal.ping
                var h2 = matchVal.recv
                var len1 = matchVal.contentLength
                if (!dataDone) {
                    when (val matchVal3 = io.github.kotlinmania.ramahttpcore.h2.ready(h2.pollData(cx))) {
                        is Result.Ok -> {
                            val bytes = matchVal3.okValue()
                            h2.flowControl().releaseCapacity(bytes.len())
                            len1.subIf(bytes.len().toULong())
                            ping.recordData(bytes.len())
                            return Poll.Ready(Result.Ok(Frame.data(bytes)))
                        }
                        is Result.Err -> {
                            val e = matchVal3.errValue()
                            return when (e.reason()) {
                                // These reasons should cause the body reading to stop, but not fail it.
                                // The same logic as for `Read for H2Upgraded` is applied here.
                                Reason.NO_ERROR, Reason.CANCEL -> {
                                    Poll.Ready(null)
                                }
                                else -> Poll.Ready(Result.Err(Error.newBody(e)))
                            }
                        }
                        null -> {
                            dataDone = true
                            // fall through to trailers
                        }
                    }
                }
                // after data, check trailers
                run {
                    val matchVal5 = io.github.kotlinmania.ramahttpcore.h2.ready(h2.pollTrailers(cx))
                    when (matchVal5) { is Result.Ok<*, *> -> {
                        val t1 = matchVal5.okValue()
                        ping.recordNonData()
                        Poll.Ready(Result.Ok(t1.map(Frame::trailers)).transpose())
                    }; is Result.Err<*, *> -> {
                        val e1 = matchVal5.errValue()
                        Poll.Ready(Result.Err(Error.newH2(e1)))
                    } }
                }
            }
        }
    }

    public open fun isEndStream(): Boolean =
        when (val matchVal = this.kind) {
            Kind.Empty -> true
            is Kind.Chan -> {
                val contentLength = matchVal.contentLength
                contentLength == DecodedLength.ZERO
            }
            is Kind.H2 -> {
                val h2 = matchVal.recv
                h2.isEndStream()
            }
        }

    public open fun sizeHint(): SizeHint {
        fun optLen(decodedLength: DecodedLength): SizeHint =
            when (val matchVal = decodedLength.intoOpt()) {
                null -> {
                    SizeHint.default()
                }
                else -> {
                    val contentLength = matchVal
                    SizeHint.withExact(contentLength)
                }
            }
        return when (val matchVal = this.kind) {
            Kind.Empty -> SizeHint.withExact(0)
            is Kind.Chan -> {
                val contentLength = matchVal.contentLength
                optLen(contentLength)
            }
            is Kind.H2 -> {
                val contentLength1 = matchVal.contentLength
                optLen(contentLength1)
            }
        }
    }

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> {
        open class Streaming {
            override fun toString(): String = "Streaming()"
        }
        open class Empty {
            override fun toString(): String = "Empty()"
        }
        val builder = debugTupleNew(f, "Body")
        when (this.kind) {
            Kind.Empty -> builder.field(Empty())
            else -> builder.field(Streaming())
        }
        return run {
            builder.finish()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }
    }

    public companion object {
        public fun newChannel(contentLength: DecodedLength, wanter: Boolean): Pair<Sender, Incoming> {
            val (dataTx, dataRx) = channel(0)
            val (trailersTx, trailersRx) = io.github.kotlinmania.futureschannel.oneshot.channel()
            // If wanter is true, `Sender.pollReady()` won't becoming ready
            // until the `Body` has been polled for data once.
            val want =
                if (wanter) {
                    WANT_PENDING
                } else {
                    WANT_READY
                }
            val (wantTx, wantRx) = io.github.kotlinmania.ramahttpcore.common.watch.channel(want)
            val tx = Sender(wantRx = wantRx, dataTx = dataTx, trailersTx = trailersTx)
            val rx = Incoming.new(Kind.Chan(contentLength = contentLength, wantTx = wantTx, dataRx = dataRx, trailersRx = trailersRx))
            return Pair(tx, rx)
        }

        public fun new(kind: Kind): Incoming = Incoming(kind = kind)

        public fun empty(): Incoming = Incoming.new(Kind.Empty)

        public fun h2(recv: RecvStream, contentLength: DecodedLength, ping: Recorder): Incoming {
            var contentLength1 = contentLength
            // If the stream is already EOS, then the "unknown length" is clearly
            // actually ZERO.
            if (!contentLength1.isExact() && recv.isEndStream()) {
                contentLength1 = DecodedLength.ZERO
            }
            return Incoming.new(Kind.H2(dataDone = false, ping = ping, contentLength = contentLength1, recv = recv))
        }
    }
}

public sealed class Kind {
    public data object Empty : Kind()
    public class Chan internal constructor(public var contentLength: DecodedLength, public var wantTx: io.github.kotlinmania.ramahttpcore.common.watch.Sender, dataRxCtorArg: io.github.kotlinmania.futureschannel.mpsc.Receiver<Result<Bytes, Error>>, trailersRxCtorArg: io.github.kotlinmania.futureschannel.oneshot.Receiver<HeaderMap>) : Kind() {
        public var dataRx: io.github.kotlinmania.futureschannel.mpsc.Receiver<Result<Bytes, Error>> = dataRxCtorArg
            internal set
        public var trailersRx: io.github.kotlinmania.futureschannel.oneshot.Receiver<HeaderMap> = trailersRxCtorArg
            internal set

        public operator fun component1(): DecodedLength = this.contentLength

        public operator fun component2(): io.github.kotlinmania.ramahttpcore.common.watch.Sender = this.wantTx

        public operator fun component3(): io.github.kotlinmania.futureschannel.mpsc.Receiver<Result<Bytes, Error>> = this.dataRx

        public operator fun component4(): io.github.kotlinmania.futureschannel.oneshot.Receiver<HeaderMap> = this.trailersRx

        public fun copy(contentLength: DecodedLength = this.contentLength, wantTx: io.github.kotlinmania.ramahttpcore.common.watch.Sender = this.wantTx, dataRx: io.github.kotlinmania.futureschannel.mpsc.Receiver<Result<Bytes, Error>> = this.dataRx, trailersRx: io.github.kotlinmania.futureschannel.oneshot.Receiver<HeaderMap> = this.trailersRx): Chan = Chan(contentLength = contentLength, wantTx = wantTx, dataRxCtorArg = dataRx, trailersRxCtorArg = trailersRx)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Chan) return false
            if (this.contentLength != other.contentLength) return false
            if (this.wantTx != other.wantTx) return false
            if (this.dataRx != other.dataRx) return false
            if (this.trailersRx != other.trailersRx) return false
            return true
        }

        override fun hashCode(): Int {
            var result = this.contentLength.hashCode()
            result = 31 * result + this.wantTx.hashCode()
            result = 31 * result + this.dataRx.hashCode()
            result = 31 * result + this.trailersRx.hashCode()
            return result
        }

        public companion object {
            public operator fun invoke(
                contentLength: DecodedLength,
                wantTx: io.github.kotlinmania.ramahttpcore.common.watch.Sender,
                dataRx: io.github.kotlinmania.futureschannel.mpsc.Receiver<Result<Bytes, Error>>,
                trailersRx: io.github.kotlinmania.futureschannel.oneshot.Receiver<HeaderMap>,
            ): Chan = Chan(
                contentLength = contentLength,
                wantTx = wantTx,
                dataRxCtorArg = dataRx,
                trailersRxCtorArg = trailersRx,
            )
        }
    }
    public data class H2(
        public var contentLength: DecodedLength,
        public var dataDone: Boolean,
        public var ping: Recorder,
        public var recv: RecvStream,
    ) : Kind()
}

/**
 * A sender half created through [Body.channel].
 *
 * Useful when wanting to stream chunks from another thread.
 *
 * ## Body Closing
 *
 * Note that the request body will always be closed normally when the sender is dropped (meaning
 * that the empty terminating chunk will be sent to the remote). If you desire to close the
 * connection with an incomplete response (e.g. in the case of an error during asynchronous
 * processing), call the [Sender.abort] method to abort the body in an abnormal fashion.
 *
 * [Body.channel]: struct.Body.html#method.channel
 * [Sender.abort]: struct.Sender.html#method.abort
 */
public open class Sender internal constructor(
    public var wantRx: io.github.kotlinmania.ramahttpcore.common.watch.Receiver,
    dataTxCtorArg: BodySender,
    trailersTxCtorArg: TrailersSender?,
) {
    public var dataTx: BodySender = dataTxCtorArg
        internal set

    public var trailersTx: TrailersSender? = trailersTxCtorArg
        internal set

    /**
     * Check to see if this `Sender` can send more data.
     */
    public open fun pollReady(cx: Context): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> {
        // Check if the receiver end has tried polling for the body yet
        io.github.kotlinmania.ramahttpcore.h2.ready(when (val tryResult = this.pollWant(cx)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()); else -> error("Unexpected Result variant: $tryResult") })
        return this.dataTx.pollReady(cx).mapErr({ Error.newClosed() })
    }

    public open fun pollWant(cx: Context): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> =
        when (val matchVal = this.wantRx.load(cx)) {
            WANT_READY -> Poll.Ready(Result.Ok<Unit, Any?>(Unit))
            WANT_PENDING -> Poll.Pending
            CLOSED -> Poll.Ready(Result.Err(Error.newClosed()))
            else -> {
                val unexpected = matchVal
                error("want_rx value: $unexpected")
            }
        }

    /**
     * Send trailers on trailers channel.
     */
    public open fun sendTrailers(trailers: HeaderMap): io.github.kotlinmania.ramahttpcore.error.Result<Unit> {
        val tx = this.trailersTx.also { this.trailersTx = null } ?: return Result.Err<Unit, Error>(Error.newClosed())
        return tx.send(trailers).mapErr({ Error.newClosed() })
    }

    /**
     * Try to send data on this channel.
     *
     * # Errors
     *
     * Returns `Err(Bytes)` if the channel could not (currently) accept
     * another `Bytes`.
     *
     * # Note
     *
     * This is mostly useful for when trying to send from some other thread
     * that doesn't have an async context. If in an async context, prefer
     * `sendData()` instead.
     */
    public open fun trySendData(chunk: Bytes): Result<Unit, Bytes> =
        this.dataTx.trySend(Result.Ok<Unit, Bytes>(chunk)).mapErr({ err ->
            err.intoInner().expect("just sent Ok")
        })

    public open fun trySendTrailers(trailers: HeaderMap): Result<Unit, HeaderMap?> {
        val tx = this.trailersTx.also { this.trailersTx = null } ?: return Result.Err<Unit, HeaderMap?>(null)
        return tx.send(trailers).mapErr({ it })
    }

    public open fun sendError(err: Error) {
        this.dataTx.clone().trySend(Result.Err(err))
    }

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> {
        open class Open {
            override fun toString(): String = "Open()"
        }
        open class Closed {
            override fun toString(): String = "Closed()"
        }
        val builder = debugTupleNew(f, "Sender")
        when (this.wantRx.peek()) {
            CLOSED -> builder.field(Closed())
            else -> builder.field(Open())
        }
        return run {
            builder.finish()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }
    }

    public companion object {
        public operator fun invoke(
            wantRx: io.github.kotlinmania.ramahttpcore.common.watch.Receiver,
            dataTx: BodySender,
            trailersTx: TrailersSender?,
        ): Sender = Sender(
            wantRx = wantRx,
            dataTxCtorArg = dataTx,
            trailersTxCtorArg = trailersTx,
        )
    }
}

public val WANT_PENDING: Int = 1

public val WANT_READY: Int = 2
