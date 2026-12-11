// port-lint: source h2/proto/streams/state.rs
package io.github.kotlinmania.ramahttpcore.h2.proto.streams.state

import io.github.kotlinmania.ramacore.telemetry.tracing.debug
import io.github.kotlinmania.ramacore.telemetry.tracing.trace
import io.github.kotlinmania.ramahttpcore.h2.codec.error.UserError
import io.github.kotlinmania.ramahttpcore.h2.proto.error.Error
import io.github.kotlinmania.ramahttpcore.h2.proto.error.Initiator
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.send.PollReset
import io.github.kotlinmania.ramahttptypes.proto.h2.frame
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Headers
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reset
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.StreamId
import io.github.kotlinmania.rustlang.alloc.io.error.new
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Represents the state of an H2 stream
 *
 * ```kotlin
 * + - - - - - - - - +
 * send PP | | recv PP
 * , - - - - - - - - | idle | - - - - - - - -.
 *                /         |        |         \
 * v + - - - - - - - - + v
 * + - - - - - - - - - - + | + - - - - - - - - - - +
 * | | | send H / | |
 * , - - - - - - | reserved | | recv H | reserved | - - - - - -.
 * | |(local) | | |(remote) | |
 * | + - - - - - - - - - - + v + - - - - - - - - - - + |
 * | | + - - - - - - - - + | |
 * | | recv ES | | send ES | |
 * | send H |, - - - - - - - | open | - - - - - - -.| recv H |
 * |          |    /        |        |        \    |          |
 * | v v + - - - - - - - - + v v |
 * | + - - - - - - - - - - + | + - - - - - - - - - - + |
 * | | half | | | half | |
 * | | closed | | send R / | closed | |
 * | |(remote) | | recv R |(local) | |
 * | + - - - - - - - - - - + | + - - - - - - - - - - + |
 * | | | | |
 * | | send ES / | recv ES / | |
 * | | send R / v send R / | |
 * | | recv R + - - - - - - - - + recv R | |
 * | send R /  `----------->|        |<-----------'  send R / |
 * | recv R | closed | recv R |
 * `----------------------->|        |<----------------------'
 * + - - - - - - - - +
 *
 * send: endpoint sends this frame
 * recv: endpoint receives this frame
 *
 * H: HEADERS frame(with implied CONTINUATIONs)
 * PP: PUSH_PROMISE frame(with implied CONTINUATIONs)
 * ES: END_STREAM flag
 * R: RST_STREAM frame
 * ```
 */
public open class State(
    public var inner: Inner,
) {
    public open fun clone(): State = State(inner)

    // remove some noise for debug output
    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> = this.inner.fmt(f)

    /**
     * Opens the send-half of a stream if it is not already open.
     */
    public open fun sendOpen(eos: Boolean): Result<Unit, UserError> {
        val local = Peer.Streaming
        this.inner = run {
            val matchVal = this.inner
            when {
                matchVal == Inner.Idle -> {
                    if (eos) {
                        Inner.HalfClosedLocal(Peer.AwaitingHeaders)
                    } else {
                        Inner.Open(local = local, remote = Peer.AwaitingHeaders)
                    }
                }
                matchVal is Inner.Open && matchVal.local == Peer.AwaitingHeaders -> {
                    val remote = matchVal.remote
                    if (eos) {
                        Inner.HalfClosedLocal(remote)
                    } else {
                        Inner.Open(local = local, remote = remote)
                    }
                }
                matchVal is Inner.HalfClosedRemote && matchVal.value == Peer.AwaitingHeaders -> {
                    if (eos) {
                        Inner.Closed(Cause.EndStream)
                    } else {
                        Inner.HalfClosedRemote(local)
                    }
                }
                matchVal == Inner.ReservedLocal -> {
                    if (eos) {
                        Inner.Closed(Cause.EndStream)
                    } else {
                        Inner.HalfClosedRemote(local)
                    }
                }
                else -> {
                    // All other transitions result in a protocol error
                    return Result.Err<Unit, UserError>(UserError.UnexpectedFrameType)
                }
            }
        }
        return Result.Ok<Unit, UserError>(Unit)
    }

    /**
     * Opens the receive-half of the stream when a HEADERS frame is received.
     *
     * Returns true if this transitions the state to Open.
     */
    public open fun recvOpen(frame: Headers): Result<Boolean, Error> {
        var initial = false
        val eos = frame.isEndStream()
        this.inner = run {
            val matchVal = this.inner
            when {
                matchVal == Inner.Idle -> {
                    initial = true
                    if (eos) {
                        Inner.HalfClosedRemote(Peer.AwaitingHeaders)
                    } else {
                        Inner.Open(local = Peer.AwaitingHeaders, remote = if (frame.isInformational()) {
                            trace("skipping 1xx response headers")
                            Peer.AwaitingHeaders
                        } else {
                            Peer.Streaming
                        })
                    }
                }
                matchVal == Inner.ReservedRemote -> {
                    initial = true
                    if (eos) {
                        Inner.Closed(Cause.EndStream)
                    } else if (frame.isInformational()) {
                        trace("skipping 1xx response headers")
                        Inner.ReservedRemote
                    } else {
                        Inner.HalfClosedLocal(Peer.Streaming)
                    }
                }
                matchVal is Inner.Open && matchVal.remote == Peer.AwaitingHeaders -> {
                    val local = matchVal.local
                    if (eos) {
                        Inner.HalfClosedRemote(local)
                    } else {
                        Inner.Open(local = local, remote = if (frame.isInformational()) {
                            trace("skipping 1xx response headers")
                            Peer.AwaitingHeaders
                        } else {
                            Peer.Streaming
                        })
                    }
                }
                matchVal is Inner.HalfClosedLocal && matchVal.value == Peer.AwaitingHeaders -> {
                    if (eos) {
                        Inner.Closed(Cause.EndStream)
                    } else if (frame.isInformational()) {
                        trace("skipping 1xx response headers")
                        Inner.HalfClosedLocal(Peer.AwaitingHeaders)
                    } else {
                        Inner.HalfClosedLocal(Peer.Streaming)
                    }
                }
                else -> {
                    val state = matchVal
                    debug("connection error PROTOCOL_ERROR -- {};", "recv_open: in unexpected state $state")
                    return Result.Err<Boolean, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                }
            }
        }
        return Result.Ok<Boolean, Error>(initial)
    }

    /**
     * Transition from Idle -> ReservedRemote
     */
    public open fun reserveRemote(): Result<Unit, Error> =
        when (val matchVal = this.inner) {
            Inner.Idle -> {
                this.inner = Inner.ReservedRemote
                Result.Ok<Unit, Error>(Unit)
            }
            else -> {
                val state = matchVal
                debug("connection error PROTOCOL_ERROR -- {};", "reserve_remote: in unexpected state $state")
                Result.Err<Unit, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
            }
        }

    /**
     * Transition from Idle -> ReservedLocal
     */
    public open fun reserveLocal(): Result<Unit, UserError> =
        when (this.inner) {
            Inner.Idle -> {
                this.inner = Inner.ReservedLocal
                Result.Ok<Unit, UserError>(Unit)
            }
            else -> Result.Err<Unit, UserError>(UserError.UnexpectedFrameType)
        }

    /**
     * Indicates that the remote side will not send more data to the local.
     */
    public open fun recvClose(): Result<Unit, Error> =
        when (val matchVal = this.inner) {
            is Inner.Open -> {
                val local = matchVal.local
                // The remote side will continue to receive data.
                trace("recv_close: Open => HalfClosedRemote({:?})", local)
                this.inner = Inner.HalfClosedRemote(local)
                Result.Ok<Unit, Error>(Unit)
            }
            is Inner.HalfClosedLocal -> {
                trace("recv_close: HalfClosedLocal => Closed")
                this.inner = Inner.Closed(Cause.EndStream)
                Result.Ok<Unit, Error>(Unit)
            }
            else -> {
                val state = matchVal
                debug("connection error PROTOCOL_ERROR -- {};", "recv_close: in unexpected state $state")
                Result.Err<Unit, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
            }
        }

    /**
     * The remote explicitly sent a RST_STREAM.
     *
     * # Arguments
     * - `frame`: the received RST_STREAM frame.
     * - `queued`: true if this stream has frames in the pending send queue.
     */
    public open fun recvReset(frame: Reset, queued: Boolean) {
        run {
            val matchVal = this.inner
            when {
                // If the stream is already in a `Closed` state, do nothing,
                // provided that there are no frames still in the send queue.
                matchVal is Inner.Closed && !queued -> {}
                // A notionally `Closed` stream may still have queued frames in
                // the following cases:
                //
                // - if the cause is `Cause.Scheduled(..)` (i.e. we have not
                // actually closed the stream yet).
                // - if the cause is `Cause.EndStream`: we transition to this
                // state when an EOS frame is *enqueued* (so that it's invalid
                // to enqueue more frames), not when the EOS frame is *sent*;
                // therefore, there may still be frames ahead of the EOS frame
                // in the send queue.
                //
                // In either of these cases, we want to overwrite the stream's
                // previous state with the received RST_STREAM, so that the queue
                // will be cleared by `Prioritize.popFrame`.
                else -> {
                    val state = matchVal
                    trace("recv_reset; frame={:?}; state={:?}; queued={:?}", frame, state, queued)
                    this.inner = Inner.Closed(Cause.Error(Error.remoteReset(frame.streamId(), frame.reason())))
                }
            }
        }
    }

    /**
     * Handle a connection-level error.
     */
    public open fun handleError(err: io.github.kotlinmania.ramahttpcore.h2.proto.error.Error) {
        when (val matchVal = this.inner) {
            is Inner.Closed -> {}
            else -> {
                trace("handle_error; err={:?}", err)
                this.inner = Inner.Closed(Cause.Error(err.clone()))
            }
        }
    }

    public open fun recvEof() {
        when (val matchVal = this.inner) {
            is Inner.Closed -> {}
            else -> {
                val state = matchVal
                trace("recv_eof; state={:?}", state)
                this.inner = Inner.Closed(Cause.Error(io.github.kotlinmania.rustlang.core.io.error.Error.new(ErrorKind.BrokenPipe, "stream closed because of a broken pipe")))
            }
        }
    }

    /**
     * Indicates that the local side will not send more data to the local.
     */
    public open fun sendClose() {
        when (val matchVal = this.inner) {
            is Inner.Open -> {
                val remote = matchVal.remote
                // The remote side will continue to receive data.
                trace("send_close: Open => HalfClosedLocal({:?})", remote)
                this.inner = Inner.HalfClosedLocal(remote)
            }
            is Inner.HalfClosedRemote -> {
                trace("send_close: HalfClosedRemote => Closed")
                this.inner = Inner.Closed(Cause.EndStream)
            }
            else -> {
                val state = matchVal
                error("send_close: unexpected state $state")
            }
        }
    }

    /**
     * Set the stream state to reset locally.
     */
    public open fun setReset(streamId: StreamId, reason: Reason, initiator: Initiator) {
        this.inner = Inner.Closed(Cause.Error(Error.Reset(streamId, reason, initiator)))
    }

    /**
     * Set the stream state to a scheduled reset.
     */
    public open fun setScheduledReset(reason: Reason) {
        check(!this.isClosed())
        this.inner = Inner.Closed(Cause.ScheduledLibraryReset(reason))
    }

    public open fun getScheduledReset(): Reason? =
        run {
            val matchVal = this.inner
            when {
                matchVal is Inner.Closed && matchVal.value is Cause.ScheduledLibraryReset -> {
                    val (reason) = matchVal.value as Cause.ScheduledLibraryReset
                    reason
                }
                else -> null
            }
        }

    public open fun isScheduledReset(): Boolean =
        run {
            val matchVal = this.inner
            when {
                matchVal is Inner.Closed && matchVal.value is Cause.ScheduledLibraryReset -> true
                else -> false
            }
        }

    public open fun isLocalError(): Boolean =
        run {
            val matchVal = this.inner
            when {
                matchVal is Inner.Closed && matchVal.value is Cause.Error -> {
                    val (e) = matchVal.value as Cause.Error
                    e.isLocal()
                }
                matchVal is Inner.Closed && matchVal.value is Cause.ScheduledLibraryReset -> true
                else -> false
            }
        }

    public open fun isRemoteReset(): Boolean =
        run {
            val matchVal = this.inner
            when {
                matchVal is Inner.Closed && matchVal.value is Cause.Error && (matchVal.value as Cause.Error).value is Error.Reset && ((matchVal.value as Cause.Error).value as Error.Reset).field2 == Initiator.Remote -> true
                else -> false
            }
        }

    /**
     * Returns true if the stream is already reset.
     */
    public open fun isReset(): Boolean =
        run {
            val matchVal = this.inner
            when {
                matchVal is Inner.Closed && matchVal.value == Cause.EndStream -> false
                matchVal is Inner.Closed -> true
                else -> false
            }
        }

    public open fun isSendStreaming(): Boolean =
        run {
            val matchVal = this.inner
            when {
                matchVal is Inner.Open && matchVal.local == Peer.Streaming -> true
                matchVal is Inner.HalfClosedRemote && matchVal.value == Peer.Streaming -> true
                else -> false
            }
        }

    /**
     * Returns true when the stream is in a state to receive headers
     */
    public open fun isRecvHeaders(): Boolean =
        run {
            val matchVal = this.inner
            when {
                matchVal == Inner.Idle -> true
                matchVal is Inner.Open && matchVal.remote == Peer.AwaitingHeaders -> true
                matchVal is Inner.HalfClosedLocal && matchVal.value == Peer.AwaitingHeaders -> true
                matchVal == Inner.ReservedRemote -> true
                else -> false
            }
        }

    public open fun isRecvStreaming(): Boolean =
        run {
            val matchVal = this.inner
            when {
                matchVal is Inner.Open && matchVal.remote == Peer.Streaming -> true
                matchVal is Inner.HalfClosedLocal && matchVal.value == Peer.Streaming -> true
                else -> false
            }
        }

    public open fun isRecvEndStream(): Boolean {
        // In either case END_STREAM has been received
        return run {
            val matchVal = this.inner
            when {
                matchVal is Inner.Closed && matchVal.value == Cause.EndStream -> true
                matchVal is Inner.HalfClosedRemote -> true
                else -> false
            }
        }
    }

    public open fun isClosed(): Boolean =
        when (this.inner) {
            is Inner.Closed -> true
            else -> false
        }

    public open fun isSendClosed(): Boolean =
        when (this.inner) {
            is Inner.Closed -> true
            is Inner.HalfClosedLocal -> true
            Inner.ReservedRemote -> true
            else -> false
        }

    public open fun isIdle(): Boolean =
        when (this.inner) {
            Inner.Idle -> true
            else -> false
        }

    public open fun ensureRecvOpen(): Result<Boolean, io.github.kotlinmania.ramahttpcore.h2.proto.error.Error> {
        // Note: Is this correct?
        return run {
            val matchVal = this.inner
            when {
                matchVal is Inner.Closed && matchVal.value is Cause.Error -> {
                    val (e) = matchVal.value as Cause.Error
                    Result.Err<Boolean, io.github.kotlinmania.ramahttpcore.h2.proto.error.Error>(e.clone())
                }
                matchVal is Inner.Closed && matchVal.value is Cause.ScheduledLibraryReset -> {
                    val (reason) = matchVal.value as Cause.ScheduledLibraryReset
                    Result.Err<Boolean, io.github.kotlinmania.ramahttpcore.h2.proto.error.Error>(io.github.kotlinmania.ramahttpcore.h2.proto.error.Error.libraryGoAway(reason))
                }
                matchVal is Inner.Closed && matchVal.value == Cause.EndStream -> Result.Ok<Boolean, io.github.kotlinmania.ramahttpcore.h2.proto.error.Error>(false)
                matchVal is Inner.HalfClosedRemote -> Result.Ok<Boolean, io.github.kotlinmania.ramahttpcore.h2.proto.error.Error>(false)
                matchVal == Inner.ReservedLocal -> Result.Ok<Boolean, io.github.kotlinmania.ramahttpcore.h2.proto.error.Error>(false)
                else -> Result.Ok<Boolean, io.github.kotlinmania.ramahttpcore.h2.proto.error.Error>(true)
            }
        }
    }

    /**
     * Returns a reason if the stream has been reset.
     */
    public open fun ensureReason(mode: PollReset): Result<Reason?, io.github.kotlinmania.ramahttpcore.h2.error.Error> =
        run {
            val matchVal = this.inner
            when {
                matchVal is Inner.Closed && ((matchVal.value is Cause.Error && ((matchVal.value as Cause.Error).value is Error.Reset || (matchVal.value as Cause.Error).value is Error.GoAway)) || matchVal.value is Cause.ScheduledLibraryReset) -> Result.Ok<Reason?, io.github.kotlinmania.ramahttpcore.h2.error.Error>(reason)
                matchVal is Inner.Closed && matchVal.value is Cause.Error -> {
                    val (e) = matchVal.value as Cause.Error
                    Result.Err<Reason?, io.github.kotlinmania.ramahttpcore.h2.error.Error>(io.github.kotlinmania.ramahttpcore.h2.error.Error.from(e.clone()))
                }
                matchVal is Inner.Open && matchVal.local == Peer.Streaming -> when (mode) {
                    PollReset.AwaitingHeaders -> Result.Err<Reason?, io.github.kotlinmania.ramahttpcore.h2.error.Error>(io.github.kotlinmania.ramahttpcore.h2.error.Error.from(UserError.PollResetAfterSendResponse))
                    PollReset.Streaming -> Result.Ok<Reason?, io.github.kotlinmania.ramahttpcore.h2.error.Error>(null)
                }
                matchVal is Inner.HalfClosedRemote && matchVal.value == Peer.Streaming -> when (mode) {
                    PollReset.AwaitingHeaders -> Result.Err<Reason?, io.github.kotlinmania.ramahttpcore.h2.error.Error>(io.github.kotlinmania.ramahttpcore.h2.error.Error.from(UserError.PollResetAfterSendResponse))
                    PollReset.Streaming -> Result.Ok<Reason?, io.github.kotlinmania.ramahttpcore.h2.error.Error>(null)
                }
                else -> Result.Ok<Reason?, io.github.kotlinmania.ramahttpcore.h2.error.Error>(null)
            }
        }

    public companion object {
        public fun default(): State = State(inner = Inner.Idle)
    }
}

public sealed class Inner {
    public data object Idle : Inner()

    // Note: these states shouldn't count against concurrency limits:
    public data object ReservedLocal : Inner()
    public data object ReservedRemote : Inner()
    public data class Open(
        public var local: Peer,
        public var remote: Peer,
    ) : Inner()
    public data class HalfClosedLocal(
        public var value: Peer,
    ) : Inner()

    // Note: explicitly name this value
    public data class HalfClosedRemote(
        public var value: Peer,
    ) : Inner()
    public data class Closed(
        public var value: Cause,
    ) : Inner()
}

public sealed class Peer {
    public data object AwaitingHeaders : Peer()
    public data object Streaming : Peer()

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

public sealed class Cause {
    public data object EndStream : Cause()
    public data class Error(
        public var value: io.github.kotlinmania.ramahttpcore.h2.proto.error.Error,
    ) : Cause()

    /**
     * This indicates to the connection that a reset frame must be sent out
     * once the send queue has been flushed.
     *
     * Examples of when this could happen:
     * - User drops all references to a stream, so we want to CANCEL the it.
     * - Header block size was too large, so we want to REFUSE, possibly
     *   after sending a 431 response frame.
     */
    public data class ScheduledLibraryReset(
        public var value: Reason,
    ) : Cause()
}
