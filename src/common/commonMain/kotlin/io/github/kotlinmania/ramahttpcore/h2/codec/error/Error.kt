// port-lint: source h2/codec/error.rs
package io.github.kotlinmania.ramahttpcore.h2.codec.error

import io.github.kotlinmania.ramahttpcore.h2.proto.error.Error
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.StreamIdOverflow
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Errors caused by sending a message
 */
public sealed class SendError : io.github.kotlinmania.rustlang.core.error.Error {
    public data class Connection(
        public var value: Error,
    ) : SendError()
    public data class User(
        public var value: UserError,
    ) : SendError()

    // ===== impl SendError =====

    public open fun fmt(fmt: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        when (this) {
            is SendError.Connection -> {
                val (e) = this
                e.fmt(fmt)
            }
            is SendError.User -> {
                val (e1) = this
                e1.fmt(fmt)
            }
        }

    final override fun toString(): String = StringBuilder().also { this.fmt(it) }.toString()

    public companion object {
        public fun from(src: io.github.kotlinmania.rustlang.core.io.error.Error): SendError = SendError.Connection(Error.from(src))

        public fun from(src: UserError): SendError = SendError.User(src)

        public fun from(arg0: StreamIdOverflow): SendError = SendError.from(UserError.OverflowedStreamId)
    }
}

/**
 * Errors caused by users of the library
 */
public sealed class UserError : io.github.kotlinmania.rustlang.core.error.Error {
    /**
     * The stream ID is no longer accepting frames.
     */
    public data object InactiveStreamId : UserError()

    /**
     * The stream is not currently expecting a frame of this type.
     */
    public data object UnexpectedFrameType : UserError()

    /**
     * The payload size is too big
     */
    public data object PayloadTooBig : UserError()

    /**
     * The application attempted to initiate too many streams to remote.
     */
    public data object Rejected : UserError()

    /**
     * The released capacity is larger than claimed capacity.
     */
    public data object ReleaseCapacityTooBig : UserError()

    /**
     * The stream ID space is overflowed.
     *
     * A new connection is needed.
     */
    public data object OverflowedStreamId : UserError()

    /**
     * Illegal headers, such as connection-specific headers.
     */
    public data object MalformedHeaders : UserError()

    /**
     * Request submitted with relative URI.
     */
    public data object MissingUriSchemeAndAuthority : UserError()

    /**
     * Calls `SendResponse.pollReset` after having called `sendResponse`.
     */
    public data object PollResetAfterSendResponse : UserError()

    /**
     * Calls `PingPong.sendPing` before receiving a pong.
     */
    public data object SendPingWhilePending : UserError()

    /**
     * Tries to update local SETTINGS while ACK has not been received.
     */
    public data object SendSettingsWhilePending : UserError()

    /**
     * Tries to send push promise to peer who has disabled server push
     */
    public data object PeerDisabledServerPush : UserError()

    /**
     * Invalid status code for informational response (must be 1xx)
     */
    public data object InvalidInformationalStatusCode : UserError()

    /**
     * Tries to set a value invalid for the relevant setting.
     */
    public data object InvalidSettingValue : UserError()

    /**
     * Tries to poll a future after it was already ready.
     */
    public data object PollAfterReady : UserError()

    private fun kmDiscriminant(): Int =
        when (this) {
            InactiveStreamId -> 0
            UnexpectedFrameType -> 1
            PayloadTooBig -> 2
            Rejected -> 3
            ReleaseCapacityTooBig -> 4
            OverflowedStreamId -> 5
            MalformedHeaders -> 6
            MissingUriSchemeAndAuthority -> 7
            PollResetAfterSendResponse -> 8
            SendPingWhilePending -> 9
            SendSettingsWhilePending -> 10
            PeerDisabledServerPush -> 11
            InvalidInformationalStatusCode -> 12
            InvalidSettingValue -> 13
            PollAfterReady -> 14
        }

    public fun toByte(): Byte = kmDiscriminant().toByte()

    public fun toUByte(): UByte = kmDiscriminant().toUByte()

    public fun toShort(): Short = kmDiscriminant().toShort()

    public fun toUShort(): UShort = kmDiscriminant().toUShort()

    public fun toInt(): Int = kmDiscriminant()

    public fun toUInt(): UInt = kmDiscriminant().toUInt()

    public fun toLong(): Long = kmDiscriminant().toLong()

    public fun toULong(): ULong = kmDiscriminant().toULong()

    // ===== impl UserError =====

    public open fun fmt(fmt: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            fmt.append(when (this) {
                UserError.InactiveStreamId -> "inactive stream"
                UserError.UnexpectedFrameType -> "unexpected frame type"
                UserError.PayloadTooBig -> "payload too big"
                UserError.Rejected -> "rejected"
                UserError.ReleaseCapacityTooBig -> "release capacity too big"
                UserError.OverflowedStreamId -> "stream ID overflowed"
                UserError.MalformedHeaders -> "malformed headers"
                UserError.MissingUriSchemeAndAuthority -> "request URI missing scheme and authority"
                UserError.PollResetAfterSendResponse -> "poll_reset after send_response is illegal"
                UserError.SendPingWhilePending -> "send_ping before received previous pong"
                UserError.SendSettingsWhilePending -> "sending SETTINGS before received previous ACK"
                UserError.PeerDisabledServerPush -> "sending PUSH_PROMISE to peer who disabled server push"
                UserError.InvalidInformationalStatusCode -> "invalid informational status code"
                UserError.InvalidSettingValue -> "value is invalid for the relevant setting"
                UserError.PollAfterReady -> "future was polled after it was already ready"
            })
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    final override fun toString(): String = StringBuilder().also { this.fmt(it) }.toString()
}
