// port-lint: source h2/proto/settings.rs
package io.github.kotlinmania.ramahttpcore.h2.proto.settings

import io.github.kotlinmania.ramacore.telemetry.tracing.debug
import io.github.kotlinmania.ramacore.telemetry.tracing.trace
import io.github.kotlinmania.ramahttpcore.h2.codec.Codec
import io.github.kotlinmania.ramahttpcore.h2.codec.buffer
import io.github.kotlinmania.ramahttpcore.h2.codec.error.UserError
import io.github.kotlinmania.ramahttpcore.h2.codec.pollReady
import io.github.kotlinmania.ramahttpcore.h2.proto.error.Error
import io.github.kotlinmania.ramahttpcore.h2.proto.peer.Peer
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.streams.Streams
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

public open class Settings(
    /**
     * Our local SETTINGS sync state with the remote.
     */
    public var local: Local,
    /**
     * Received SETTINGS frame pending processing. The ACK must be written to
     * the socket first then the settings applied **before** receiving any
     * further frames.
     */
    public var remote: io.github.kotlinmania.frame.Settings?,
    /**
     * Whether the connection has received the initial SETTINGS frame from the
     * remote peer.
     */
    public var hasReceivedRemoteInitialSettings: Boolean,
) {
    override fun toString(): String = "Settings(local=$local, remote=$remote, hasReceivedRemoteInitialSettings=$hasReceivedRemoteInitialSettings)"

    public open fun <Poll, T, B, C, P> recvSettings(frame: io.github.kotlinmania.frame.Settings, codec: Codec<T, B>, streams: Streams<C, P, Poll>): Result<Unit, Error> where T : AsyncWrite, B : Buf, C : Buf, P : Peer<Poll> {
        return if (frame.flags.isAck()) {
            when (val matchVal = this.local) {
                is Local.WaitingAck -> {
                    val (local) = matchVal
                    debug("received settings ACK; applying {:?}", local)
                    when (val matchVal1 = local.config.maxFrameSize) {
                        null -> {}
                        else -> {
                            val max = matchVal1
                            codec.setMaxRecvFrameSize(max.toInt())
                        }
                    }
                    when (val matchVal2 = local.config.maxHeaderListSize) {
                        null -> {}
                        else -> {
                            val max1 = matchVal2
                            codec.setMaxRecvHeaderListSize(max1.toInt())
                        }
                    }
                    when (val matchVal3 = local.config.headerTableSize) {
                        null -> {}
                        else -> {
                            val value = matchVal3
                            codec.setRecvHeaderTableSize(value.toInt())
                        }
                    }
                    when (val tryResult = streams.applyLocalSettings(local, frame)) {
                        is Result.Ok<*, *> -> tryResult.okValue()
                        is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue())
                    }
                    this.local = Local.Synced
                    Result.Ok<Unit, Error>(Unit)
                }
                is Local.ToSend -> {
                    debug("connection error PROTOCOL_ERROR -- {};", "received unexpected settings ack")
                    Result.Err<Unit, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                }
                Local.Synced -> {
                    debug("connection error PROTOCOL_ERROR -- {};", "received unexpected settings ack")
                    Result.Err<Unit, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                }
            }
        } else {
            // We always ACK before reading more frames, so `remote` should
            // always be none!
            check(this.remote == null)
            streams.recordRemoteSettings(frame)
            this.remote = frame
            Result.Ok<Unit, Error>(Unit)
        }
    }

    public open fun sendSettings(frame: io.github.kotlinmania.frame.Settings): Result<Unit, UserError> {
        check(!frame.flags.isAck())
        return when (this.local) {
            is Local.ToSend -> {
                debug("SendSettingsWhilePending (send local, no early)")
                Result.Err<Unit, UserError>(UserError.SendSettingsWhilePending)
            }
            is Local.WaitingAck -> {
                debug("SendSettingsWhilePending (send local, waiting ack)")
                Result.Err<Unit, UserError>(UserError.SendSettingsWhilePending)
            }
            Local.Synced -> {
                trace("queue to send local settings: {frame:?}")
                this.local = Local.ToSend(frame)
                Result.Ok<Unit, UserError>(Unit)
            }
        }
    }

    /**
     * Sets `true` to `self.hasReceivedRemoteInitialSettings`.
     * Returns `true` if this method is called for the first time.
     * (i.e. it is the initial SETTINGS frame from the remote peer)
     */
    public open fun markRemoteInitialSettingsAsReceived(): Boolean {
        val hasReceived = this.hasReceivedRemoteInitialSettings
        this.hasReceivedRemoteInitialSettings = true
        return !hasReceived
    }

    public open fun <Poll, T, B, C, P> pollSend(cx: Context, dst: Codec<T, B>, streams: Streams<C, P, Poll>): Poll<Result<Unit, Error>> where T : AsyncWrite, B : Buf, C : Buf, P : Peer<Poll> {
        when (val matchVal = this.remote) {
            null -> {}
            else -> {
                val settings = matchVal
                if (!when (val tryResult = dst.pollReady(cx)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }.isReady()) {
                    return Poll.Pending
                }
                // Create an ACK settings frame
                val frame = io.github.kotlinmania.frame.Settings.ack()
                // Buffer the settings frame
                when (val tryResult = dst.buffer(frame.into())) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                }
                trace("ACK sent; applying settings")
                val isInitial = this.markRemoteInitialSettingsAsReceived()
                when (val tryResult = streams.applyRemoteSettings(settings, isInitial)) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                }
                when (val matchVal1 = settings.config.headerTableSize) {
                    null -> {}
                    else -> {
                        val value = matchVal1
                        dst.setSendHeaderTableSize(value.toInt())
                    }
                }
                when (val matchVal2 = settings.config.maxFrameSize) {
                    null -> {}
                    else -> {
                        val value1 = matchVal2
                        dst.setMaxSendFrameSize(value1.toInt())
                    }
                }
            }
        }
        this.remote = null
        when (val matchVal3 = this.local) {
            is Local.ToSend -> {
                val (settings1) = matchVal3
                if (!when (val tryResult = dst.pollReady(cx)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }.isReady()) {
                    return Poll.Pending
                }
                // Buffer the settings frame
                when (val tryResult = dst.buffer(settings1.clone().into())) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                }
                trace("local settings sent; waiting for ack: {:?}", settings1)
                this.local = Local.WaitingAck(settings1.clone())
            }
            is Local.WaitingAck -> {}
            Local.Synced -> {}
        }
        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    }

    public companion object {
        public fun new(local: io.github.kotlinmania.frame.Settings): Settings = Settings(local = Local.WaitingAck(local), remote = null, hasReceivedRemoteInitialSettings = false)
    }
}

public sealed class Local {
    /**
     * We want to send these SETTINGS to the remote when the socket is ready.
     */
    public data class ToSend(
        public var value: io.github.kotlinmania.frame.Settings,
    ) : Local()

    /**
     * We have sent these SETTINGS and are waiting for the remote to ACK
     * before we apply them.
     */
    public data class WaitingAck(
        public var value: io.github.kotlinmania.frame.Settings,
    ) : Local()

    /**
     * Our local settings are in sync with the remote.
     */
    public data object Synced : Local()
}
