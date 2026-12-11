// port-lint: source h2/proto/go_away.rs
package io.github.kotlinmania.ramahttpcore.h2.proto.goaway

import io.github.kotlinmania.ramacore.bytes.Buf
import io.github.kotlinmania.ramahttpcore.h2.codec.Codec
import io.github.kotlinmania.ramahttpcore.h2.codec.buffer
import io.github.kotlinmania.ramahttpcore.h2.codec.pollReady
import io.github.kotlinmania.ramahttpcore.h2.proto.error.Error
import io.github.kotlinmania.ramahttptypes.proto.h2.frame
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.StreamId
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.tokio.io.AsyncWrite

/**
 * Manages our sending of GOAWAY frames.
 */
public open class GoAway(
    /**
     * Whether the connection should close now, or wait until idle.
     */
    public var closeNow: Boolean,
    /**
     * Records if we've sent any GOAWAY before.
     */
    internal var goingAway: GoingAway?,
    /**
     * Whether the user started the GOAWAY by calling `abruptShutdown`.
     */
    internal var isUserInitiated: Boolean,
    /**
     * A GOAWAY frame that must be buffered in the Codec immediately.
     */
    public var pending: io.github.kotlinmania.ramahttptypes.proto.h2.frame.GoAway?,
) {
    override fun toString(): String = "GoAway(closeNow=$closeNow, goingAway=$goingAway, isUserInitiated=$isUserInitiated, pending=$pending)"

    /**
     * Enqueue a GOAWAY frame to be written.
     *
     * The connection is expected to continue to run until idle.
     */
    public open fun goAway(f: io.github.kotlinmania.ramahttptypes.proto.h2.frame.GoAway) {
        when (val matchVal = this.goingAway) {
            null -> {}
            else -> {
                val goingAway = matchVal
                check(f.lastStreamId() <= goingAway.lastProcessedId) { "GOAWAY stream IDs shouldn't be higher; last_processed_id = ${goingAway.lastProcessedId}, f.last_stream_id() = ${f.lastStreamId()}" }
            }
        }
        this.goingAway = GoingAway(lastProcessedId = f.lastStreamId(), reason = f.reason())
        this.pending = f
    }

    public open fun goAwayNow(f: io.github.kotlinmania.ramahttptypes.proto.h2.frame.GoAway) {
        this.closeNow = true
        when (val matchVal = this.goingAway) {
            null -> {}
            else -> {
                val goingAway = matchVal
                // Prevent sending the same GOAWAY twice.
                if (goingAway.lastProcessedId == f.lastStreamId() && goingAway.reason == f.reason()) {
                    return
                }
            }
        }
        this.goAway(f)
    }

    public open fun goAwayFromUser(f: io.github.kotlinmania.ramahttptypes.proto.h2.frame.GoAway) {
        this.isUserInitiated = true
        this.goAwayNow(f)
    }

    /**
     * Return if a GOAWAY has ever been scheduled.
     */
    public open fun isGoingAway(): Boolean = this.goingAway != null

    public open fun isUserInitiated(): Boolean = this.isUserInitiated

    /**
     * Returns the going away info, if any.
     */
    public open fun goingAway(): GoingAway? = this.goingAway

    /**
     * Returns if the connection should close now, or wait until idle.
     */
    public open fun shouldCloseNow(): Boolean = this.pending == null && this.closeNow

    /**
     * Returns if the connection should be closed when idle.
     */
    public open fun shouldCloseOnIdle(): Boolean = !this.closeNow && (this.goingAway?.let({ g -> g.lastProcessedId != StreamId.MAX }) ?: false)

    /**
     * Try to write a pending GOAWAY frame to the buffer.
     *
     * If a frame is written, the `Reason` of the GOAWAY is returned.
     */
    public open fun <T, B> sendPendingGoAway(cx: Context, dst: Codec<T, B>): Poll<Result<Reason, Error>?> where T : AsyncWrite, B : Buf {
        when (val matchVal1 = this.pending.also { this.pending = null }) {
            null -> {
                if (this.shouldCloseNow()) {
                    return when (val matchVal = this.goingAway()?.let({ goingAway -> goingAway.reason })) {
                        null -> Poll.Ready(null)
                        else -> {
                            val reason = matchVal
                            Poll.Ready(Result.Ok(reason))
                        }
                    }
                }
            }
            else -> {
                val frame = matchVal1
                if (!when (val tryResult = dst.pollReady(cx)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }.isReady()) {
                    this.pending = frame
                    return Poll.Pending
                }
                val reason1 = frame.reason()
                when (val matchVal2 = dst.buffer(frame.into())) {
                    is Result.Err -> {
                        val err = matchVal2.errValue()
                        return Poll.Ready(Result.Err(err.into()))
                    }
                    else -> {}
                }
                return Poll.Ready(Result.Ok(reason1))
            }
        }
        return Poll.Ready(null)
    }

    public companion object {
        public fun new(): GoAway = GoAway(closeNow = false, goingAway = null, isUserInitiated = false, pending = null)
    }
}

/**
 * Keeps a memory of any GOAWAY frames we've sent before.
 *
 * This looks very similar to a `frame.GoAway`, but is a separate type. Why?
 * Mostly for documentation purposes. This type is to record status. If it
 * were a `frame.GoAway`, it might appear like we eventually wanted to
 * serialize it. We **only** want to be able to look up these fields at a
 * later time.
 */
public open class GoingAway(
    /**
     * Stores the highest stream ID of a GOAWAY that has been sent.
     *
     * It's illegal to send a subsequent GOAWAY with a higher ID.
     */
    public var lastProcessedId: StreamId,
    /**
     * Records the error code of any GOAWAY frame sent.
     */
    internal var reason: Reason,
) {
    override fun toString(): String = "GoingAway(lastProcessedId=$lastProcessedId, reason=$reason)"

    public open fun reason(): Reason = this.reason

    public companion object
}
