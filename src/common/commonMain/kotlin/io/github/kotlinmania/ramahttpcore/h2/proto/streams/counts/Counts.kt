// port-lint: source h2/proto/streams/counts.rs
package io.github.kotlinmania.ramahttpcore.h2.proto.streams.counts

import io.github.kotlinmania.frame.Settings
import io.github.kotlinmania.ramacore.telemetry.tracing.trace
import io.github.kotlinmania.ramahttpcore.h2.proto.peer.Dyn
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.Config
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.store.Ptr
import io.github.kotlinmania.rustlang.std.thread.functions.panicking

public open class Counts(
    /**
     * Acting as a client or server. This allows us to track which values to
     * inc / dec.
     */
    internal var peer: Dyn,
    /**
     * Maximum number of locally initiated streams
     */
    internal var maxSendStreams: Int,
    /**
     * Current number of remote initiated streams
     */
    public var numSendStreams: Int,
    /**
     * Maximum number of remote initiated streams
     */
    internal var maxRecvStreams: Int,
    /**
     * Current number of locally initiated streams
     */
    public var numRecvStreams: Int,
    /**
     * Maximum number of pending locally reset streams
     */
    public var maxLocalResetStreams: Int,
    /**
     * Current number of pending locally reset streams
     */
    public var numLocalResetStreams: Int,
    /**
     * Max number of "pending accept" streams that were remotely reset
     */
    internal var maxRemoteResetStreams: Int,
    /**
     * Current number of "pending accept" streams that were remotely reset
     */
    public var numRemoteResetStreams: Int,
    /**
     * Maximum number of locally reset streams due to protocol error across
     * the scope of the connection.
     *
     * When this gets exceeded, we issue GOAWAYs.
     */
    public var maxLocalErrorResetStreams: Int?,
    /**
     * Total number of locally reset streams due to protocol error across the
     * scope of the connection.
     */
    public var numLocalErrorResetStreams: Int,
) : AutoCloseable {
    override fun toString(): String = "Counts(peer=$peer, maxSendStreams=$maxSendStreams, numSendStreams=$numSendStreams, maxRecvStreams=$maxRecvStreams, numRecvStreams=$numRecvStreams, maxLocalResetStreams=$maxLocalResetStreams, numLocalResetStreams=$numLocalResetStreams, maxRemoteResetStreams=$maxRemoteResetStreams, numRemoteResetStreams=$numRemoteResetStreams, maxLocalErrorResetStreams=$maxLocalErrorResetStreams, numLocalErrorResetStreams=$numLocalErrorResetStreams)"

    override fun close() {
        this.drop()
    }

    /**
     * Returns true when the next opened stream will reach capacity of outbound streams
     *
     * The number of client send streams is incremented in prioritize; sendRequest has to guess if
     * it should wait before allowing another request to be sent.
     */
    public open fun nextSendStreamWillReachCapacity(): Boolean = this.maxSendStreams <= (this.numSendStreams + 1)

    /**
     * Returns the current peer
     */
    public open fun peer(): Dyn = this.peer

    public open fun hasStreams(): Boolean = this.numSendStreams != 0 || this.numRecvStreams != 0

    /**
     * Returns true if we can issue another local reset due to protocol error.
     */
    public open fun canIncNumLocalErrorResets(): Boolean =
        when (val matchVal = this.maxLocalErrorResetStreams) {
            null -> {
                true
            }
            else -> {
                val max = matchVal
                max > this.numLocalErrorResetStreams
            }
        }

    public open fun incNumLocalErrorResets() {
        check(this.canIncNumLocalErrorResets())
        // Increment the number of remote initiated streams
        this.numLocalErrorResetStreams += 1
    }

    public open fun maxLocalErrorResets(): Int? = this.maxLocalErrorResetStreams

    /**
     * Returns true if the receive stream concurrency can be incremented
     */
    public open fun canIncNumRecvStreams(): Boolean = this.maxRecvStreams > this.numRecvStreams

    /**
     * Increments the number of concurrent receive streams.
     *
     * # Panics
     *
     * Panics on failure as this should have been validated before hand.
     */
    public open fun incNumRecvStreams(stream: Ptr) {
        check(this.canIncNumRecvStreams())
        check(!stream.isCounted)
        // Increment the number of remote initiated streams
        this.numRecvStreams += 1
        stream.isCounted = true
    }

    /**
     * Returns true if the send stream concurrency can be incremented
     */
    public open fun canIncNumSendStreams(): Boolean = this.maxSendStreams > this.numSendStreams

    /**
     * Increments the number of concurrent send streams.
     *
     * # Panics
     *
     * Panics on failure as this should have been validated before hand.
     */
    public open fun incNumSendStreams(stream: Ptr) {
        check(this.canIncNumSendStreams())
        check(!stream.isCounted)
        // Increment the number of remote initiated streams
        this.numSendStreams += 1
        stream.isCounted = true
    }

    /**
     * Returns true if the number of pending reset streams can be incremented.
     */
    public open fun canIncNumResetStreams(): Boolean = this.maxLocalResetStreams > this.numLocalResetStreams

    /**
     * Increments the number of pending reset streams.
     *
     * # Panics
     *
     * Panics on failure as this should have been validated before hand.
     */
    public open fun incNumResetStreams() {
        check(this.canIncNumResetStreams())
        this.numLocalResetStreams += 1
    }

    public open fun maxRemoteResetStreams(): Int = this.maxRemoteResetStreams

    /**
     * Returns true if the number of pending REMOTE reset streams can be
     * incremented.
     */
    public open fun canIncNumRemoteResetStreams(): Boolean = this.maxRemoteResetStreams > this.numRemoteResetStreams

    /**
     * Increments the number of pending REMOTE reset streams.
     *
     * # Panics
     *
     * Panics on failure as this should have been validated before hand.
     */
    public open fun incNumRemoteResetStreams() {
        check(this.canIncNumRemoteResetStreams())
        this.numRemoteResetStreams += 1
    }

    public open fun decNumRemoteResetStreams() {
        check(this.numRemoteResetStreams > 0)
        this.numRemoteResetStreams -= 1
    }

    public open fun applyRemoteSettings(settings: Settings, isInitial: Boolean) {
        run {
            val matchVal = settings.config.maxConcurrentStreams
            when {
                matchVal != null -> {
                    val value = matchVal
                    this.maxSendStreams = value.toInt()
                }
                isInitial -> this.maxSendStreams = Int.MAX_VALUE
                else -> {}
            }
        }
    }

    /**
     * Run a block of code that could potentially transition a stream's state.
     *
     * If the stream state transitions to closed, this function will perform
     * all necessary cleanup.
     *
     * Note: Is this function still needed?
     */
    public open fun <U> transition(stream: Ptr, f: (Counts, Ptr) -> U): U {
        // Note: Does this need to be computed before performing the action?
        val isPendingReset = stream.deref().isPendingResetExpiration()
        // Run the action
        val ret = f(this, stream)
        this.transitionAfter(stream, isPendingReset)
        return ret
    }

    // Note: move this to macro?
    public open fun transitionAfter(stream: Ptr, isResetCounted: Boolean) {
        trace("transition_after; stream={:?}; state={:?}; is_closed={:?}; pending_send_empty={:?}; buffered_send_data={}; num_recv={}; num_send={}", stream.id, stream.state, stream.deref().isClosed(), stream.pendingSend.isEmpty(), stream.bufferedSendData, this.numRecvStreams, this.numSendStreams)
        if (stream.deref().isClosed()) {
            if (!stream.deref().isPendingResetExpiration()) {
                stream.unlink()
                if (isResetCounted) {
                    this.decNumResetStreams()
                }
            }
            if (!stream.state.isScheduledReset() && stream.isCounted) {
                trace("dec_num_streams; stream={:?}", stream.id)
                // Decrement the number of active streams.
                this.decNumStreams(stream)
            }
        }
        // Release the stream if it requires releasing
        if (stream.deref().isReleased()) {
            stream.remove()
        }
    }

    /**
     * Returns the maximum number of streams that can be initiated by this
     * peer.
     */
    public open fun maxSendStreams(): Int = this.maxSendStreams

    /**
     * Returns the maximum number of streams that can be initiated by the
     * remote peer.
     */
    public open fun maxRecvStreams(): Int = this.maxRecvStreams

    public open fun decNumStreams(stream: Ptr) {
        check(stream.isCounted)
        if (this.peer.isLocalInit(stream.id)) {
            check(this.numSendStreams > 0)
            this.numSendStreams -= 1
            stream.isCounted = false
        } else {
            check(this.numRecvStreams > 0)
            this.numRecvStreams -= 1
            stream.isCounted = false
        }
    }

    public open fun decNumResetStreams() {
        check(this.numLocalResetStreams > 0)
        this.numLocalResetStreams -= 1
    }

    public open fun drop() {
        if (!panicking()) {
            check(!this.hasStreams())
        }
    }

    public companion object {
        /**
         * Create a new `Counts` using the provided configuration values.
         */
        public fun new(peer: Dyn, config: Config): Counts = Counts(peer = peer, maxSendStreams = config.initialMaxSendStreams, numSendStreams = 0, maxRecvStreams = (config.remoteMaxInitiated ?: Int.MAX_VALUE), numRecvStreams = 0, maxLocalResetStreams = config.localResetMax, numLocalResetStreams = 0, maxRemoteResetStreams = config.remoteResetMax, numRemoteResetStreams = 0, maxLocalErrorResetStreams = config.localMaxErrorResetStreams, numLocalErrorResetStreams = 0)
    }
}
