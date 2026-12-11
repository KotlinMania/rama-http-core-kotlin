package io.github.kotlinmania.ramahttpcore.h2.proto.streams

import io.github.kotlinmania.ramahttp.proto.h2.frame.EarlyFrameStreamContext
import io.github.kotlinmania.ramahttpcore.h2.proto.WindowSize
import io.github.kotlinmania.ramahttptypes.proto.h2.PseudoHeaderOrder
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.StreamId
import io.github.kotlinmania.rustlang.core.time.Duration

public open class Config(
    /**
     * Initial maximum number of locally initiated streams.
     * After receiving a Settings frame from the remote peer,
     * the connection will overwrite this value with the
     * MAX_CONCURRENT_STREAMS specified in the frame.
     */
    public var initialMaxSendStreams: Int,
    /**
     * Max amount of DATA bytes to buffer per stream.
     */
    public var localMaxBufferSize: UInt,
    /**
     * The stream ID to start the next local stream with
     */
    public var localNextStreamId: StreamId,
    /**
     * If the local peer is willing to receive push promises
     */
    public var localPushEnabled: Boolean,
    /**
     * If extended connect protocol is enabled.
     */
    public var extendedConnectProtocolEnabled: Boolean,
    /**
     * How long a locally reset stream should ignore frames
     */
    public var localResetDuration: Duration,
    /**
     * Maximum number of locally reset streams to keep at a time
     */
    public var localResetMax: Int,
    /**
     * Maximum number of remotely reset "pending accept" streams to keep at a
     * time. Going over this number results in a connection error.
     */
    public var remoteResetMax: Int,
    /**
     * Initial window size of remote initiated streams
     */
    public var remoteInitWindowSz: WindowSize,
    /**
     * Maximum number of remote initiated streams
     */
    public var remoteMaxInitiated: Int?,
    /**
     * Maximum number of locally reset streams due to protocol error across
     * the scope of the connection.
     *
     * When this gets exceeded, we issue GOAWAYs.
     */
    public var localMaxErrorResetStreams: Int?,
    /**
     * Pseudo order of the headers stream
     */
    public var headersPseudoOrder: PseudoHeaderOrder?,
    public var earlyFrameCtx: EarlyFrameStreamContext,
) {
    override fun toString(): String = "Config(initialMaxSendStreams=$initialMaxSendStreams, localMaxBufferSize=$localMaxBufferSize, localNextStreamId=$localNextStreamId, localPushEnabled=$localPushEnabled, extendedConnectProtocolEnabled=$extendedConnectProtocolEnabled, localResetDuration=$localResetDuration, localResetMax=$localResetMax, remoteResetMax=$remoteResetMax, remoteInitWindowSz=$remoteInitWindowSz, remoteMaxInitiated=$remoteMaxInitiated, localMaxErrorResetStreams=$localMaxErrorResetStreams, headersPseudoOrder=$headersPseudoOrder, earlyFrameCtx=$earlyFrameCtx)"

    public companion object
}
