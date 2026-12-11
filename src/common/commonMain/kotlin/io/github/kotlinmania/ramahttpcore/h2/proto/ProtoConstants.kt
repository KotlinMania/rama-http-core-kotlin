package io.github.kotlinmania.ramahttpcore.h2.proto

// Constants
public val MAX_WINDOW_SIZE: WindowSize = (1u shl 31) - 1u

// i32.Max as u32
public val DEFAULT_REMOTE_RESET_STREAM_MAX: Int = 20

public val DEFAULT_LOCAL_RESET_COUNT_MAX: Int = 1024

// RFC 9113 suggests allowing at minimum 100 streams, it seems reasonable to
// by default allow a portion of that to be remembered as reset for some time.
public val DEFAULT_RESET_STREAM_MAX: Int = 50

// RFC 9113#5.4.2 suggests ~1 RTT. We don't track that closely, but use a
// reasonable guess of the average here.
public val DEFAULT_RESET_STREAM_SECS: ULong = 1uL

public val DEFAULT_MAX_SEND_BUFFER_SIZE: UInt = 1024u * 400u
