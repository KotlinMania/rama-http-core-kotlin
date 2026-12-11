package io.github.kotlinmania.ramahttpcore.proto

import io.github.kotlinmania.ramahttp.io.Pending
import io.github.kotlinmania.ramahttptypes.StatusCode

/**
 * An incoming request message.
 */
public typealias RequestHead = MessageHead<RequestLine>

/**
 * An incoming response message.
 */
public typealias ResponseHead = MessageHead<StatusCode>

public sealed class BodyLength {
    /**
     * Content-Length
     */
    public data class Known(
        public var value: ULong,
    ) : BodyLength()

    /**
     * Transfer-Encoding: chunked (if h1)
     */
    public data object Unknown : BodyLength()
}

/**
 * Status of when a Dispatcher future completes.
 */
public sealed class Dispatched {
    /**
     * Dispatcher completely shutdown connection.
     */
    public data object Shutdown : Dispatched()

    /**
     * Dispatcher has pending upgrade, and so did not shutdown.
     */
    public data class Upgrade(
        public var value: Pending,
    ) : Dispatched()
}
