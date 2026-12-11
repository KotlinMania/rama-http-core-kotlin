package io.github.kotlinmania.ramahttpcore.proto.h2

import io.github.kotlinmania.ramahttptypes.HeaderName
import io.github.kotlinmania.ramahttptypes.header.KEEP_ALIVE
import io.github.kotlinmania.ramahttptypes.header.PROXY_CONNECTION
import io.github.kotlinmania.ramahttptypes.header.TRANSFER_ENCODING
import io.github.kotlinmania.ramahttptypes.header.UPGRADE

/**
 * Default initial stream window size defined in HTTP2 spec.
 */
public val SPEC_WINDOW_SIZE: UInt = 65535u

// List of connection headers from RFC 9110 Section 7.6.1
//
// TE headers are allowed in HTTP/2 requests as long as the value is "trailers", so they're
// tested separately.
public val CONNECTION_HEADERS: List<HeaderName> = listOf(KEEP_ALIVE, PROXY_CONNECTION, TRANSFER_ENCODING, UPGRADE)
