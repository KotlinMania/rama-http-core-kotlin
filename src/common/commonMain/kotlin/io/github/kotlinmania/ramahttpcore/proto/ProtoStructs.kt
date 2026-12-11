package io.github.kotlinmania.ramahttpcore.proto

import io.github.kotlinmania.ramacore.Extensions
import io.github.kotlinmania.ramahttpcore.proto.h1.io.headersMut
import io.github.kotlinmania.ramahttptypes.HeaderMap
import io.github.kotlinmania.ramahttptypes.Method
import io.github.kotlinmania.ramahttptypes.Response
import io.github.kotlinmania.ramahttptypes.StatusCode
import io.github.kotlinmania.ramahttptypes.Uri
import io.github.kotlinmania.ramahttptypes.Version

/**
 * An Incoming Message head. Includes request/status line, and headers.
 */
public open class MessageHead<S>(
    /**
     * HTTP version of the message.
     */
    public var version: Version,
    /**
     * Subject (request line or status line) of Incoming message.
     */
    public var subject: S,
    /**
     * Headers of the Incoming message.
     */
    public var headers: HeaderMap,
    /**
     * Extensions.
     */
    public var extensions: Extensions,
) {
    override fun toString(): String = "MessageHead(version=$version, subject=$subject, headers=$headers, extensions=$extensions)"

    public companion object
}

public fun <B> MessageHead<StatusCode>.intoResponse(body: B): Response<B> {
    val res = Response.new(body)
    res.statusMut() = this.subject
    res.headersMut() = this.headers
    res.versionMut() = this.version
    res.extensionsMut() = this.extensions
    return res
}

public open class RequestLine(
    public var field0: Method,
    public var field1: Uri,
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is RequestLine) return false
        if (this.field0 != other.field0) return false
        if (this.field1 != other.field1) return false
        return true
    }

    override fun hashCode(): Int {
        var result = this.field0.hashCode()
        result = 31 * result + this.field1.hashCode()
        return result
    }

    override fun toString(): String = "RequestLine(field0=$field0, field1=$field1)"

    public companion object {
        public fun default(): RequestLine = RequestLine(null as Method, null as Uri)
    }
}
