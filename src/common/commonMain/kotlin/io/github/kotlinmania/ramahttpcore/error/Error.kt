// port-lint: source error.rs
package io.github.kotlinmania.ramahttpcore.error

import io.github.kotlinmania.ramacore.error.BoxError
import io.github.kotlinmania.ramacore.error.OpaqueError
import io.github.kotlinmania.ramahttptypes.method.InvalidMethod
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason
import io.github.kotlinmania.ramahttptypes.status.InvalidStatusCode
import io.github.kotlinmania.ramahttptypes.uri.InvalidUri
import io.github.kotlinmania.ramahttptypes.uri.InvalidUriParts
import io.github.kotlinmania.rustlang.core.fmt.builders.debugTupleNew
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.error.Error as StdError
import io.github.kotlinmania.rustlang.core.result.Result as RustResult

// Error and Result module.

/**
 * Result type often returned from methods that can have hyper `Error`s.
 */
public typealias Result<T> = io.github.kotlinmania.rustlang.core.result.Result<T, Error>

/**
 * Represents errors that can occur handling HTTP streams.
 *
 * # Formatting
 *
 * The `Display` implementation of this type will only print the details of
 * this level of error, even though it may have been caused by another error
 * and contain that error in its source. To print all the relevant
 * information, including the source chain, using something like
 * `std.error.Report`, or equivalent 3rd party types.
 *
 * The contents of the formatted error message of this specific `Error` type
 * is unspecified. **You must not depend on it.** The wording and details may
 * change in any version, with the goal of improving error messages.
 *
 * # Source
 *
 * A `ramaHttpCore.Error` may be caused by another error. To aid in debugging,
 * those are exposed in `Error.source()` as erased types. While it is
 * possible to check the exact type of the sources, they **can not be depended
 * on**. They may come from private internal dependencies, and are subject to
 * change at any moment.
 */
public open class Error(
    public var inner: ErrorImpl,
) : StdError {
    /**
     * Returns true if this was an HTTP parse error.
     */
    public open fun isParse(): Boolean =
        when (this.inner.kind) {
            is Kind.Parse -> true
            else -> false
        }

    /**
     * Returns true if this was an HTTP parse error caused by a message that was too large.
     */
    public open fun isParseTooLarge(): Boolean =
        run {
            val matchVal = this.inner.kind
            when {
                matchVal is Kind.Parse && (matchVal.value == Parse.TooLarge || matchVal.value == Parse.UriTooLong) -> true
                else -> false
            }
        }

    /**
     * Returns true if this was an HTTP parse error caused by an invalid response status code or
     * reason phrase.
     */
    public open fun isParseStatus(): Boolean =
        run {
            val matchVal = this.inner.kind
            when {
                matchVal is Kind.Parse && matchVal.value == Parse.Status -> true
                else -> false
            }
        }

    /**
     * Returns true if this error was caused by user code.
     */
    public open fun isUser(): Boolean =
        when (this.inner.kind) {
            is Kind.User -> true
            else -> false
        }

    /**
     * Returns true if this was about a `Request` that was canceled.
     */
    public open fun isCanceled(): Boolean =
        when (this.inner.kind) {
            Kind.Canceled -> true
            else -> false
        }

    /**
     * Returns true if a sender's channel is closed.
     */
    public open fun isClosed(): Boolean =
        when (this.inner.kind) {
            Kind.ChannelClosed -> true
            else -> false
        }

    /**
     * Returns true if the connection closed before a message could complete.
     *
     * This means that the supplied IO connection reported EOF (closed) while
     * hyper's HTTP state indicates more of the message (either request or
     * response) needed to be transmitted.
     *
     * Some cases this could happen (not exhaustive):
     *
     * - A request is written on a connection, and the next `read` reports
     *   EOF (perhaps a server just closed an "idle" connection).
     * - A message body is only partially receive before the connection
     *   reports EOF.
     * - A client writes a request to your server, and then closes the write
     *   half while waiting for your response. If you need to support this,
     *   consider enabling [halfClose].
     */
    public open fun isIncompleteMessage(): Boolean =
        when (this.inner.kind) {
            Kind.IncompleteMessage -> true
            else -> false
        }

    /**
     * Returns true if the body write was aborted.
     */
    public open fun isBodyWriteAborted(): Boolean =
        run {
            val matchVal = this.inner.kind
            when {
                matchVal is Kind.User && matchVal.value == User.BodyWriteAborted -> true
                else -> false
            }
        }

    /**
     * Returns true if the error was caused while calling `AsyncWrite.shutdown()`.
     */
    public open fun isShutdown(): Boolean {
        if (
            when (this.inner.kind) {
                Kind.Shutdown -> true
                else -> false
            }
        ) {
            return true
        }
        return false
    }

    /**
     * Returns true if the error was caused by a timeout.
     */
    public open fun isTimeout(): Boolean {
        if (
            when (this.inner.kind) {
                Kind.HeaderTimeout -> true
                else -> false
            }
        ) {
            return true
        }
        return this.findSource<TimedOut>() != null
    }

    public open fun with(cause: BoxError): Error {
        this.inner.cause = cause
        return this
    }

    public open fun withDisplay(msg: Any): Error {
        this.inner.cause = OpaqueError.fromDisplay(msg).intoBoxed()
        return this
    }

    public open fun kind(): Kind = this.inner.kind

    public open fun <E : StdError> findSource(): E? {
        var cause = this.source()
        while (cause != null) {
            val err = cause
            when (val matchVal = err.downcastRef()) {
                null -> {}
                else -> {
                    val typed = matchVal
                    return typed
                }
            }
            cause = err.source()
        }
        // else
        return null
    }

    public open fun h2Reason(): Reason {
        // Find an h2.Reason somewhere in the cause stack, if it exists,
        // otherwise assume an INTERNAL_ERROR.
        return (this.findSource<io.github.kotlinmania.ramahttpcore.h2.error.Error>()?.let({ h2Err -> h2Err.reason() }) ?: Reason.INTERNAL_ERROR)
    }

    public open fun description(): String =
        run {
            val matchVal = this.inner.kind
            when {
                matchVal is Kind.Parse && matchVal.value == Parse.Method -> "invalid HTTP method parsed"
                matchVal is Kind.Parse && matchVal.value == Parse.Version -> "invalid HTTP version parsed"
                matchVal is Kind.Parse && matchVal.value == Parse.VersionH2 -> "invalid HTTP version parsed (found HTTP2 preface)"
                matchVal is Kind.Parse && matchVal.value == Parse.Uri -> "invalid URI"
                matchVal is Kind.Parse && matchVal.value == Parse.UriTooLong -> "URI too long"
                matchVal is Kind.Parse && matchVal.value is Parse.Header && (matchVal.value as Parse.Header).value == Header.Token -> "invalid HTTP header parsed"
                matchVal is Kind.Parse && matchVal.value is Parse.Header && (matchVal.value as Parse.Header).value == Header.ContentLengthInvalid -> {
                    "invalid content-length parsed"
                }
                matchVal is Kind.Parse && matchVal.value is Parse.Header && (matchVal.value as Parse.Header).value == Header.TransferEncodingInvalid -> {
                    "invalid transfer-encoding parsed"
                }
                matchVal is Kind.Parse && matchVal.value is Parse.Header && (matchVal.value as Parse.Header).value == Header.TransferEncodingUnexpected -> {
                    "unexpected transfer-encoding parsed"
                }
                matchVal is Kind.Parse && matchVal.value == Parse.TooLarge -> "message head is too large"
                matchVal is Kind.Parse && matchVal.value == Parse.Status -> "invalid HTTP status-code parsed"
                matchVal is Kind.Parse && matchVal.value == Parse.Internal -> {
                    "internal error inside rama_http_core and/or its dependencies, please report"
                }
                matchVal == Kind.IncompleteMessage -> "connection closed before message completed"
                matchVal == Kind.UnexpectedMessage -> "received unexpected message from connection"
                matchVal == Kind.ChannelClosed -> "channel closed"
                matchVal == Kind.Canceled -> "operation was canceled"
                matchVal == Kind.HeaderTimeout -> "read header from client timeout"
                matchVal == Kind.Body -> "error reading a body from connection"
                matchVal == Kind.BodyWrite -> "error writing a body to connection"
                matchVal == Kind.Shutdown -> "error shutting down connection"
                matchVal == Kind.Http2 -> "http2 error"
                matchVal == { Kind.Io(it) } -> "connection error"
                matchVal is Kind.User && matchVal.value == User.Body -> "error from user's Body stream"
                matchVal is Kind.User && matchVal.value == User.BodyWriteAborted -> "user body write aborted"
                matchVal is Kind.User && matchVal.value == User.Service -> "error from user's Service"
                matchVal is Kind.User && matchVal.value == User.UnexpectedHeader -> "user sent unexpected header"
                matchVal is Kind.User && matchVal.value == User.UnsupportedStatusCode -> {
                    "response has 1xx status code, not supported by server"
                }
                matchVal is Kind.User && matchVal.value == User.DispatchGone -> "dispatch task is gone"
                else -> error("unreachable")
            }
        }

    public open fun fmt(f: StringBuilder): io.github.kotlinmania.rustlang.core.result.Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> {
        val f1 = debugTupleNew(f, "rama_http_core::Error")
        f1.field(this.inner.kind)
        when (val matchVal = this.inner.cause) {
            null -> {}
            else -> {
                val cause = matchVal
                f1.field(cause)
            }
        }
        return run {
            f1.finish()
            RustResult.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }
    }

    public open fun fmtDisplay(f: StringBuilder): io.github.kotlinmania.rustlang.core.result.Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            f.append(this.description())
            RustResult.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    public open fun source(): StdError? = this.inner.cause?.let({ cause -> ((cause as Any?) as StdError) })

    override fun toString(): String = StringBuilder().also { this.fmt(it) }.toString()

    public companion object {
        public fun new(kind: Kind): Error = Error(inner = ErrorImpl(kind = kind, cause = null))

        public fun newCanceled(): Error = Error.new(Kind.Canceled)

        public fun newParseInternal(): Error = Error.new(Kind.Parse(Parse.Internal))

        public fun newIncomplete(): Error = Error.new(Kind.IncompleteMessage)

        public fun newTooLarge(): Error = Error.new(Kind.Parse(Parse.TooLarge))

        public fun newVersionH2(): Error = Error.new(Kind.Parse(Parse.VersionH2))

        public fun newUnexpectedMessage(): Error = Error.new(Kind.UnexpectedMessage)

        public fun newIo(cause: io.github.kotlinmania.rustlang.core.io.error.Error): Error = Error.new({ Kind.Io(it) }).with(cause)

        public fun newClosed(): Error = Error.new(Kind.ChannelClosed)

        public fun newBody(cause: BoxError): Error = Error.new(Kind.Body).with(cause)

        public fun newBodyWrite(cause: BoxError): Error = Error.new(Kind.BodyWrite).with(cause)

        public fun newBodyWriteAborted(): Error = Error.new(Kind.User(User.BodyWriteAborted))

        public fun newUser(user: User): Error = Error.new(Kind.User(user))

        public fun newUserHeader(): Error = Error.newUser(User.UnexpectedHeader)

        public fun newHeaderTimeout(): Error = Error.new(Kind.HeaderTimeout)

        public fun newUserUnsupportedStatusCode(): Error = Error.newUser(User.UnsupportedStatusCode)

        public fun newUserService(cause: BoxError): Error = Error.newUser(User.Service).with(cause)

        public fun newUserBody(cause: BoxError): Error = Error.newUser(User.Body).with(cause)

        public fun newShutdown(cause: io.github.kotlinmania.rustlang.core.io.error.Error): Error = Error.new(Kind.Shutdown).with(cause)

        public fun newUserDispatchGone(): Error = Error.new(Kind.User(User.DispatchGone))

        public fun newH2(cause: io.github.kotlinmania.ramahttpcore.h2.error.Error): Error =
            run {
                val matchVal = cause.tryIntoIo()
                when (matchVal) { is RustResult.Ok<*, *> -> {
                    val ioErr = matchVal.okValue()
                    Error.newIo(ioErr)
                }; is RustResult.Err<*, *> -> {
                    val cause1 = matchVal.errValue()
                    Error.new(Kind.Http2).with(cause1)
                } }
            }

        public fun from(err: Parse): Error = Error.new(Kind.Parse(err))
    }
}

public open class ErrorImpl(
    public var kind: Kind,
    public var cause: BoxError?,
) {
    public companion object
}

public sealed class Kind {
    public data class Parse(
        public var value: io.github.kotlinmania.ramahttpcore.error.Parse,
    ) : Kind()
    public data class User(
        public var value: io.github.kotlinmania.ramahttpcore.error.User,
    ) : Kind()

    /**
     * A message reached EOF, but is not complete.
     */
    public data object IncompleteMessage : Kind()

    /**
     * A connection received a message (or bytes) when not waiting for one.
     */
    public data object UnexpectedMessage : Kind()

    /**
     * A pending item was dropped before ever being processed.
     */
    public data object Canceled : Kind()

    /**
     * Indicates a channel (client or body sender) is closed.
     */
    public data object ChannelClosed : Kind()

    /**
     * An `io.Error` that occurred while trying to read or write to a network stream.
     */
    public data object Io : Kind()

    /**
     * User took too long to send headers
     */
    public data object HeaderTimeout : Kind()

    /**
     * Error while reading a body from connection.
     */
    public data object Body : Kind()

    /**
     * Error while writing a body to connection.
     */
    public data object BodyWrite : Kind()

    /**
     * Error calling AsyncWrite.shutdown()
     */
    public data object Shutdown : Kind()

    /**
     * A general error from h2.
     */
    public data object Http2 : Kind()
}

public sealed class Parse {
    public data object Method : Parse()
    public data object Version : Parse()
    public data object VersionH2 : Parse()
    public data object Uri : Parse()
    public data object UriTooLong : Parse()
    public data class Header(
        public var value: io.github.kotlinmania.ramahttpcore.error.Header,
    ) : Parse()
    public data object TooLarge : Parse()
    public data object Status : Parse()
    public data object Internal : Parse()

    public companion object {
        public fun contentLengthInvalid(): Parse = Parse.Header(io.github.kotlinmania.ramahttpcore.error.Header.ContentLengthInvalid)

        public fun transferEncodingInvalid(): Parse = Parse.Header(io.github.kotlinmania.ramahttpcore.error.Header.TransferEncodingInvalid)

        public fun transferEncodingUnexpected(): Parse = Parse.Header(io.github.kotlinmania.ramahttpcore.error.Header.TransferEncodingUnexpected)

        public fun from(err: io.github.kotlinmania.httparse.Error): Parse =
            when (err) {
                io.github.kotlinmania.httparse.Error.HeaderName, io.github.kotlinmania.httparse.Error.HeaderValue, io.github.kotlinmania.httparse.Error.NewLine, io.github.kotlinmania.httparse.Error.Token -> Parse.Header(io.github.kotlinmania.ramahttpcore.error.Header.Token)
                io.github.kotlinmania.httparse.Error.Status -> Parse.Status
                io.github.kotlinmania.httparse.Error.TooManyHeaders -> Parse.TooLarge
                io.github.kotlinmania.httparse.Error.Version -> Parse.Version
            }

        public fun from(arg0: InvalidMethod): Parse = Parse.Method

        public fun from(arg0: InvalidStatusCode): Parse = Parse.Status

        public fun from(arg0: InvalidUri): Parse = Parse.Uri

        public fun from(arg0: InvalidUriParts): Parse = Parse.Uri
    }
}

public sealed class Header {
    public data object Token : Header()
    public data object ContentLengthInvalid : Header()
    public data object TransferEncodingInvalid : Header()
    public data object TransferEncodingUnexpected : Header()

    private fun kmDiscriminant(): Int =
        when (this) {
            Token -> 0
            ContentLengthInvalid -> 1
            TransferEncodingInvalid -> 2
            TransferEncodingUnexpected -> 3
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

public sealed class User {
    /**
     * Error calling user's Body.pollData().
     */
    public data object Body : User()

    /**
     * The user aborted writing of the outgoing body.
     */
    public data object BodyWriteAborted : User()

    /**
     * Error from future of user's Service.
     */
    public data object Service : User()

    /**
     * User tried to send a certain header in an unexpected context.
     *
     * For example, sending both `content - length` and `transfer - encoding`.
     */
    public data object UnexpectedHeader : User()

    /**
     * User tried to respond with a 1xx (not 101) response code.
     */
    public data object UnsupportedStatusCode : User()

    /**
     * The dispatch task is gone.
     */
    public data object DispatchGone : User()

    private fun kmDiscriminant(): Int =
        when (this) {
            Body -> 0
            BodyWriteAborted -> 1
            Service -> 2
            UnexpectedHeader -> 3
            UnsupportedStatusCode -> 4
            DispatchGone -> 5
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

// Sentinel type to indicate the error was caused by a timeout.
public open class TimedOut : StdError {
    // ===== impl TimedOut ====
    public open fun fmt(f: StringBuilder): io.github.kotlinmania.rustlang.core.result.Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            f.append("operation timed out")
            RustResult.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    override fun toString(): String = StringBuilder().also { this.fmt(it) }.toString()

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<TimedOut> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "TimedOut",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    TimedOut()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<TimedOut> = TYPE_LAYOUT
    }
}
