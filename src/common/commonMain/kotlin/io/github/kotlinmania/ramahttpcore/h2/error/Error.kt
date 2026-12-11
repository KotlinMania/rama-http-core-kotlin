// port-lint: source h2/error.rs
package io.github.kotlinmania.ramahttpcore.h2.error

import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramahttpcore.h2.codec.error.SendError
import io.github.kotlinmania.ramahttpcore.h2.codec.error.UserError
import io.github.kotlinmania.ramahttpcore.h2.proto.error.Initiator
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.StreamId
import io.github.kotlinmania.rustlang.alloc.io.error.new
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Represents HTTP/2 operation errors.
 *
 * `Error` covers error cases raised by protocol errors caused by the
 * peer, I/O (transport) errors, and errors caused by the user of the library.
 *
 * If the error was caused by the remote peer, then it will contain a
 * [Reason] which can be obtained with the [reason] function.
 *
 * [Reason]: struct.Reason.html
 * [reason]: #method.reason
 */
public open class Error(
    public var kind: Kind,
) : io.github.kotlinmania.rustlang.core.error.Error {
    // ===== impl Error =====

    /**
     * If the error was caused by the remote peer, the error reason.
     *
     * This is either an error received by the peer or caused by an invalid
     * action taken by the peer (i.e. a protocol error).
     */
    public open fun reason(): Reason? =
        when (val matchVal = this.kind) {
            is Kind.Reset -> {
                val (_, reason, _) = matchVal
                reason
            }
            is Kind.GoAway -> {
                val (_, reason1, _) = matchVal
                reason1
            }
            is Kind.Reason -> {
                val (reason2) = matchVal
                reason2
            }
            else -> null
        }

    /**
     * Returns true if the error is an io.Error
     */
    public open fun isIo(): Boolean =
        when (this.kind) {
            is Kind.Io -> true
            else -> false
        }

    /**
     * Returns the error if the error is an io.Error
     */
    public open fun getIo(): io.github.kotlinmania.rustlang.core.io.error.Error? =
        when (val matchVal = this.kind) {
            is Kind.Io -> {
                val (e) = matchVal
                e
            }
            else -> null
        }

    /**
     * Return the underlying io.Error or else return self as Err.
     */
    public open fun tryIntoIo(): Result<io.github.kotlinmania.rustlang.core.io.error.Error, Error> =
        when (val matchVal = this.kind) {
            is Kind.Io -> {
                val (e) = matchVal
                Result.Ok<io.github.kotlinmania.rustlang.core.io.error.Error, Error>(e)
            }
            else -> Result.Err<io.github.kotlinmania.rustlang.core.io.error.Error, Error>(this)
        }

    /**
     * Returns the error if the error is an io.Error
     */
    public open fun intoIo(): io.github.kotlinmania.rustlang.core.io.error.Error? = this.tryIntoIo().ok()

    /**
     * Return the underlying io.Error or otherwise
     * it will cast it as an "other" IO Error
     */
    public open fun forceIntoIo(): io.github.kotlinmania.rustlang.core.io.error.Error = this.tryIntoIo().unwrapOrElse(io.github.kotlinmania.rustlang.core.io.error.Error::other)

    /**
     * Returns true if the error is from a `GOAWAY`.
     */
    public open fun isGoAway(): Boolean =
        when (this.kind) {
            is Kind.GoAway -> true
            else -> false
        }

    /**
     * Returns true if the error is from a `RST_STREAM`.
     */
    public open fun isReset(): Boolean =
        when (this.kind) {
            is Kind.Reset -> true
            else -> false
        }

    /**
     * Returns true if the error was received in a frame from the remote.
     *
     * Such as from a received `RST_STREAM` or `GOAWAY` frame.
     */
    public open fun isRemote(): Boolean =
        run {
            val matchVal = this.kind
            when {
                matchVal is Kind.GoAway && matchVal.field2 == Initiator.Remote -> true
                matchVal is Kind.Reset && matchVal.field2 == Initiator.Remote -> true
                else -> false
            }
        }

    /**
     * Returns true if the error was created by `h2`.
     *
     * Such as noticing some protocol error and sending a GOAWAY or RST_STREAM.
     */
    public open fun isLibrary(): Boolean =
        run {
            val matchVal = this.kind
            when {
                matchVal is Kind.GoAway && matchVal.field2 == Initiator.Library -> true
                matchVal is Kind.Reset && matchVal.field2 == Initiator.Library -> true
                else -> false
            }
        }

    public open fun fmt(fmt: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> {
        val debugData3 =
            run {
                val matchVal = this.kind
                when {
                    matchVal is Kind.Reset && matchVal.field2 == Initiator.User -> {
                        val (_, reason, _) = matchVal
                        return run {
                            fmt.append("stream error sent by user: $reason")
                            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
                        }
                    }
                    matchVal is Kind.Reset && matchVal.field2 == Initiator.Library -> {
                        val (_, reason1, _) = matchVal
                        return run {
                            fmt.append("stream error detected: $reason1")
                            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
                        }
                    }
                    matchVal is Kind.Reset && matchVal.field2 == Initiator.Remote -> {
                        val (_, reason2, _) = matchVal
                        return run {
                            fmt.append("stream error received: $reason2")
                            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
                        }
                    }
                    matchVal is Kind.GoAway && matchVal.field2 == Initiator.User -> {
                        val (debugData, reason3, _) = matchVal
                        fmt.append("connection error sent by user: $reason3")
                        debugData
                    }
                    matchVal is Kind.GoAway && matchVal.field2 == Initiator.Library -> {
                        val (debugData1, reason4, _) = matchVal
                        fmt.append("connection error detected: $reason4")
                        debugData1
                    }
                    matchVal is Kind.GoAway && matchVal.field2 == Initiator.Remote -> {
                        val (debugData2, reason5, _) = matchVal
                        fmt.append("connection error received: $reason5")
                        debugData2
                    }
                    matchVal is Kind.Reason -> {
                        val (reason6) = matchVal
                        return run {
                            fmt.append("protocol error: $reason6")
                            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
                        }
                    }
                    matchVal is Kind.User -> {
                        val (e) = matchVal
                        return run {
                            fmt.append("user error: $e")
                            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
                        }
                    }
                    matchVal is Kind.Io -> {
                        val (e1) = matchVal
                        return e1.fmt(fmt)
                    }
                    else -> error("unreachable")
                }
            }
        if (!debugData3.isEmpty()) {
            fmt.append(" ($debugData3)")
        }
        return Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
    }

    override fun toString(): String = StringBuilder().also { this.fmt(it) }.toString()

    public companion object {
        public fun fromIo(err: io.github.kotlinmania.rustlang.core.io.error.Error): Error = Error(kind = Kind.Io(err))

        public fun from(src: io.github.kotlinmania.ramahttpcore.h2.proto.error.Error): Error =
            Error(kind = when (src) {
                is io.github.kotlinmania.ramahttpcore.h2.proto.error.Error.Reset -> {
                    val (streamId, reason, initiator) = src
                    Kind.Reset(streamId, reason, initiator)
                }
                is io.github.kotlinmania.ramahttpcore.h2.proto.error.Error.GoAway -> {
                    val (debugData, reason1, initiator1) = src
                    Kind.GoAway(debugData, reason1, initiator1)
                }
                is io.github.kotlinmania.ramahttpcore.h2.proto.error.Error.Io -> {
                    val (kind, inner) = src
                    Kind.Io(inner.mapOrElse({ kind.into() }, { inner1 -> kind.new(inner1) }))
                }
                is io.github.kotlinmania.ramahttpcore.h2.proto.error.Error.User -> {
                    val (err) = src
                    Kind.User(err)
                }
            })

        public fun from(src: Reason): Error = Error(kind = Kind.Reason(src))

        public fun from(src: SendError): Error =
            when (src) {
                is SendError.User -> {
                    val (e) = src
                    Error.from(e)
                }
                is SendError.Connection -> {
                    val (e1) = src
                    e1
                }
            }

        public fun from(src: UserError): Error = Error(kind = Kind.User(src))
    }
}

public sealed class Kind {
    /**
     * A RST_STREAM frame was received or sent.
     */
    public data class Reset(
        public var field0: StreamId,
        public var field1: io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason,
        public var field2: Initiator,
    ) : Kind()

    /**
     * A GO_AWAY frame was received or sent.
     */
    public data class GoAway(
        public var field0: Bytes,
        public var field1: io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason,
        public var field2: Initiator,
    ) : Kind()

    /**
     * The user created an error from a bare Reason.
     */
    public data class Reason(
        public var value: io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason,
    ) : Kind()

    /**
     * An error resulting from an invalid action taken by the user of this
     * library.
     */
    public data class User(
        public var value: UserError,
    ) : Kind()

    /**
     * An `io.Error` occurred while trying to read or write.
     */
    public data class Io(
        public var value: io.github.kotlinmania.rustlang.core.io.error.Error,
    ) : Kind()
}
