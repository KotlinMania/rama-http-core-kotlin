// port-lint: source h2/proto/error.rs
package io.github.kotlinmania.ramahttpcore.h2.proto.error

import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramahttpcore.h2.codec.error.SendError
import io.github.kotlinmania.ramahttpcore.h2.codec.error.UserError
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.StreamId
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Either an H2 reason  or an I/O error
 */
public sealed class Error {
    public data class Reset(
        public var field0: StreamId,
        public var field1: Reason,
        public var field2: Initiator,
    ) : Error()
    public data class GoAway(
        public var field0: Bytes,
        public var field1: Reason,
        public var field2: Initiator,
    ) : Error()
    public data class Io(
        public var field0: ErrorKind,
        public var field1: RustAllocString?,
    ) : Error()
    public data class User(
        public var value: UserError,
    ) : Error()

    public open fun isLocal(): Boolean =
        when (this) {
            is Error.Reset -> {
                val (_, _, initiator) = this
                initiator.isLocal()
            }
            is Error.GoAway -> {
                val (_, _, initiator1) = this
                initiator1.isLocal()
            }
            is Error.Io -> true
            is Error.User -> true
        }

    public open fun fmt(fmt: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        when {
            this is Error.Reset -> {
                val (_, reason, _) = this
                reason.fmt(fmt)
            }
            this is Error.GoAway -> {
                val (_, reason1, _) = this
                reason1.fmt(fmt)
            }
            this is Error.Io && (this as Error.Io).field1 != null -> {
                val inner = this.field1!!
                inner.fmt(fmt)
            }
            this is Error.Io && (this as Error.Io).field1 == null -> {
                val (kind, _) = this
                io.github.kotlinmania.rustlang.core.io.error.Error.from(kind).fmt(fmt)
            }
            this is Error.User -> {
                val (err) = this
                err.fmt(fmt)
            }
            else -> error("unreachable")
        }

    final override fun toString(): String = StringBuilder().also { this.fmt(it) }.toString()

    public companion object {
        public fun userGoAway(reason: Reason): Error = Error.GoAway(Bytes.new(), reason, Initiator.User)

        public fun libraryReset(streamId: StreamId, reason: Reason): Error = Error.Reset(streamId, reason, Initiator.Library)

        public fun libraryGoAway(reason: Reason): Error = Error.GoAway(Bytes.new(), reason, Initiator.Library)

        public fun libraryGoAwayData(reason: Reason, debugData: Bytes): Error = Error.GoAway(debugData, reason, Initiator.Library)

        public fun remoteReset(streamId: StreamId, reason: Reason): Error = Error.Reset(streamId, reason, Initiator.Remote)

        public fun remoteGoAway(debugData: Bytes, reason: Reason): Error = Error.GoAway(debugData, reason, Initiator.Remote)

        public fun from(src: ErrorKind): Error = Error.Io(src, null)

        public fun from(value: UserError): Error = Error.User(value)

        public fun from(src: io.github.kotlinmania.rustlang.core.io.error.Error): Error = Error.Io(src.kind(), src.getRef().map({ inner -> inner.toString() }))
    }
}

public open class GoAway(
    public var debugData: Bytes,
    public var reason: Reason,
) {
    public companion object
}

public sealed class Initiator {
    public data object User : Initiator()
    public data object Library : Initiator()
    public data object Remote : Initiator()

    public fun rustEquals(other: Initiator): Boolean = this == other

    private fun kmDiscriminant(): Int =
        when (this) {
            User -> 0
            Library -> 1
            Remote -> 2
        }

    public fun toByte(): Byte = kmDiscriminant().toByte()

    public fun toUByte(): UByte = kmDiscriminant().toUByte()

    public fun toShort(): Short = kmDiscriminant().toShort()

    public fun toUShort(): UShort = kmDiscriminant().toUShort()

    public fun toInt(): Int = kmDiscriminant()

    public fun toUInt(): UInt = kmDiscriminant().toUInt()

    public fun toLong(): Long = kmDiscriminant().toLong()

    public fun toULong(): ULong = kmDiscriminant().toULong()

    public open fun isLocal(): Boolean =
        when (this) {
            Initiator.User, Initiator.Library -> true
            Initiator.Remote -> false
        }

    public open fun isLibrary(): Boolean =
        when (this) {
            Initiator.Library -> true
            else -> false
        }
}

public fun fromSendError(src: Error): SendError = SendError.Connection(src)
