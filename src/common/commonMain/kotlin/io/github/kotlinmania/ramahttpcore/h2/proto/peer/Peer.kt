// port-lint: source h2/proto/peer.rs
package io.github.kotlinmania.ramahttpcore.h2.proto.peer

import io.github.kotlinmania.ramacore.Extensions
import io.github.kotlinmania.ramacore.telemetry.tracing.debug
import io.github.kotlinmania.ramahttpcore.h2.proto.error.Error
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.recv.Open
import io.github.kotlinmania.ramahttptypes.HeaderMap
import io.github.kotlinmania.ramahttptypes.Request
import io.github.kotlinmania.ramahttptypes.Response
import io.github.kotlinmania.ramahttptypes.proto.h1.headers.original.OriginalHttp1Headers
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Pseudo
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.StreamId
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * Either a Client or a Server
 */
public interface Peer<Poll> {
    public val NAME: String

    public fun dyn(): Dyn

    public fun convertPollMessage(pseudo: Pseudo, fields: HeaderMap, fieldOrder: OriginalHttp1Headers, headerSize: Int, streamId: StreamId, extensions: Extensions): Result<Poll, Error>
}

/**
 * A dynamic representation of `Peer`.
 *
 * This is used internally to avoid incurring a generic on all internal types.
 */
public sealed class Dyn {
    public data object Client : Dyn()
    public data object Server : Dyn()

    public fun rustEquals(other: Dyn): Boolean = this == other

    private fun kmDiscriminant(): Int =
        when (this) {
            Client -> 0
            Server -> 1
        }

    public fun toByte(): Byte = kmDiscriminant().toByte()

    public fun toUByte(): UByte = kmDiscriminant().toUByte()

    public fun toShort(): Short = kmDiscriminant().toShort()

    public fun toUShort(): UShort = kmDiscriminant().toUShort()

    public fun toInt(): Int = kmDiscriminant()

    public fun toUInt(): UInt = kmDiscriminant().toUInt()

    public fun toLong(): Long = kmDiscriminant().toLong()

    public fun toULong(): ULong = kmDiscriminant().toULong()

    // ===== impl Dyn =====
    public open fun isServer(): Boolean = this == Dyn.Server

    public open fun isLocalInit(id: StreamId): Boolean {
        check(!id.isZero())
        return this.isServer() == id.isServerInitiated()
    }

    public open fun convertPollMessage(pseudo: Pseudo, fields: HeaderMap, fieldOrder: OriginalHttp1Headers, headerSize: Int, streamId: StreamId, extensions: Extensions): Result<PollMessage, Error> =
        if (this.isServer()) {
            io.github.kotlinmania.ramahttpcore.h2.server.Peer.convertPollMessage(pseudo, fields, fieldOrder, headerSize, streamId, extensions).map({ PollMessage.Server(it) })
        } else {
            io.github.kotlinmania.ramahttpcore.h2.client.Peer.convertPollMessage(pseudo, fields, fieldOrder, headerSize, streamId, extensions).map({ PollMessage.Client(it) })
        }

    /**
     * Returns true if the remote peer can initiate a stream with the given ID.
     */
    public open fun ensureCanOpen(id: StreamId, mode: Open): Result<Unit, Error> {
        return if (this.isServer()) {
            // Ensure that the ID is a valid client initiated ID
            if (mode.isPushPromise() || !id.isClientInitiated()) {
                debug("connection error PROTOCOL_ERROR -- {};", "cannot open stream $id - not client initiated")
                return Result.Err<Unit, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
            }
            Result.Ok<Unit, Error>(Unit)
        } else {
            // Ensure that the ID is a valid server initiated ID
            if (!mode.isPushPromise() || !id.isServerInitiated()) {
                debug("connection error PROTOCOL_ERROR -- {};", "cannot open stream $id - not server initiated")
                return Result.Err<Unit, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
            }
            Result.Ok<Unit, Error>(Unit)
        }
    }
}

public sealed class PollMessage {
    public class Client internal constructor(valueCtorArg: Response<Unit>) : PollMessage() {
        public var value: Response<Unit> = valueCtorArg
            internal set

        public operator fun component1(): Response<Unit> = this.value

        public fun copy(value: Response<Unit> = this.value): Client = Client(valueCtorArg = value)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Client) return false
            if (this.value != other.value) return false
            return true
        }

        override fun hashCode(): Int = this.value.hashCode()

        public companion object {
            public operator fun invoke(
                value: Response<Unit>,
            ): Client = Client(
                valueCtorArg = value,
            )
        }
    }
    public class Server internal constructor(valueCtorArg: Request<Unit>) : PollMessage() {
        public var value: Request<Unit> = valueCtorArg
            internal set

        public operator fun component1(): Request<Unit> = this.value

        public fun copy(value: Request<Unit> = this.value): Server = Server(valueCtorArg = value)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Server) return false
            if (this.value != other.value) return false
            return true
        }

        override fun hashCode(): Int = this.value.hashCode()

        public companion object {
            public operator fun invoke(
                value: Request<Unit>,
            ): Server = Server(
                valueCtorArg = value,
            )
        }
    }
}
