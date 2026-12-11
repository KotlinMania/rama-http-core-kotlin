package io.github.kotlinmania.ramahttpcore.proto.h1

import io.github.kotlinmania.ramacore.bytes.BytesMut
import io.github.kotlinmania.ramahttpcore.error.Error
import io.github.kotlinmania.ramahttpcore.error.Parse
import io.github.kotlinmania.ramahttpcore.proto.MessageHead
import io.github.kotlinmania.ramahttpcore.proto.h1.encode.Encoder
import io.github.kotlinmania.ramahttpcore.proto.h1.role.Client
import io.github.kotlinmania.ramahttpcore.proto.h1.role.Server
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.result.Result

public typealias ClientTransaction = Client

public typealias ServerTransaction = Server

public interface Http1Transaction<Incoming, Outgoing> {
    public val LOG: String

    public fun parse(bytes: BytesMut, ctx: ParseContext): ParseResult<Incoming>

    public fun encode(enc: Encode<Outgoing>, dst: Vec<UByte, Global>): io.github.kotlinmania.ramahttpcore.error.Result<Encoder>

    public fun onError(err: Error): MessageHead<Outgoing>?

    public fun isClient(): Boolean = !this.isServer()

    public fun isServer(): Boolean = !this.isClient()

    public fun shouldErrorOnParseEof(): Boolean = this.isClient()

    public fun shouldReadFirst(): Boolean = this.isServer()

    public fun updateDate() {}

    public companion object {
        public fun <Incoming, Outgoing> updateDate() {}
    }
}

/**
 * Result newtype for Http1Transaction.parse.
 */
public typealias ParseResult<T> = Result<ParsedMessage<T>?, Parse<*>>
