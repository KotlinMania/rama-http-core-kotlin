package io.github.kotlinmania.ramahttpcore.proto.h1

import io.github.kotlinmania.httparse.ParserConfig
import io.github.kotlinmania.ramacore.Extensions
import io.github.kotlinmania.ramahttpcore.body.length.DecodedLength
import io.github.kotlinmania.ramahttpcore.ext.informational.OnInformational
import io.github.kotlinmania.ramahttpcore.proto.BodyLength
import io.github.kotlinmania.ramahttpcore.proto.MessageHead
import io.github.kotlinmania.ramahttptypes.HeaderMap
import io.github.kotlinmania.ramahttptypes.Method
import io.github.kotlinmania.ramahttptypes.Version
import io.github.kotlinmania.rustlang.core.mem.FieldSpec
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout

public open class ParsedMessage<T>(
    public var head: MessageHead<T>,
    public var decode: DecodedLength,
    public var expectContinue: Boolean,
    public var keepAlive: Boolean,
    public var wantsUpgrade: Boolean,
) {
    override fun toString(): String = "ParsedMessage(head=$head, decode=$decode, expectContinue=$expectContinue, keepAlive=$keepAlive, wantsUpgrade=$wantsUpgrade)"

    public companion object
}

public open class ParseContext(
    public var reqMethod: Method?,
    public var h1ParserConfig: ParserConfig,
    public var h1MaxHeaders: Int?,
    public var h09Responses: Boolean,
    public var onInformational: OnInformational?,
    /**
     * This can be consumed but we pass this as mut ref to prevent cloning in parse loops
     */
    public var extensions: Extensions?,
) {
    public companion object
}

public open class EncodeHead<S>(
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
    public companion object
}

/**
 * Passed to Http1Transaction.encode
 */
public open class Encode<T>(
    public var head: EncodeHead<T>,
    public var body: BodyLength?,
    public var keepAlive: Boolean,
    public var reqMethod: Method?,
    public var titleCaseHeaders: Boolean,
    public var dateHeader: Boolean,
) {
    public companion object
}

/**
 * Extra flags that a request "wants", like expect-continue or upgrades.
 */
public open class Wants(
    public var value: UByte,
) {
    public var field0: UByte
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): Wants = Wants(value)

    override fun toString(): String = "Wants(value=$value)"

    public open fun add(other: Wants): Wants = Wants(this.value or other.value)

    public open fun contains(other: Wants): Boolean = (this.value and other.value) == other.value

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<Wants> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "Wants",
                    fields = listOf(
                        FieldSpec("value", 1L, 1L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    Wants(
                        (PrimitiveLayouts.U8).readNative(addr),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.U8).writeNative(addr, value.value)
                },
            )

        public fun typeLayout(): StructTypeLayout<Wants> = TYPE_LAYOUT

        public val EMPTY: Wants
            get() = Wants(0x0u.toUByte())

        public val EXPECT: Wants
            get() = Wants(0x1u.toUByte())

        public val UPGRADE: Wants
            get() = Wants(0x2u.toUByte())
    }
}
