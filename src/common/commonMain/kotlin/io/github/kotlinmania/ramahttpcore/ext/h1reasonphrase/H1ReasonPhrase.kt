// port-lint: source ext/h1_reason_phrase.rs
package io.github.kotlinmania.ramahttpcore.ext.h1reasonphrase

import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.convert.AsRef
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.mem.FieldSpec
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.copyFromSlice

/**
 * A reason phrase in an HTTP/1 response.
 *
 * # Clients
 *
 * For clients, a `ReasonPhrase` will be present in the extensions of the `http.Response` returned
 * for a request if the reason phrase is different from the canonical reason phrase for the
 * response's status code. For example, if a server returns `HTTP / 1.1 200 Awesome`, the
 * `ReasonPhrase` will be present and contain `Awesome`, but if a server returns `HTTP / 1.1 200 OK`,
 * the response will not contain a `ReasonPhrase`.
 *
 * # Servers
 *
 * When a `ReasonPhrase` is present in the extensions of the `http.Response` written by a server,
 * its contents will be written in place of the canonical reason phrase when responding via HTTP/1.
 */
public open class ReasonPhrase(
    public var value: Bytes,
) : AsRef<List<UByte>> {
    public var field0: Bytes
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): ReasonPhrase = ReasonPhrase(value)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is ReasonPhrase) return false
        if (this.value != other.value) return false
        return true
    }

    override fun hashCode(): Int = this.value.hashCode()

    override fun toString(): String = "ReasonPhrase(value=$value)"

    /**
     * Gets the reason phrase as bytes.
     */
    public open fun asBytes(): List<UByte> = this.value

    public override fun asRef(): List<UByte> = this.value

    public companion object {
        /**
         * Converts a static byte slice to a reason phrase.
         */
        public fun fromStatic(reason: List<UByte>): ReasonPhrase {
            // Note: this can be made const once MSRV is >= 1.57.0
            if (findInvalidByte(reason) != null) {
                error("invalid byte in static reason phrase")
            }
            return ReasonPhrase(Bytes.fromStatic(reason))
        }

        // Not public on purpose.

        /**
         * Converts a `Bytes` directly into a `ReasonPhrase` without validating.
         *
         * Use with care; invalid bytes in a reason phrase can cause serious security problems if
         * emitted in a response.
         */
        public fun fromBytesUnchecked(reason: Bytes): ReasonPhrase = ReasonPhrase(reason)

        public fun tryFrom(reason: List<UByte>): Result<ReasonPhrase, InvalidReasonPhrase> =
            when (val matchVal = findInvalidByte(reason)) {
                null -> {
                    Result.Ok<ReasonPhrase, InvalidReasonPhrase>(ReasonPhrase(Bytes.copyFromSlice(reason)))
                }
                else -> {
                    val badByte = matchVal
                    Result.Err<ReasonPhrase, InvalidReasonPhrase>(InvalidReasonPhrase(badByte = badByte))
                }
            }

        public fun tryFrom(reason: Vec<UByte, Global>): Result<ReasonPhrase, InvalidReasonPhrase> =
            when (val matchVal = findInvalidByte(reason.asSlice())) {
                null -> {
                    Result.Ok<ReasonPhrase, InvalidReasonPhrase>(ReasonPhrase(Bytes.from(reason)))
                }
                else -> {
                    val badByte = matchVal
                    Result.Err<ReasonPhrase, InvalidReasonPhrase>(InvalidReasonPhrase(badByte = badByte))
                }
            }

        public fun tryFrom(reason: RustAllocString): Result<ReasonPhrase, InvalidReasonPhrase> =
            when (val matchVal = findInvalidByte(reason.asBytes())) {
                null -> {
                    Result.Ok<ReasonPhrase, InvalidReasonPhrase>(ReasonPhrase(Bytes.from(reason)))
                }
                else -> {
                    val badByte = matchVal
                    Result.Err<ReasonPhrase, InvalidReasonPhrase>(InvalidReasonPhrase(badByte = badByte))
                }
            }

        public fun tryFrom(reason: Bytes): Result<ReasonPhrase, InvalidReasonPhrase> =
            when (val matchVal = findInvalidByte(reason)) {
                null -> {
                    Result.Ok<ReasonPhrase, InvalidReasonPhrase>(ReasonPhrase(reason))
                }
                else -> {
                    val badByte = matchVal
                    Result.Err<ReasonPhrase, InvalidReasonPhrase>(InvalidReasonPhrase(badByte = badByte))
                }
            }
    }
}

public fun fromBytes(reason: ReasonPhrase): Bytes = reason.value

/**
 * Error indicating an invalid byte when constructing a `ReasonPhrase`.
 *
 * See [the spec][spec] for details on allowed bytes.
 *
 * [spec]: https://httpwg.org/http-core/draft-ietf-httpbis-messaging-latest.html#rfc.section.4.p.7
 */
public open class InvalidReasonPhrase(
    public var badByte: UByte,
) : Error {
    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            f.append("Invalid byte in reason phrase: ${this.badByte}")
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    override fun toString(): String = StringBuilder().also { this.fmt(it) }.toString()

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<InvalidReasonPhrase> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "InvalidReasonPhrase",
                    fields = listOf(
                        FieldSpec("badByte", 1L, 1L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    InvalidReasonPhrase(
                        (PrimitiveLayouts.U8).readNative(addr),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.U8).writeNative(addr, value.badByte)
                },
            )

        public fun typeLayout(): StructTypeLayout<InvalidReasonPhrase> = TYPE_LAYOUT
    }
}

internal fun isValidByte(b: UByte): Boolean {
    // See https://www.rfc-editor.org/rfc/rfc5234.html#appendix-B.1
    fun isVchar(b1: UByte): Boolean = 0x21u.toUByte() <= b1 && b1 <= 0x7Eu.toUByte()

    // See https://httpwg.org/http-core/draft-ietf-httpbis-semantics-latest.html#fields.values
    //
    // The 0xFF comparison is technically redundant, but it matches the text of the spec more
    // clearly and will be optimized away.
    fun isObsText(b1: UByte): Boolean = 0x80u.toUByte() <= b1 && b1 <= 0xFFu.toUByte()
    // See https://httpwg.org/http-core/draft-ietf-httpbis-messaging-latest.html#rfc.section.4.p.7
    return b == 9u.toUByte() || b == 32u.toUByte() || isVchar(b) || isObsText(b)
}

internal fun findInvalidByte(bytes: List<UByte>): UByte? {
    var i = 0
    while (i < bytes.size) {
        val b = bytes[i]
        if (!isValidByte(b)) {
            return b
        }
        i += 1
    }
    return null
}
