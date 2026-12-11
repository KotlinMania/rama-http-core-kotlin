// port-lint: source headers.rs
package io.github.kotlinmania.ramahttpcore.headers

import io.github.kotlinmania.ramacore.bytes.BytesMut
import io.github.kotlinmania.ramahttptypes.HeaderMap
import io.github.kotlinmania.ramahttptypes.HeaderValue
import io.github.kotlinmania.ramahttptypes.Method
import io.github.kotlinmania.ramahttptypes.header.ContentLength
import io.github.kotlinmania.ramahttptypes.header.OccupiedEntry
import io.github.kotlinmania.ramahttptypes.header.TRANSFER_ENCODING
import io.github.kotlinmania.ramahttptypes.header.ValueIter
import io.github.kotlinmania.rustlang.core.char.methods.eqIgnoreAsciiCase
import io.github.kotlinmania.rustlang.core.num.checkedAdd
import io.github.kotlinmania.rustlang.core.num.checkedMul
import io.github.kotlinmania.rustlang.core.result.Result

public fun connectionKeepAlive(value: HeaderValue): Boolean = connectionHas(value, "keep-alive")

public fun connectionClose(value: HeaderValue): Boolean = connectionHas(value, "close")

internal fun connectionHas(value: HeaderValue, needle: String): Boolean {
    when (val matchVal = value.toStr()) {
        is Result.Ok -> {
            val s = matchVal.okValue()
            for (value1 in s.split(',')) {
                if (value1.trim().eqIgnoreAsciiCase(needle)) {
                    return true
                }
            }
        }
        else -> {}
    }
    return false
}

public fun contentLengthParse(value: HeaderValue): ULong? = fromDigits(value.asBytes())

public fun contentLengthParseAll(headers: HeaderMap): ULong? = contentLengthParseAllValues(headers.getAll(ContentLength).intoIter())

public fun contentLengthParseAllValues(values: ValueIter<HeaderValue>): ULong? {
    // If multiple Content-Length headers were sent, everything can still
    // be alright if they all contain the same value, and all parse
    // correctly. If not, then it's an error.
    var contentLength: ULong? = null
    for (h in values) {
        when (val matchVal = h.toStr()) {
            is Result.Ok -> {
                val line = matchVal.okValue()
                for (v in line.split(',')) {
                    when (val matchVal1 = fromDigits(v.trim().encodeToByteArray().map { it.toUByte() })) {
                        null -> {
                            return null
                        }
                        else -> {
                            val n = matchVal1
                            if (contentLength == null) {
                                contentLength = n
                            } else if (contentLength != n) {
                                return null
                            }
                        }
                    }
                }
            }
            else -> {
                return null
            }
        }
    }
    return contentLength
}

internal fun fromDigits(bytes: List<UByte>): ULong? {
    val RADIX: ULong = 10uL
    // cannot use FromStr for u64, since it allows a signed prefix
    var result = 0uL
    if (bytes.isEmpty()) {
        return null
    }
    for (b in bytes) {
        // can't use char.toDigit, since we haven't verified these bytes
        // are utf-8.
        when (b) {
            in 48u.toUByte()..57u.toUByte() -> {
                result = (result.checkedMul(RADIX) ?: return null)
                result = (result.checkedAdd(((b - 48u.toUByte()).toUByte()).toULong()) ?: return null)
            }
            else -> {
                // not a DIGIT, get outta here!
                return null
            }
        }
    }
    return result
}

public fun methodHasDefinedPayloadSemantics(method: Method): Boolean =
    !when (method) {
        Method.GET, Method.HEAD, Method.DELETE, Method.CONNECT -> true
        else -> false
    }

public fun setContentLengthIfMissing(headers: HeaderMap, len: ULong) {
    headers.entry(ContentLength).orInsertWith({ HeaderValue.from(len) })
}

public fun transferEncodingIsChunked(headers: HeaderMap): Boolean = isChunked(headers.getAll(TRANSFER_ENCODING).intoIter())

public fun isChunked(encodings: ValueIter<HeaderValue>): Boolean {
    // chunked must always be the last encoding, according to spec
    when (val matchVal = encodings.nextBack()) {
        null -> {}
        else -> {
            val line = matchVal
            return isChunked(line)
        }
    }
    return false
}

public fun isChunked(value: HeaderValue): Boolean {
    // chunked must always be the last encoding, according to spec
    run {
        val matchVal = value.toStr()
        if (matchVal is Result.Ok) {
            val s = matchVal.okValue()
            run {
                val matchVal1 = s.rsplit(',').next()
                if (matchVal1 != null) {
                    val encoding = matchVal1
                    return encoding.trim().eqIgnoreAsciiCase("chunked")
                } else {}
            }
        } else {}
    }
    return false
}

public fun addChunked(entry: OccupiedEntry<HeaderValue>) {
    val CHUNKED: String = "chunked"
    when (val matchVal = entry.iterMut().nextBack()) {
        null -> {}
        else -> {
            val line = matchVal
            // + 2 for ", "
            val newCap = (line.encodeToByteArray().map { it.toUByte() }).size + CHUNKED.length + 2
            val buf = BytesMut.withCapacity(newCap)
            buf.extendFromSlice(line.encodeToByteArray().map { it.toUByte() })
            buf.extendFromSlice(", ".encodeToByteArray())
            buf.extendFromSlice(CHUNKED.encodeToByteArray().map { it.toUByte() })
            run {
                val matchVal1 = HeaderValue.fromMaybeShared(buf.freeze())
                when (matchVal1) { is Result.Ok<*, *> -> {
                    val v = matchVal1.okValue()
                    line = v
                }; is Result.Err<*, *> -> {
                    val err = matchVal1.errValue()
                    debug("failed to create header with chunked added from original header value: {err}; append entry instead")
                    entry.append(HeaderValue.fromStatic(CHUNKED))
                } }
            }
            return
        }
    }
    entry.insert(HeaderValue.fromStatic(CHUNKED))
}
