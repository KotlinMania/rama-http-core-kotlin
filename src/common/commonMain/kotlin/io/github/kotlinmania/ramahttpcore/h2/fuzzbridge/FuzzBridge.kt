// port-lint: source h2/fuzz_bridge.rs
package io.github.kotlinmania.ramahttpcore.h2.fuzzbridge

import io.github.kotlinmania.ramacore.bytes.BytesMut
import io.github.kotlinmania.ramahttptypes.Method
import io.github.kotlinmania.ramahttptypes.header.HeaderName
import io.github.kotlinmania.ramahttptypes.proto.h2.hpack.Decoder
import io.github.kotlinmania.ramahttptypes.proto.h2.hpack.Encoder
import io.github.kotlinmania.ramahttptypes.proto.h2.hpack.Header
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.io.cursor.Cursor
import io.github.kotlinmania.rustlang.core.mem.NativeHandleTypeLayout
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.str.fromUtf8

public fun fuzzHpack(data: List<UByte>) {
    val decoder = Decoder.new(0)
    val buf = BytesMut.new()
    buf.extend(data)
    decoder.decode(Cursor.new(buf), { h ->})
    when (val matchVal = fromUtf8(data)) {
        is Result.Ok -> {
            val s = matchVal.okValue()
            when (val matchVal1 = Method.fromBytes(s.encodeToByteArray().map { it.toUByte() })) {
                is Result.Ok -> {
                    val h = matchVal1.okValue()
                    val m = Header.Method(h)
                    val encoder = Encoder.new(0, 0)
                    encode(encoder, Vec.from(listOf(m), NativeHandleTypeLayout<Header>()))
                }
                else -> {}
            }
        }
        else -> {}
    }
}

internal fun encode(e: Encoder, hdrs: Vec<Header<HeaderName?>, Global>): BytesMut {
    val dst = BytesMut.withCapacity(1024)
    e.encode(ArrayDeque(hdrs.asSlice()), dst)
    return dst
}
