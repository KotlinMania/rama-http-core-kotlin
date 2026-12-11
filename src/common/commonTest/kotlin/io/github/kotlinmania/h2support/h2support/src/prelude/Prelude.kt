// port-lint: tests prelude.rs
package io.github.kotlinmania.h2support.h2support.src.prelude

import io.github.kotlinmania.h2support.h2.client
import io.github.kotlinmania.h2support.h2support.src.frames.SETTINGS
import io.github.kotlinmania.h2support.h2support.src.frames.SETTINGS_ACK
import io.github.kotlinmania.h2support.h2support.src.futureext.select
import io.github.kotlinmania.ramacore.ExtensionsMut
import io.github.kotlinmania.ramacore.bytes.Buf
import io.github.kotlinmania.ramacore.futures.Future
import io.github.kotlinmania.ramacore.futures.future.Either.*
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.mem.NativeHandleTypeLayout
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncWrite
import io.github.kotlinmania.tokiotest.io.Builder

public val MAGIC_PREFACE: List<UByte> = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".encodeToByteArray().map { it.toUByte() }

public interface MockH2<T> {
    public fun handshake(): T

    public fun handshakeReadSettings(settings: List<UByte>): T
}

public fun Builder.handshake(): Builder = this.handshakeReadSettings(SETTINGS)

public fun Builder.handshakeReadSettings(settings: List<UByte>): Builder =
    this
        .write(MAGIC_PREFACE)
        .write(SETTINGS)
        .read(settings)
        .read(SETTINGS_ACK)

public interface ClientExt {
    public fun <Output, F : Future<Output>> run(f: F): Pin<Future<Output>>
}

public fun <Output, T, B, F : Future<Output>> client.Connection<T, B>.run(f: F): Pin<Future<Output>> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf {
    val res = Future.select(this, f)
    return Box.pin(when {
        res is Left && res.value.first is Result.Ok -> {
            val b = res.value.second
            // Connection is done...
            b
        }
        res is Right -> {
            val v = res.value.first
            v
        }
        res is Left && res.value.first is Result.Err -> {
            val e = res.value.first.errValue()
            error("err: $e")
        }
        else -> error("unreachable")
    })
}

public fun buildLargeHeaders(): Vec<Pair<String, RustAllocString>, Global> = Vec.from(listOf(Pair("one", RustAllocString.from("hello")), Pair("two", buildLargeString('2', 4 * 1024)), Pair("three", RustAllocString.from("three")), Pair("four", buildLargeString('4', 4 * 1024)), Pair("five", RustAllocString.from("five")), Pair("six", buildLargeString('6', 4 * 1024)), Pair("seven", RustAllocString.from("seven")), Pair("eight", buildLargeString('8', 4 * 1024)), Pair("nine", RustAllocString.from("nine")), Pair("ten", buildLargeString('0', 4 * 1024)), Pair("eleven", buildLargeString('1', 32 * 1024))), NativeHandleTypeLayout<Pair<String, RustAllocString>>())

internal fun buildLargeString(ch: Char, len: Int): RustAllocString {
    val ret = RustAllocString.new()
    for (unused in 0 until len) {
        ret.push(ch)
    }
    return ret
}
