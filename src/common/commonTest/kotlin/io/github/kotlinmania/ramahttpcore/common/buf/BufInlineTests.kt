// port-lint: tests common/buf.rs
package io.github.kotlinmania.ramahttpcore.common.buf

import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.mem.NativeHandleTypeLayout
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.num.wrappingAdd
import io.github.kotlinmania.rustlang.core.ptr.constptr.wrappingAdd
import io.github.kotlinmania.rustlang.core.slice.asPtr
import io.github.kotlinmania.rustlang.std.Ptr

internal fun helloWorldBuf(): BufList<Bytes> = BufList(bufs = Vec.from(listOf(Bytes.from("Hello"), Bytes.from(" "), Bytes.from("World")), NativeHandleTypeLayout<Bytes>()).into())

public class BufInlineTests {
    @kotlin.test.Test
    public fun toBytesShorter() {
        val bufs = helloWorldBuf()
        val oldPtr = bufs.chunk().asPtr()
        val start = bufs.copyToBytes(4)
        check(start == "Hell")
        check(Ptr.eq(oldPtr, start.asPtr()))
        check(bufs.chunk() == "o".encodeToByteArray())
        check(Ptr.eq(oldPtr.wrappingAdd(4, PrimitiveLayouts.U8), bufs.chunk().asPtr()))
        check(bufs.remaining() == 7)
    }

    @kotlin.test.Test
    public fun toBytesEq() {
        val bufs = helloWorldBuf()
        val oldPtr = bufs.chunk().asPtr()
        val start = bufs.copyToBytes(5)
        check(start == "Hello")
        check(Ptr.eq(oldPtr, start.asPtr()))
        check(bufs.chunk() == " ".encodeToByteArray())
        check(bufs.remaining() == 6)
    }

    @kotlin.test.Test
    public fun toBytesLonger() {
        val bufs = helloWorldBuf()
        val start = bufs.copyToBytes(7)
        check(start == "Hello W")
        check(bufs.remaining() == 4)
    }

    @kotlin.test.Test
    public fun oneLongBufToBytes() {
        val buf = BufList.new()
        buf.push((("Hello World".encodeToByteArray() as Any?) as List<Any?>))
        check(buf.copyToBytes(5) == "Hello")
        check(buf.chunk() == " World".encodeToByteArray())
    }

    @kotlin.test.Test
    public fun bufToBytesTooMany() {
        val panic = kotlin.test.assertFails(block = fun() {
            helloWorldBuf().copyToBytes(42)
        })
        kotlin.test.assertTrue(panic.message?.contains("`len` greater than remaining") == true)
    }
}
