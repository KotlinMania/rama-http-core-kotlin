// port-lint: source common/buf.rs
package io.github.kotlinmania.ramahttpcore.common.buf

import io.github.kotlinmania.ramacore.bytes.Buf
import io.github.kotlinmania.ramacore.bytes.BufMut
import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramacore.bytes.BytesMut
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.collections.vecdeque.VecDeque
import io.github.kotlinmania.rustlang.core.io.ioslice.IoSlice
import io.github.kotlinmania.rustlang.core.mem.NativeHandleTypeLayout
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

public open class BufList<T> internal constructor(
    bufsCtorArg: VecDeque<T, Global>,
) {
    public var bufs: VecDeque<T, Global> = bufsCtorArg
        internal set

    public companion object {
        public operator fun <T> invoke(
            bufs: VecDeque<T, Global>,
        ): BufList<T> = BufList<T>(
            bufsCtorArg = bufs,
        )

        public fun <T : Buf> new(): BufList<T> = BufList(bufs = VecDeque.new<T>(NativeHandleTypeLayout<T>()))
    }
}

public fun <T : Buf> BufList<T>.push(buf: T) {
    check(buf.hasRemaining())
    this.bufs.pushBack(buf)
}

public fun <T : Buf> BufList<T>.bufsCnt(): Int = this.bufs.len()

public fun <T : Buf> BufList<T>.remaining(): Int = this.bufs.iter().map({ buf -> buf.remaining() }).sum()

public fun <T : Buf> BufList<T>.chunk(): List<UByte> = (this.bufs.front()?.let(Buf::chunk) ?: emptyList())

public fun <T : Buf> BufList<T>.advance(cnt: Int) {
    var cnt1 = cnt
    while (cnt1 > 0) {
        run {
            val front = this.bufs[0]
            val rem = front.remaining()
            if (rem > cnt1) {
                front.advance(cnt1)
                return
            } else {
                front.advance(rem)
                cnt1 -= rem
            }
        }
        this.bufs.popFront()
    }
}

public fun <T : Buf> BufList<T>.chunksVectored(dst: MutableList<IoSlice>): Int {
    if (dst.isEmpty()) {
        return 0
    }
    var vecs = 0
    for (buf in this.bufs) {
        vecs += buf.chunksVectored(dst.subList(vecs, dst.size))
        if (vecs == dst.size) {
            break
        }
    }
    return vecs
}

public fun <T : Buf> BufList<T>.copyToBytes(len: Int): Bytes {
    // Our inner buffer may have an optimized version of copyToBytes, and if the whole
    // request can be fulfilled by the front buffer, we can take advantage.
    return run {
        val matchVal = this.bufs.frontMut()
        when {
            matchVal != null && matchVal.remaining() == len -> {
                val front = matchVal
                val b = front.copyToBytes(len)
                this.bufs.popFront()
                b
            }
            matchVal != null && matchVal.remaining() > len -> {
                val front1 = matchVal
                front1.copyToBytes(len)
            }
            else -> {
                check(len <= this.remaining()) { "`len` greater than remaining" }
                val bm = BytesMut.withCapacity(len)
                bm.put(this.take(len))
                bm.freeze()
            }
        }
    }
}
