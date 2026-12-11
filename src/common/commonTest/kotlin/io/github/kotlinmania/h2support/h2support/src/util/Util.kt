// port-lint: tests util.rs
package io.github.kotlinmania.h2support.h2support.src.util

import io.github.kotlinmania.h2support.H2
import io.github.kotlinmania.h2support.h2support.src.frames.data
import io.github.kotlinmania.ramacore.bytes.BufMut
import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramacore.futures.Ready
import io.github.kotlinmania.ramacore.futures.future.pollFn
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.copyFromSlice
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

public fun byteStr(s: String): BytesStr = H2.hpack.BytesStr.tryFrom(Bytes.copyFromSlice(s.encodeToByteArray().map { it.toUByte() })).unwrap()

public fun concat(body: H2.RecvStream): Result<Bytes, H2.Error> {
    val vec = Vec.new()
    while (true) {
        val matchVal = body.data()
        if (matchVal == null) break
        val chunk = matchVal
        vec.put(when (val tryResult = chunk) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Bytes, H2.Error>(tryResult.errValue()) })
    }
    return Result.Ok<Bytes, H2.Error>(vec.into())
}

public fun yieldOnce() {
    var yielded = false
    pollFn({ cx ->
        if (yielded) {
            Poll.Ready(Unit)
        } else {
            yielded = true
            cx.waker().wakeByRef()
            Poll.Pending
        }
    })
}

/**
 * Should only be called after a non-0 capacity was requested for the stream.
 */
public fun waitForCapacity(stream: H2.SendStream<Bytes>, target: Int): WaitForCapacity = WaitForCapacity(stream = stream, target = target)

public open class WaitForCapacity(
    internal var stream: H2.SendStream<Bytes>?,
    public var target: Int,
) : Future<H2.SendStream<Bytes>> {
    public open fun stream(): H2.SendStream<Bytes> = this.stream!!

    public open fun poll(cx: Context): Poll<H2.SendStream<Bytes>> {
        while (true) {
            ready(this.stream().pollCapacity(cx)).unwrap()
            val act = this.stream().capacity()
            // If a non-0 capacity was requested for the stream before calling
            // waitForCapacity, then pollCapacity should return Pending
            // until there is a non-0 capacity.
            check(act != 0)
            if (act >= this.target) {
                return Poll.Ready((this.stream.also { this.stream = null })!!)
            }
        }
    }

    public companion object
}
