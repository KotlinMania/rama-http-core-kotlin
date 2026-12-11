// port-lint: tests body/incoming.rs
package io.github.kotlinmania.ramahttpcore.body.incoming

import io.github.kotlinmania.ramahttp.StreamingBody
import io.github.kotlinmania.ramahttp.body.util.BodyExt
import io.github.kotlinmania.ramahttpcore.body.length.DecodedLength
import io.github.kotlinmania.ramahttptypes.body.SizeHint
import io.github.kotlinmania.rustlang.core.mem.NativeHandleTypeLayout
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.mem.sizeOf
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.tokiotest.task.spawn

public class IncomingInlineTests {
    @kotlin.test.Test
    public fun testSizeOf() {
        // These are mostly to help catch *accidentally* increasing
        // the size by too much.
        val bodySize = sizeOf<Incoming>(typeLayoutT = NativeHandleTypeLayout<Incoming>())
        val bodyExpectedSize = sizeOf<ULong>(typeLayoutT = PrimitiveLayouts.U64) * 5
        check(bodySize <= bodyExpectedSize) { "Body size = $bodySize <= $bodyExpectedSize" }
        // assertEq(bodySize, mem.sizeOf::<Option<Incoming>>(), "Option<Incoming>");
        check(sizeOf<Sender>(typeLayoutT = NativeHandleTypeLayout<Sender>()) == sizeOf<Int>(typeLayoutT = PrimitiveLayouts.USIZE32) * 5)
        check(sizeOf<Sender>(typeLayoutT = NativeHandleTypeLayout<Sender>()) == sizeOf<Sender?>(typeLayoutT = NativeHandleTypeLayout<Sender?>()))
    }

    @kotlin.test.Test
    public fun sizeHint() {
        fun eq(body: Incoming, b: SizeHint, note: String) {
            val a = body.sizeHint()
            check(a.lower() == b.lower())
            check(a.upper() == b.upper())
        }
        eq(Incoming.empty(), SizeHint.withExact(0), "empty")
        eq(Incoming.channel().second, SizeHint.new(), "channel")
        eq(Incoming.newChannel(DecodedLength.new(4uL), false).second, SizeHint.withExact(4), "channel with length")
    }

    @kotlin.test.Test
    public fun channelAbort() {
        var (tx, rx) = Incoming.channel()
        tx.abort()
        val err = rx.frame().unwrap().unwrapErr()
        check(err.isBodyWriteAborted()) { "$err" }
    }

    @kotlin.test.Test
    public fun channelAbortWhenBufferIsFull() {
        var (tx, rx) = Incoming.channel()
        tx.trySendData("chunk 1").expect("send 1")
        // buffer is full, but can still send abort
        tx.abort()
        val chunk1 =
            rx
                .frame()
                .expect("item 1")
                .expect("chunk 1")
                .intoData()
                .unwrap()
        check(chunk1 == "chunk 1")
        val err = rx.frame().unwrap().unwrapErr()
        check(err.isBodyWriteAborted()) { "$err" }
    }

    @kotlin.test.Test
    public fun channelBuffersOne() {
        var (tx, rx) = Incoming.channel()
        tx.trySendData("chunk 1").expect("send 1")
        // buffer is now full
        val chunk2 = tx.trySendData("chunk 2").expectErr("send 2")
        check(chunk2 == "chunk 2")
    }

    @kotlin.test.Test
    public fun channelEmpty() {
        var (_, rx) = Incoming.channel()
        check(rx.frame() == null)
    }

    @kotlin.test.Test
    public fun channelReady() {
        var (tx, rx) = Incoming.newChannel(DecodedLength.CHUNKED, false)
        val txReady = spawn(tx.ready())
        check(txReady.poll().isReady()) { "tx is ready immediately" }
    }

    @kotlin.test.Test
    public fun channelWanter() {
        var (tx, rx) = Incoming.newChannel(DecodedLength.CHUNKED, true)
        val txReady = spawn(tx.ready())
        val rxData = spawn(rx.frame())
        check(txReady.poll().isPending()) { "tx isn't ready before rx has been polled" }
        check(rxData.poll().isPending()) { "poll rx.data" }
        check(txReady.isWoken()) { "rx poll wakes tx" }
        check(txReady.poll().isReady()) { "tx is ready after rx has been polled" }
    }

    @kotlin.test.Test
    public fun channelNoticesClosure() {
        var (tx, rx) = Incoming.newChannel(DecodedLength.CHUNKED, true)
        val txReady = spawn(tx.ready())
        check(txReady.poll().isPending()) { "tx isn't ready before rx has been polled" }
        drop(rx)
        check(txReady.isWoken()) { "dropping rx wakes tx" }
        run {
            val matchVal = txReady.poll()
            when {
                matchVal is Poll.Ready && matchVal.value is Result.Err && matchVal.value.errValue().isClosed() -> Unit
                else -> {
                    val unexpected = matchVal
                    error("tx poll ready unexpected: $unexpected")
                }
            }
        }
    }
}
