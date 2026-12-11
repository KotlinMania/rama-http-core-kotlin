// port-lint: tests proto/h1/io.rs
package io.github.kotlinmania.ramahttpcore.proto.h1.io

import io.github.kotlinmania.ramacore.Extensions
import io.github.kotlinmania.ramacore.ServiceInput
import io.github.kotlinmania.ramahttpcore.proto.h1.ClientTransaction
import io.github.kotlinmania.ramahttpcore.proto.h1.ParseContext
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.cmp.max
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.num.isPowerOfTwo
import io.github.kotlinmania.rustlang.core.num.saturatingMul
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.rustlang.std.future.pollFn
import io.github.kotlinmania.tokiotest.io.Builder as Mock

public class IoInlineTests {
    // @cfg(feature = "nightly")
    // use test.Bencher;
    //
    // impl<T: Read> MemRead for AsyncIo<T> (
    // fn readMem(self, len: Int) -> Poll<Bytes, io.Error> (
    // let mut v = vec[0; len];
    // let n = tryNb(self.read(v.asMutSlice()));
    // Ok(Async.Ready(BytesMut.from(&v[..n]).freeze()))
    // )
    // )
    //
    @kotlin.test.Test
    public fun iobufWriteEmptySlice() {
        // Note(eliza): can i have writev back pls T_T
        // // First, let's just check that the Mock would normally return an
        // // error on an unexpected write, even if the buffer is empty...
        // let mut mock = Mock.new().build();
        // std.future.pollFn(|cx| (
        // Pin.new(mock).pollWriteBuf(cx, Cursor.new(&[]))
        // ))
        // .await
        // .expectErr("should be a broken pipe");
        // // underlying io will return the logic error upon write,
        // // so we are testing that the ioBuf does not trigger a write
        // // when there is nothing to flush
        // let mock = Mock.new().build();
        // let mut ioBuf = Buffered::<_, Cursor<Vec<u8>>>::new(mock);
        // ioBuf.flush().await.expect("should short-circuit flush");
    }

    @kotlin.test.Test
    public fun parseReadsUntilBlocked() {
        val mock =
            Mock
                .new()
                .read("HTTP/1.1 200 OK\r\n".encodeToByteArray())
                .read("Server: rama\r\n".encodeToByteArray())
                .wait(Duration.fromSecs(1uL))
                .build()
        val mock1 = ServiceInput.new(mock)
        val buffered = Buffered.new(mock1)
        // We expect a `parse` to be not ready, and so can't await it directly.
        // Rather, this `pollFn` will wrap the `Poll` result.
        pollFn({ cx: Context ->
            val parseCtx = ParseContext(reqMethod = null, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h09Responses = false, onInformational = null, extensions = Extensions.default())
            check(buffered.parse(cx, parseCtx, { wArg0 -> ClientTransaction.parse(wArg0) }).isPending())
            Poll.Ready(Unit)
        })
        check(buffered.readBuf == "HTTP/1.1 200 OK\r\nServer: rama\r\n".encodeToByteArray())
    }

    @kotlin.test.Test
    public fun readStrategyAdaptiveIncrements() {
        val strategy = ReadStrategy.default()
        check(strategy.next() == 8192)
        // Grows if record == next
        strategy.record(8192)
        check(strategy.next() == 16384)
        strategy.record(16384)
        check(strategy.next() == 32768)
        // Enormous records still increment at same rate
        strategy.record(Int.MAX_VALUE)
        check(strategy.next() == 65536)
        val max = strategy.max()
        while (strategy.next() < max) {
            strategy.record(max)
        }
        check(strategy.next() == max)
        strategy.record(max + 1)
        check(strategy.next() == max)
    }

    @kotlin.test.Test
    public fun readStrategyAdaptiveDecrements() {
        val strategy = ReadStrategy.default()
        strategy.record(8192)
        check(strategy.next() == 16384)
        strategy.record(1)
        check(strategy.next() == 16384)
        strategy.record(8192)
        check(strategy.next() == 16384)
        strategy.record(1)
        check(strategy.next() == 16384)
        strategy.record(1)
        check(strategy.next() == 8192)
        strategy.record(1)
        check(strategy.next() == 8192)
        strategy.record(1)
        check(strategy.next() == 8192)
    }

    @kotlin.test.Test
    public fun readStrategyAdaptiveStaysTheSame() {
        val strategy = ReadStrategy.default()
        strategy.record(8192)
        check(strategy.next() == 16384)
        strategy.record(8193)
        check(strategy.next() == 16384)
        strategy.record(8193)
        check(strategy.next() == 16384)
    }

    @kotlin.test.Test
    public fun readStrategyAdaptiveMaxFuzz() {
        fun fuzz(max: Int) {
            val strategy = ReadStrategy.withMax(max)
            while (strategy.next() < max) {
                strategy.record(Int.MAX_VALUE)
            }
            var next = strategy.next()
            while (next > 8192) {
                strategy.record(1)
                strategy.record(1)
                next = strategy.next()
                check(next.isPowerOfTwo()) { "decrement should be powers of two: $next (max = $max)" }
            }
        }
        var max = 8192
        while (max < Int.MAX_VALUE) {
            fuzz(max)
            max = (max / 2).saturatingMul(3)
        }
        fuzz(Int.MAX_VALUE)
    }

    // needs to trigger a debugAssert
    @kotlin.test.Test
    public fun writeBufRequiresNonEmptyBufs() {
        kotlin.test.assertFails(block = fun() {
            val mock = Mock.new().build()
            val mock1 = ServiceInput.new(mock)
            val buffered = Buffered.new(mock1)
            buffered.buffer(Cursor.new(Vec.new()))
        })
    }

    //
    // Note: needs tokioTest.io to allow configure writeBuf calls
    // @Test
    // fn writeBufQueue() (
    // let _ = prettyEnvLogger.tryInit();
    //
    // let mock = AsyncIo.newBuf(vec[], 1024);
    // let mut buffered = Buffered::<_, Cursor<Vec<u8>>>::new(mock);
    //
    //
    // buffered.headersBuf().extend(b"hello ");
    // buffered.buffer(Cursor.new(b"world, ".toVec()));
    // buffered.buffer(Cursor.new(b"it's ".toVec()));
    // buffered.buffer(Cursor.new(b"rama!".toVec()));
    // assertEq(buffered.writeBuf.queue.bufsCnt(), 3);
    // buffered.flush().unwrap();
    //
    // assertEq(buffered.io, b"hello world, it's rama!");
    // assertEq(buffered.io.numWrites(), 1);
    // assertEq(buffered.writeBuf.queue.bufsCnt(), 0);
    // )
    //
    @kotlin.test.Test
    public fun writeBufFlatten() {
        val mock = Mock.new().write("hello world, it's rama!".encodeToByteArray()).build()
        val mock1 = ServiceInput.new(mock)
        val buffered = Buffered.new(mock1)
        buffered.writeBuf.setStrategy(WriteStrategy.Flatten)
        buffered.headersBuf().extend("hello ".encodeToByteArray())
        buffered.buffer(Cursor.new("world, ".encodeToByteArray().toVec()))
        buffered.buffer(Cursor.new("it's ".encodeToByteArray().toVec()))
        buffered.buffer(Cursor.new("rama!".encodeToByteArray().toVec()))
        check(buffered.writeBuf.queue.bufsCnt() == 0)
        buffered.flush().expect("flush")
    }

    @kotlin.test.Test
    public fun writeBufFlattenPartiallyFlushed() {
        val b = { s: String -> Cursor.new(Vec.from((s.encodeToByteArray().map { it.toUByte() }))) }
        val writeBuf = WriteBuf.new<Cursor<Vec<UByte, Global>>>(WriteStrategy.Flatten)
        writeBuf.buffer(b("hello "))
        writeBuf.buffer(b("world, "))
        check(writeBuf.chunk() == "hello world, ".encodeToByteArray())
        // advance most of the way, but not all
        writeBuf.advance(11)
        check(writeBuf.chunk() == ", ".encodeToByteArray())
        check(writeBuf.headers.pos == 11)
        check(writeBuf.headers.bytes.capacity() == INIT_BUFFER_SIZE)
        // there's still room in the headers buffer, so just push on the end
        writeBuf.buffer(b("it's rama!"))
        check(writeBuf.chunk() == ", it's rama!".encodeToByteArray())
        check(writeBuf.headers.pos == 11)
        val rem1 = writeBuf.remaining()
        val cap = writeBuf.headers.bytes.capacity()
        // but when this would go over capacity, don't copy the old bytes
        writeBuf.buffer(Cursor.new(Vec.fromElem(88u.toUByte(), cap, PrimitiveLayouts.U8)))
        check(writeBuf.remaining() == cap + rem1)
        check(writeBuf.headers.pos == 0)
    }

    @kotlin.test.Test
    public fun writeBufQueueDisableAuto() {
        val mock =
            Mock
                .new()
                .write("hello ".encodeToByteArray())
                .write("world, ".encodeToByteArray())
                .write("it's ".encodeToByteArray())
                .write("rama!".encodeToByteArray())
                .build()
        val mock1 = ServiceInput.new(mock)
        val buffered = Buffered.new(mock1)
        buffered.writeBuf.setStrategy(WriteStrategy.Queue)
        // we have 4 buffers, and vec IO disabled, but explicitly said
        // don't try to auto detect (via setting strategy above)
        buffered.headersBuf().extend("hello ".encodeToByteArray())
        buffered.buffer(Cursor.new("world, ".encodeToByteArray().toVec()))
        buffered.buffer(Cursor.new("it's ".encodeToByteArray().toVec()))
        buffered.buffer(Cursor.new("rama!".encodeToByteArray().toVec()))
        check(buffered.writeBuf.queue.bufsCnt() == 3)
        buffered.flush().expect("flush")
        check(buffered.writeBuf.queue.bufsCnt() == 0)
    }
}
