// port-lint: tests proto/h1/dispatch.rs
package io.github.kotlinmania.ramahttpcore.proto.h1.dispatch

import io.github.kotlinmania.ramacore.ServiceInput
import io.github.kotlinmania.ramahttpcore.body.length.DecodedLength
import io.github.kotlinmania.ramahttpcore.client.dispatch.channel
import io.github.kotlinmania.ramahttpcore.proto.h1.conn.Conn
import io.github.kotlinmania.ramahttpcore.proto.h2.client.new
import io.github.kotlinmania.ramahttptypes.Request
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.tokiotest.io.Builder
import io.github.kotlinmania.tokiotest.macros.assertReadyOk
import io.github.kotlinmania.tokiotest.task.spawn
import io.github.kotlinmania.ramahttpcore.body.incoming.Incoming as IncomingBody

public class DispatchInlineTests {
    @kotlin.test.Test
    public fun clientReadBytesBeforeWritingRequest() {
        spawn(Unit).enter({ cx, _ ->
            var (io, handle) = Builder.new().buildWithHandle()
            val io1 = ServiceInput.new(io)
            // Block at 0 for now, but we will release this response before
            // the request is ready to write later...
            var (tx, rx) = channel()
            val conn = Conn.new(io1)
            var dispatcher = Dispatcher.new(Client.new(rx), conn)
            // First poll is needed to allow tx to send...
            check(Pin.new(dispatcher).poll(cx).isPending())
            // Unblock our IO, which has a response before we've sent request!
            //
            handle.read("HTTP/1.1 200 OK\r\n\r\n".encodeToByteArray().map { it.toUByte() })
            var resRx = tx.trySend(Request.new(IncomingBody.empty())).unwrap()
            assertReadyOk(Pin.new(dispatcher).poll(cx))
            val err = assertReadyOk(Pin.new(resRx).poll(cx)).expectErr("callback should send error")
            run {
                val matchVal = Pair(err.error.isCanceled(), err.message.asRef())
                when {
                    matchVal.first == true && matchVal.second != null -> Unit
                    else -> error("expected Canceled, got $err")
                }
            }
        })
    }

    @kotlin.test.Test
    public fun clientFlushingIsNotReadyForNextRequest() {
        val (io, handle) =
            Builder
                .new()
                .write("POST / HTTP/1.1\r\ncontent-length: 4\r\n\r\n".encodeToByteArray().map { it.toUByte() })
                .read("HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n".encodeToByteArray())
                .wait(Duration.fromSecs(2uL))
                .buildWithHandle()
        val io1 = ServiceInput.new(io)
        var (tx, rx) = channel()
        val conn = Conn.new(io1)
        conn.setWriteStrategyQueue()
        val dispatcher = Dispatcher.new(Client.new(rx), conn)
        io.github.kotlinmania.tokio.spawn(dispatcher)
        val body1 = run {
            var (tx1, body) = IncomingBody.newChannel(DecodedLength.new(4uL), false)
            tx1.trySendData("reee").unwrap()
            body
        }
        val req =
            Request
                .builder()
                .method("POST")
                .body(body1)
                .unwrap()
        val res = tx.trySend(req).unwrap().expect("response")
        drop(res)
        check(!tx.isReady())
    }

    @kotlin.test.Test
    public fun bodyEmptyChunksIgnored() {
        val io = Builder.new().wait(Duration.fromSecs(5uL)).build()
        val io1 = ServiceInput.new(io)
        var (tx, rx) = channel()
        val conn = Conn.new(io1)
        val dispatcher = spawn(Dispatcher.new(Client.new(rx), conn))
        // First poll is needed to allow tx to send...
        check(dispatcher.poll().isPending())
        val body1 = run {
            var (tx1, body) = IncomingBody.channel()
            tx1.trySendData("").unwrap()
            body
        }
        tx.trySend(Request.new(body1)).unwrap()
        // Ensure conn.writeBody wasn't called with the empty chunk.
        // If it is, it will trigger an assertion.
        check(dispatcher.poll().isPending())
    }
}
