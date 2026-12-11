// port-lint: tests client/dispatch.rs
package io.github.kotlinmania.ramahttpcore.client.dispatch

import io.github.kotlinmania.rustlang.core.mem.FieldSpec
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

public open class Custom(
    public var value: Int,
) {
    public var field0: Int
        get() = value
        set(v) {
            value = v
        }

    override fun toString(): String = "Custom(value=$value)"

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<Custom> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "Custom",
                    fields = listOf(
                        FieldSpec("value", 4L, 4L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    Custom(
                        (PrimitiveLayouts.I32).readNative(addr),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.I32).writeNative(addr, value.value)
                },
            )

        public fun typeLayout(): StructTypeLayout<Custom> = TYPE_LAYOUT
    }
}

public fun <T, U> Receiver<T, U>.poll(cx: Context): Poll<Pair<T, Callback<T, U>>?> = this.pollRecv(cx)

/**
 * Helper to check if the future is ready after polling once.
 */
public open class PollOnce<F>(
    public var value: F,
) : Future<Unit?> {
    public var field0: F
        get() = value
        set(v) {
            value = v
        }

    public open fun poll(cx: Context): Poll<Unit?> =
        when (Pin.new(this.value).poll(cx)) {
            is Poll.Ready -> Poll.Ready(Unit)
            Poll.Pending -> Poll.Ready(null)
        }

    public companion object
}

public class DispatchInlineTests {
    @kotlin.test.Test
    public fun dropReceiverSendsCancelErrors() {
        var (tx, rx) = channel<Custom, Unit>()
        // must poll once for trySend to succeed
        check(PollOnce(rx).isNone()) { "rx empty" }
        val promise = tx.trySend(Custom(43)).unwrap()
        drop(rx)
        val fulfilled = promise
        val err = fulfilled.expect("fulfilled").expectErr("promise should error")
        run {
            val matchVal = Pair(err.error.isCanceled(), err.message)
            when {
                matchVal.first == true && matchVal.second != null -> Unit
                else -> {
                    val e = matchVal
                    error("expected Error::Cancel(_), found $e")
                }
            }
        }
    }

    @kotlin.test.Test
    public fun senderChecksForWantOnSend() {
        var (tx, rx) = channel<Custom, Unit>()
        // one is allowed to buffer, second is rejected
        tx.trySend(Custom(1)).expect("1 buffered")
        tx.trySend(Custom(2)).expectErr("2 not ready")
        check(PollOnce(rx).isSome()) { "rx once" }
        // Even though 1 has been popped, only 1 could be buffered for the
        // scope of the channel.
        tx.trySend(Custom(2)).expectErr("2 still not ready")
        check(PollOnce(rx).isNone()) { "rx empty" }
        tx.trySend(Custom(2)).expect("2 ready")
    }

    @kotlin.test.Test
    public fun unboundedSenderDoesntBoundOnWant() {
        val (tx, rx) = channel<Custom, Unit>()
        val tx1 = tx.unbound()
        tx1.trySend(Custom(1)).unwrap()
        tx1.trySend(Custom(2)).unwrap()
        tx1.trySend(Custom(3)).unwrap()
        drop(rx)
        tx1.trySend(Custom(4)).unwrapErr()
    }
}
