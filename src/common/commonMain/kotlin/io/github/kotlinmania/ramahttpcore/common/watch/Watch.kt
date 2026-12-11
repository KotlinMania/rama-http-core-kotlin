// port-lint: source common/watch.rs
package io.github.kotlinmania.ramahttpcore.common.watch

import io.github.kotlinmania.atomicwaker.AtomicWaker
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicUsize
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.core.sync.atomic.swap
import io.github.kotlinmania.rustlang.core.task.wake.Context

// An SPSC broadcast channel.
//
// - The value can only be a `Int`.
// - The consumer is only notified if the value is different.
// - The value `0` is reserved for closed.

public typealias Value = Int

public val CLOSED: Int = 0

public fun channel(initial: Value): Pair<Sender, Receiver> {
    check(initial != CLOSED) { "watch::channel initial state of 0 is reserved" }
    val shared = Shared(value = AtomicUsize.new(initial), waker = AtomicWaker.new())
    return Pair(Sender(shared = shared.clone()), Receiver(shared = shared))
}

public open class Sender(
    public var shared: Shared,
) : AutoCloseable {
    override fun close() {
        this.drop()
    }

    public open fun send(value: Value) {
        if (this.shared.value.swap(value, Ordering.SeqCst) != value) {
            this.shared.waker.wake()
        }
    }

    public open fun drop() {
        this.send(CLOSED)
    }

    public companion object
}

public open class Receiver(
    public var shared: Shared,
) {
    public open fun load(cx: Context): Value {
        this.shared.waker.register(cx.waker())
        return this.shared.value.load(Ordering.SeqCst)
    }

    public open fun peek(): Value = this.shared.value.load(Ordering.Relaxed)

    public companion object
}

public open class Shared(
    public var value: AtomicUsize,
    public var waker: AtomicWaker,
) {
    public companion object
}
