// port-lint: source h2/proto/streams/buffer.rs
package io.github.kotlinmania.ramahttpcore.h2.proto.streams.buffer

import io.github.kotlinmania.rustlang.core.mem.FieldSpec
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.slab.Slab

/**
 * Buffers frames for multiple streams.
 */
public open class Buffer<T> internal constructor(
    slabCtorArg: Slab<Slot<T>>,
) {
    public var slab: Slab<Slot<T>> = slabCtorArg
        internal set

    override fun toString(): String = "Buffer(slab=$slab)"

    public open fun isEmpty(): Boolean = this.slab.isEmpty()

    public companion object {
        public operator fun <T> invoke(
            slab: Slab<Slot<T>>,
        ): Buffer<T> = Buffer<T>(
            slabCtorArg = slab,
        )

        public fun <T> new(): Buffer<T> = Buffer(slab = Slab.new())
    }
}

/**
 * A sequence of frames in a `Buffer`
 */
public open class Deque(
    public var indices: Indices?,
) {
    override fun toString(): String = "Deque(indices=$indices)"

    public open fun isEmpty(): Boolean = this.indices == null

    public open fun <T> pushBack(buf: Buffer<T>, value: T) {
        val key = buf.slab.insert(Slot(value = value, next = null))
        when (val matchVal = this.indices) {
            null -> {
                this.indices = Indices(head = key, tail = key)
            }
            else -> {
                var idxs = matchVal
                buf.slab[idxs.tail].next = key
                idxs.tail = key
            }
        }
    }

    public open fun <T> pushFront(buf: Buffer<T>, value: T) {
        val key = buf.slab.insert(Slot(value = value, next = null))
        when (val matchVal = this.indices) {
            null -> {
                this.indices = Indices(head = key, tail = key)
            }
            else -> {
                var idxs = matchVal
                buf.slab[key].next = idxs.head
                idxs.head = key
            }
        }
    }

    public open fun <T> popFront(buf: Buffer<T>): T? =
        when (val matchVal = this.indices) {
            null -> null
            else -> {
                var idxs = matchVal
                var slot = buf.slab.remove(idxs.head)
                if (idxs.head == idxs.tail) {
                    check(slot.next == null)
                    this.indices = null
                } else when (val matchVal1 = slot.next.also { slot.next = null }) {
                    null -> {
                        warn("h2 proto: streams: buffer: Deque::pop_front: unexpected slot with no next ptr where one was expected: report bug to rama")
                        this.indices = null
                    }
                    else -> {
                        val ptr = matchVal1
                        idxs.head = ptr
                        this.indices = idxs
                    }
                }
                slot.value
            }
        }

    public companion object {
        public fun new(): Deque = Deque(indices = null)
    }
}

/**
 * Tracks the head & tail for a sequence of frames in a `Buffer`.
 */
public open class Indices(
    public var head: Int,
    public var tail: Int,
) {
    public open fun clone(): Indices = Indices(head, tail)

    override fun toString(): String = "Indices(head=$head, tail=$tail)"

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<Indices> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "Indices",
                    fields = listOf(
                        FieldSpec("head", 4L, 4L),
                        FieldSpec("tail", 4L, 4L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    Indices(
                        (PrimitiveLayouts.USIZE32).readNative(addr),
                        (PrimitiveLayouts.USIZE32).readNative(addr + 4L),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.USIZE32).writeNative(addr, value.head)
                    (PrimitiveLayouts.USIZE32).writeNative(addr + 4L, value.tail)
                },
            )

        public fun typeLayout(): StructTypeLayout<Indices> = TYPE_LAYOUT

        public fun default(): Indices = Indices(0, 0)
    }
}

public open class Slot<T>(
    public var value: T,
    public var next: Int?,
) {
    override fun toString(): String = "Slot(value=$value, next=$next)"

    public companion object
}
