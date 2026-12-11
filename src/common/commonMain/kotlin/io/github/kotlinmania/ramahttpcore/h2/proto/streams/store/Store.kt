// port-lint: source h2/proto/streams/store.rs
package io.github.kotlinmania.ramahttpcore.h2.proto.streams.store

import io.github.kotlinmania.indexmap.IndexMap
import io.github.kotlinmania.ramacore.telemetry.tracing
import io.github.kotlinmania.ramacore.telemetry.tracing.trace
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.stream.Stream
import io.github.kotlinmania.rustlang.core.convert.Infallible
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.mem.FieldSpec
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.slab.Slab

/**
 * Storage for streams
 */
public open class Store internal constructor(
    slabCtorArg: Slab<Stream>,
    idsCtorArg: IndexMap<StreamId, SlabIndex>,
) : Resolve {
    public var slab: Slab<Stream> = slabCtorArg
        internal set

    public var ids: IndexMap<StreamId, SlabIndex> = idsCtorArg
        internal set

    override fun toString(): String = "Store(slab=$slab, ids=$ids)"

    // ===== impl Store =====
    public open fun findMut(id: StreamId): Ptr? {
        val index =
            when (val matchVal = this.ids.get(id)) {
                null -> {
                    return null
                }
                else -> {
                    val key = matchVal
                    key
                }
            }
        return Ptr(key = Key(index = index, streamId = id), store = this)
    }

    public open fun insert(id: StreamId, value: Stream): Ptr {
        val index = SlabIndex(this.slab.insert(value).toUInt())
        val prev = this.ids.insert(id, index)
        check(prev == null)
        return Ptr(key = Key(index = index, streamId = id), store = this)
    }

    public open fun findEntry(id: StreamId): Entry =
        when (val matchVal = this.ids.entry(id)) {
            is io.github.kotlinmania.indexmap.map.Entry.Occupied -> {
                val (e) = matchVal
                Entry.Occupied(OccupiedEntry(ids = e))
            }
            is io.github.kotlinmania.indexmap.map.Entry.Vacant -> {
                val (e1) = matchVal
                Entry.Vacant(VacantEntry(ids = e1, slab = this.slab))
            }
        }

    public open fun forEach(f: (Ptr) -> Unit) {
        run {
            val matchVal = this.tryForEach({ ptr ->
            f(ptr)
            Result.Ok<Any?, Infallible>(Unit)
        })
            when (matchVal) { is Result.Ok<*, *> -> {
                Unit
            }; is Result.Err<*, *> -> {
                val infallible = matchVal.errValue()
                error("unreachable")
            } }
        }
    }

    public open fun <E> tryForEach(f: (Ptr) -> Result<Unit, E>): Result<Unit, E> {
        var len = this.ids.len()
        var i = 0
        while (i < len) {
            // Get the key by index, this makes the borrow checker happy
            val (streamId, index) = run {
                val entry = (this.ids.getIndex(i) ?: error("stream store index to be valid due to OG source and calc below"))
                Pair(entry.first, entry.second)
            }
            when (val tryResult = f(Ptr(key = Key(index = index, streamId = streamId), store = this))) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err<Unit, E>(tryResult.errValue())
            }
            // Note: This logic probably could be better...
            val newLen = this.ids.len()
            if (newLen < len) {
                check(newLen == len - 1)
                len -= 1
            } else {
                i += 1
            }
        }
        return Result.Ok<Unit, E>(Unit)
    }

    public override fun resolve(key: Key): Ptr = Ptr(key = key, store = this)

    public open fun index(key: Key): Stream = (this.slab.get(key.index.value.toInt()).filter({ s -> s.id == key.streamId }) ?: error("dangling store key for stream_id=${key.streamId}"))

    public open fun indexMut(key: Key): Stream = (this.slab.getMut(key.index.value.toInt()).filter({ s -> s.id == key.streamId }) ?: error("dangling store key for stream_id=${key.streamId}"))

    public open operator fun get(index: Key): Stream = this.index(index)

    public companion object {
        public operator fun invoke(
            slab: Slab<Stream>,
            ids: IndexMap<StreamId, SlabIndex>,
        ): Store = Store(
            slabCtorArg = slab,
            idsCtorArg = ids,
        )

        public fun new(): Store = Store(slab = Slab.new(), ids = IndexMap.new())
    }
}

/**
 * "Pointer" to an entry in the store
 */
public open class Ptr(
    internal var key: Key,
    public var store: Store,
) : Resolve {
    // ===== impl Ptr =====

    /**
     * Returns the Key associated with the stream
     */
    public open fun key(): Key = this.key

    public open fun storeMut(): Store = this.store

    /**
     * Remove the stream from the store
     */
    public open fun remove(): StreamId {
        // The stream must have been unlinked before this point
        check(!this.store.ids.containsKey(this.key.streamId))
        // Remove the stream state
        val stream = this.store.slab.remove(this.key.index.value.toInt())
        check(stream.id == this.key.streamId)
        return stream.id
    }

    /**
     * Remove the StreamId -> stream state association.
     *
     * This will effectively remove the stream as far as the H2 protocol is
     * concerned.
     */
    public open fun unlink() {
        val id = this.key.streamId
        this.store.ids.swapRemove(id)
    }

    public override fun resolve(key: Key): Ptr = Ptr(key = key, store = this.store)

    public open fun deref(): Stream = this.store[this.key]

    public open fun derefMut(): Stream = this.store[this.key]

    public open fun fmt(fmt: StringBuilder): Result<Unit, Error> = this.deref().fmt(fmt)

    public companion object
}

/**
 * References an entry in the store.
 */
public open class Key(
    public var index: SlabIndex,
    /**
     * Keep the stream ID in the key as an ABA guard, since slab indices
     * could be re-used with a new stream.
     */
    public var streamId: StreamId,
) {
    public open fun clone(): Key = Key(index, streamId)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is Key) return false
        if (this.index != other.index) return false
        if (this.streamId != other.streamId) return false
        return true
    }

    override fun hashCode(): Int {
        var result = this.index.hashCode()
        result = 31 * result + this.streamId.hashCode()
        return result
    }

    override fun toString(): String = "Key(index=$index, streamId=$streamId)"

    public companion object
}

// We can never have more than `StreamId.MAX` streams in the store,
// so we can save a smaller index (u32 vs Int).
public open class SlabIndex(
    public var value: UInt,
) {
    public var field0: UInt
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): SlabIndex = SlabIndex(value)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is SlabIndex) return false
        if (this.value != other.value) return false
        return true
    }

    override fun hashCode(): Int = this.value.hashCode()

    override fun toString(): String = "SlabIndex(value=$value)"

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<SlabIndex> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "SlabIndex",
                    fields = listOf(
                        FieldSpec("value", 4L, 4L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    SlabIndex(
                        (PrimitiveLayouts.U32).readNative(addr),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.U32).writeNative(addr, value.value)
                },
            )

        public fun typeLayout(): StructTypeLayout<SlabIndex> = TYPE_LAYOUT
    }
}

public open class Queue<N>(
    public var indices: Indices?,
    public var p: PhantomData<N>,
) {
    public open fun fmt(f: StringBuilder): Result<Unit, Error> =
        run {
            debugStructNew(f, "Queue").field("indices", this.indices).finish()
            Result.Ok<Unit, Error>(Unit)
        }

    public companion object {
        // ===== impl Queue =====
        public fun <N> new(): Queue<N> where N : Next = Queue<N>(indices = null, p = PhantomData())
    }
}

public interface Next {
    public fun next(stream: Stream): Key?

    public fun setNext(stream: Stream, key: Key?)

    public fun takeNext(stream: Stream): Key?

    public fun isQueued(stream: Stream): Boolean

    public fun setQueued(stream: Stream, value: Boolean)
}

/**
 * A linked list
 */
public open class Indices(
    public var head: Key,
    public var tail: Key,
) {
    public open fun clone(): Indices = Indices(head, tail)

    override fun toString(): String = "Indices(head=$head, tail=$tail)"

    public companion object
}

public sealed class Entry {
    public data class Occupied(
        public var value: OccupiedEntry,
    ) : Entry()
    public data class Vacant(
        public var value: VacantEntry,
    ) : Entry()
}

public open class OccupiedEntry internal constructor(
    idsCtorArg: io.github.kotlinmania.indexmap.map.OccupiedEntry<StreamId, SlabIndex>,
) {
    public var ids: io.github.kotlinmania.indexmap.map.OccupiedEntry<StreamId, SlabIndex> = idsCtorArg
        internal set

    // ===== impl OccupiedEntry =====
    public open fun key(): Key {
        val streamId = this.ids.key()
        val index = this.ids.get()
        return Key(index = index, streamId = streamId)
    }

    public companion object {
        public operator fun invoke(
            ids: io.github.kotlinmania.indexmap.map.OccupiedEntry<StreamId, SlabIndex>,
        ): OccupiedEntry = OccupiedEntry(
            idsCtorArg = ids,
        )
    }
}

public open class VacantEntry internal constructor(
    idsCtorArg: io.github.kotlinmania.indexmap.map.VacantEntry<StreamId, SlabIndex>,
    slabCtorArg: Slab<Stream>,
) {
    public var ids: io.github.kotlinmania.indexmap.map.VacantEntry<StreamId, SlabIndex> = idsCtorArg
        internal set

    public var slab: Slab<Stream> = slabCtorArg
        internal set

    // ===== impl VacantEntry =====
    public open fun insert(value: Stream): Key {
        // Insert the value in the slab
        val streamId = value.id
        val index = SlabIndex(this.slab.insert(value).toUInt())
        // Insert the handle in the ID map
        this.ids.insert(index)
        return Key(index = index, streamId = streamId)
    }

    public companion object {
        public operator fun invoke(
            ids: io.github.kotlinmania.indexmap.map.VacantEntry<StreamId, SlabIndex>,
            slab: Slab<Stream>,
        ): VacantEntry = VacantEntry(
            idsCtorArg = ids,
            slabCtorArg = slab,
        )
    }
}

public interface Resolve {
    public fun resolve(key: Key): Ptr
}

public fun <N> Queue<N>.take(): Queue<N> where N : Next = Queue<N>(indices = this.indices.also { this.indices = null }, p = PhantomData())

/**
 * Queue the stream.
 *
 * If the stream is already contained by the list, return `false`.
 */
public fun <N> Queue<N>.push(stream: Ptr, isQueuedNFn: (Stream) -> Boolean, nextNFn: (Stream) -> Key?, setNextNFn: (Stream, Key?) -> Unit, setQueuedNFn: (Stream, Boolean) -> Unit): Boolean where N : Next {
    trace("Queue::push_back")
    if (isQueuedNFn(stream.deref())) {
        trace(" -> already queued")
        return false
    }
    setQueuedNFn(stream.deref(), true)
    // The next pointer shouldn't be set
    check(nextNFn(stream.deref()) == null)
    // Queue the stream
    when (val matchVal = this.indices) {
        null -> {
            trace(" -> first entry")
            this.indices = Indices(head = stream.key(), tail = stream.key())
        }
        else -> {
            val idxs = matchVal
            trace(" -> existing entries")
            // Update the current tail node to point to `stream`
            val key = stream.key()
            setNextNFn(stream.resolve(idxs.tail).deref(), key)
            // Update the tail pointer
            idxs.tail = stream.key()
        }
    }
    return true
}

/**
 * Queue the stream
 *
 * If the stream is already contained by the list, return `false`.
 */
public fun <N> Queue<N>.pushFront(stream: Ptr, isQueuedNFn: (Stream) -> Boolean, nextNFn: (Stream) -> Key?, setNextNFn: (Stream, Key?) -> Unit, setQueuedNFn: (Stream, Boolean) -> Unit): Boolean where N : Next {
    trace("Queue::push_front")
    if (isQueuedNFn(stream.deref())) {
        trace(" -> already queued")
        return false
    }
    setQueuedNFn(stream.deref(), true)
    // The next pointer shouldn't be set
    check(nextNFn(stream.deref()) == null)
    // Queue the stream
    when (val matchVal = this.indices) {
        null -> {
            trace(" -> first entry")
            this.indices = Indices(head = stream.key(), tail = stream.key())
        }
        else -> {
            val idxs = matchVal
            trace(" -> existing entries")
            // Update the provided stream to point to the head node
            val headKey = stream.resolve(idxs.head).key()
            setNextNFn(stream.deref(), headKey)
            // Update the head pointer
            idxs.head = stream.key()
        }
    }
    return true
}

public fun <N, R> Queue<N>.pop(store: R, isQueuedNFn: (Stream) -> Boolean, nextNFn: (Stream) -> Key?, setQueuedNFn: (Stream, Boolean) -> Unit, takeNextNFn: (Stream) -> Key?): Ptr? where N : Next, R : Resolve {
    when (val matchVal = this.indices) {
        null -> {}
        else -> {
            val idxs = matchVal
            val stream = store.resolve(idxs.head)
            if (idxs.head == idxs.tail) {
                check(nextNFn(stream.deref()) == null)
                this.indices = null
            } else when (val matchVal1 = takeNextNFn(stream.deref())) {
                null -> {
                    warn("h2 streams Queue: head Ptr expected for resolved steam in store, but none found; report bug in rama")
                    this.indices = null
                }
                else -> {
                    val ptr = matchVal1
                    idxs.head = ptr
                    this.indices = idxs
                }
            }
            check(isQueuedNFn(stream.deref()))
            setQueuedNFn(stream.deref(), false)
            return stream
        }
    }
    return null
}

public fun <N> Queue<N>.isEmpty(): Boolean where N : Next = this.indices == null

public fun <N, R> Queue<N>.popIf(store: R, f: (Stream) -> Boolean, isQueuedNFn: (Stream) -> Boolean, nextNFn: (Stream) -> Key?, setQueuedNFn: (Stream, Boolean) -> Unit, takeNextNFn: (Stream) -> Key?): Ptr? where N : Next, R : Resolve {
    when (val matchVal = this.indices) {
        null -> {}
        else -> {
            val idxs = matchVal
            val shouldPop = f(store.resolve(idxs.head).deref())
            if (shouldPop) {
                return this.pop(store, isQueuedNFn, nextNFn, setQueuedNFn, takeNextNFn)
            }
        }
    }
    return null
}
