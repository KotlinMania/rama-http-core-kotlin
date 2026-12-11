// port-lint: source common/date.rs
@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.ramahttpcore.common.date

import io.github.kotlinmania.httpdate.HttpDate
import io.github.kotlinmania.ramahttpcore.error.Error
import io.github.kotlinmania.ramahttptypes.HeaderValue
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.cell.RefCell
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.rustlang.std.time.SystemTime
import io.github.kotlinmania.rustlang.std.time.UNIX_EPOCH

// "Sun, 06 Nov 1994 08:49:37 GMT".len()
public val DATE_VALUE_LENGTH: Int = 29

public fun extend(dst: Vec<UByte, Global>) {
    CACHED.let({ cache ->
        dst.extendFromSlice(cache.borrow().value.buffer())
    })
}

public fun update() {
    CACHED.let({ cache ->
        cache.borrowMut().value.check()
    })
}

public fun updateAndHeaderValue(): HeaderValue =
    CACHED.let({ cache ->
        var cache1 = cache.borrowMut()
        cache1.value.check()
        (cache1).value.headerValue.clone()
    })

public open class CachedDate(
    public var bytes: UByteArray,
    public var pos: Int,
    public var headerValue: HeaderValue,
    public var nextUpdate: SystemTime,
) : Appendable {
    public override fun append(value: CharSequence?): Appendable { this.writeStr(value?.toString() ?: "null"); return this }

    public override fun append(value: CharSequence?, startIndex: Int, endIndex: Int): Appendable { this.writeStr((value ?: "null").subSequence(startIndex, endIndex).toString()); return this }

    public override fun append(value: Char): Appendable { this.writeStr(value.toString()); return this }

    public open fun writeFmt(s: String) { this.writeStr(s) }

    public open fun buffer(): List<UByte> = this.bytes.asList()

    public open fun check() {
        val now = SystemTime.now()
        if (now > this.nextUpdate) {
            this.update(now)
        }
    }

    public open fun update(now: SystemTime) {
        val nanos = now.durationSince(UNIX_EPOCH).unwrapOrDefault(defaultTFn = { Duration.default() }).subsecNanos()
        this.render(now)
        this.nextUpdate = now + Duration.new(1uL, 0u) - Duration.fromNanos(nanos.toULong())
    }

    public open fun render(now: SystemTime) {
        this.pos = 0
        this.append("${HttpDate.from(now)}")
        check(this.pos == DATE_VALUE_LENGTH)
        this.renderHttp2()
    }

    public open fun renderHttp2() {
        this.headerValue = HeaderValue.fromBytes(this.buffer()).expect("Date format should be valid HeaderValue")
    }

    public open fun writeStr(s: String): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> {
        val len = s.length
        run { val dstTmp0 = this.bytes; val srcTmp0 = (s.encodeToByteArray().map { it.toUByte() }); for (idxTmp0 in srcTmp0.indices) dstTmp0[(this.pos) + idxTmp0] = srcTmp0[idxTmp0] }
        this.pos += len
        return Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
    }

    public companion object {
        public fun new(): CachedDate {
            val cache = CachedDate(bytes = UByteArray(DATE_VALUE_LENGTH) { 0u.toUByte() }, pos = 0, headerValue = HeaderValue.fromStatic(""), nextUpdate = SystemTime.now())
            cache.update(cache.nextUpdate)
            return cache
        }
    }
}

public val CACHED: RefCell<CachedDate> = RefCell.new(CachedDate.new())
