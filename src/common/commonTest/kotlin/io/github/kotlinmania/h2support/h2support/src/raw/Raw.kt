// port-lint: tests raw.rs
package io.github.kotlinmania.h2support.h2support.src.raw

import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec

public interface Chunk {
    public fun push(dst: Vec<UByte, Global>)
}

public fun UByte.push(dst: Vec<UByte, Global>) {
    dst.push(this)
}

public fun List<UByte>.push(dst: Vec<UByte, Global>) {
    dst.extend(this)
}

public fun String.push(dst: Vec<UByte, Global>) {
    dst.extend(this.encodeToByteArray().map { it.toUByte() })
}

public fun Vec<UByte, Global>.push(dst: Vec<UByte, Global>) {
    dst.extend(ArrayDeque(this.asSlice()))
}

private const val RAW_CODEC_TEMPLATE: String = "{ val var b = prelude.mockIo.Builder.new(); \$({ val var chunk = vec[]; \$(raw.Chunk.push(\$chunk, chunk);) + b.\$fn(chunk[..]); }) * Codec.new(b.build()) }"

public fun rawCodec(fn: String = "", chunk: String = ""): String =
    arrayOf("\$fn" to fn, "\$chunk" to chunk).fold(RAW_CODEC_TEMPLATE) { acc0, (k0, v0) -> acc0.replace(k0, v0) }
