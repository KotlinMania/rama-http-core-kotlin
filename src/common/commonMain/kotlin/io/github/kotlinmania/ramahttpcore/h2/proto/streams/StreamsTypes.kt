package io.github.kotlinmania.ramahttpcore.h2.proto.streams

public interface DebugStructExt<SelfType> {
    public fun h2FieldIf(name: String, value: Boolean): SelfType

    public fun <T> h2FieldIfThen(name: String, cond: Boolean, value: T): SelfType

    public fun <T> h2FieldSome(name: String, value: T?): SelfType
}
