package io.github.kotlinmania.ramahttpcore.h2.proto.streams

import io.github.kotlinmania.rustlang.core.fmt.builders.DebugStruct

public fun DebugStruct.h2FieldIf(name: String, value: Boolean): DebugStruct =
    if (value) {
        this.field(name, value)
    } else {}

public fun <T> DebugStruct.h2FieldIfThen(name: String, cond: Boolean, value: T): DebugStruct =
    if (cond) {
        this.field(name, value)
    } else {}

public fun <T> DebugStruct.h2FieldSome(name: String, value: T?): DebugStruct =
    if (value != null) {
        this.field(name, value)
    } else {}
