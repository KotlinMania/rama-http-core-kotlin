package io.github.kotlinmania.h2support.h2support.src

import io.github.kotlinmania.ramacore.bytes.Bytes

public typealias WindowSize = Int

// This is our test Codec type
public typealias Codec<T> = Codec<T, Bytes>

// This is the frame type that is sent
public typealias SendFrame = Frame<Bytes>
