// port-lint: tests ext/h1_reason_phrase.rs
package io.github.kotlinmania.ramahttpcore.ext.h1reasonphrase

public val NEWLINE_PHRASE: List<UByte> = "hyp\ner".encodeToByteArray().map { it.toUByte() }

public val CR_PHRASE: List<UByte> = "hyp\rer".encodeToByteArray().map { it.toUByte() }

public class H1ReasonPhraseInlineTests {
    @kotlin.test.Test
    public fun basicValid() {
        val PHRASE: List<UByte> = "OK".encodeToByteArray().map { it.toUByte() }
        check(ReasonPhrase.fromStatic(PHRASE).asBytes() == PHRASE)
        check(ReasonPhrase.tryFrom(PHRASE).unwrap().asBytes() == PHRASE)
    }

    @kotlin.test.Test
    public fun emptyValid() {
        val PHRASE: List<UByte> = "".encodeToByteArray().map { it.toUByte() }
        check(ReasonPhrase.fromStatic(PHRASE).asBytes() == PHRASE)
        check(ReasonPhrase.tryFrom(PHRASE).unwrap().asBytes() == PHRASE)
    }

    @kotlin.test.Test
    public fun obsTextValid() {
        val PHRASE: List<UByte> = "hypér".encodeToByteArray().map { it.toUByte() }
        check(ReasonPhrase.fromStatic(PHRASE).asBytes() == PHRASE)
        check(ReasonPhrase.tryFrom(PHRASE).unwrap().asBytes() == PHRASE)
    }

    @kotlin.test.Test
    public fun newlineInvalidPanic() {
        kotlin.test.assertFails(block = fun() {
            ReasonPhrase.fromStatic(NEWLINE_PHRASE)
        })
    }

    @kotlin.test.Test
    public fun newlineInvalidErr() {
        check(ReasonPhrase.tryFrom(NEWLINE_PHRASE).isErr())
    }

    @kotlin.test.Test
    public fun crInvalidPanic() {
        kotlin.test.assertFails(block = fun() {
            ReasonPhrase.fromStatic(CR_PHRASE)
        })
    }

    @kotlin.test.Test
    public fun crInvalidErr() {
        check(ReasonPhrase.tryFrom(CR_PHRASE).isErr())
    }
}
