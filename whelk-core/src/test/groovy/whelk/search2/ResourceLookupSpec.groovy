package whelk.search2

import whelk.Document
import spock.lang.Specification

class ResourceLookupSpec extends Specification {
    def "toPrefixed picks the longest matching namespace"() {
        expect:
        ResourceLookup.toPrefixed(iri) == prefixed

        where:
        iri                                                  | prefixed
        "https://libris.kb.se/library/org/UUB"               | "sigel:org/UUB"
        "https://libris.kb.se/library/S"                     | "sigel:S"
        Document.getBASE_URI().resolve("fnrblrghr12345").toString() | "libris:fnrblrghr12345"
        "https://id.kb.se/term/saogf/Datorspel"              | "saogf:Datorspel"
        "https://id.kb.se/term/sao/Katter"                   | "sao:Katter"
        "https://example.org/x"                              | "https://example.org/x"
    }

    def "toPrefixed is inverse of expandPrefixed"() {
        expect:
        ResourceLookup.expandPrefixed(ResourceLookup.toPrefixed(iri)) == iri

        where:
        iri << ["https://libris.kb.se/library/org/UUB", "https://id.kb.se/term/saogf/Datorspel"]
    }
}
