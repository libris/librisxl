/**
 * Replace local supplementTo with link
*  Based on ../../2026/08/lxl-4815-replace-supplementto-with-ispartof.groovy
 * See https://kbse.atlassian.net/browse/LXL-4815
 */

import java.util.concurrent.ConcurrentHashMap
import whelk.util.Unicode

import static whelk.JsonLd.asList

String where = """
    collection = 'bib' and deleted = false
    and jsonb_path_exists(data, '\$."@graph"[1].supplementTo[*].describedBy[*].controlNumber')
    and not jsonb_path_exists(data, '\$."@graph"[1].supplementTo[*]."marc:displayText" ? (@ == "channel record")')
"""

skipped = getReportWriter("skipped")
info = getReportWriter("info")
modified_flerband = getReportWriter("modified-flerband")
modified_huvudpost = getReportWriter("modified-huvudpost")
kept_technicalnote = getReportWriter("kept-technicalnote")
linkedVia = [
    Libris3ID: getReportWriter("linked-via-libris3id"),
    legacyId: getReportWriter("linked-via-legacyid"),
    ISBN: getReportWriter("linked-via-isbn-issn"),
    ISSN: getReportWriter("linked-via-isbn-issn"),
]
// Target looks like LibrisIII but doesn't exist: supplementTo removed (source has a TitlePart) ...
notfound_removed = getReportWriter("libris3-notfound-removed-supplementto")
// ... or moved, minus describedBy, to a local isPartOf (source has no TitlePart)
notfound_moved = getReportWriter("libris3-notfound-moved-to-ispartof")

def whelk = getWhelk()
Set processedTargets = ConcurrentHashMap.newKeySet()
Set processedTargetsToSkip = ConcurrentHashMap.newKeySet()

selectBySqlWhere(where) { doc ->
    def sourceThing = doc.graph[1]
    def _logSkip = { msg -> skipped.println("${doc.doc.getURI()}: ${msg}") }
    def _logInfo = { msg -> info.println("Source: ${doc.doc.getURI()} ${msg}") }

    def supplementTos = asList(sourceThing["supplementTo"])

    if (supplementTos.size() != 1) {
        _logSkip("more than one supplementTo")
        return
    }

    def supplementTo = supplementTos[0]

    if (supplementTo["describedBy"]?.size() != 1) {
        _logSkip("more than one describedBy: ${supplementTo.describedBy}")
        return
    }

    def describedBy = supplementTo["describedBy"][0]
    if (!(describedBy instanceof Map && describedBy.keySet().equals(["@type", "controlNumber"].toSet()))) {
        _logSkip("describedBy contains something other than [@type, controlNumber]: ${describedBy.keySet()}")
        return
    }

    String targetControlNumber
    if (describedBy["controlNumber"] instanceof String) {
        targetControlNumber = describedBy["controlNumber"]
    } else if (describedBy["controlNumber"] instanceof List) {
        targetControlNumber = describedBy["controlNumber"].find { it instanceof String && it.startsWith("99") }
    } else {
        _logSkip("controlNumber not a string nor a list: ${describedBy['controlNumber'].getClass()}")
        return
    }
    if (!targetControlNumber) {
        _logSkip("no valid controlNumber found")
        return
    }
    targetControlNumber = sanitize(targetControlNumber)
    if (targetControlNumber.length() < 4) {
        _logSkip("controlNumber suspiciously short: ${describedBy['controlNumber']}")
        return
    }

    Map found = findMainEntityIds(targetControlNumber)
    List properUris = found.ids
    // How the target was found: "Libris3ID", "legacyId", "ISBN" or "ISSN"
    String foundVia = found.via
    String alsoSearched = ""

    // Not found as LibrisIIINumber or legacy id: if the value looks like an ISBN/ISSN
    // (valid check digit), look for an instance with that ISBN/ISSN in identifiedBy.
    if (properUris.isEmpty()) {
        Map standardId = standardIdentifierVariants(targetControlNumber)
        if (standardId) {
            List<Map> candidates = findByStandardIdentifier(standardId.type, standardId.values)
            // Volumes often carry the ISBN of the whole set ("hela verket"), the same ISBN as
            // they refer to in supplementTo, so the source itself (and its siblings) can match
            def sourceThingIds = doc.doc.getThingIdentifiers() as Set
            candidates = candidates.findAll { !(it.id in sourceThingIds) }
            if (candidates.size() > 1) {
                // An ISBN/ISSN can be shared by several records; prefer the one(s) marked as Huvudpost
                def withNote = candidates.findAll { it.hasHuvudpostNote }
                if (withNote) {
                    candidates = withNote
                }
            }
            properUris = candidates.collect { it.id }
            if (properUris.size() == 1) {
                foundVia = standardId.type
                _logInfo("found target ${properUris[0]} via ${standardId.type} ${targetControlNumber} (searched for ${standardId.values})")
            } else if (properUris.size() > 1) {
                _logSkip("found more than one target via ${standardId.type} ${targetControlNumber} (searched for ${standardId.values}): ${properUris}")
                return
            } else {
                // Fall through to the "could not find target" logging below
                alsoSearched = " (also searched for ${standardId.type} ${standardId.values})"
            }
        }
    }

    String properUri
    if (properUris.size() == 0) {
        if (targetControlNumber.startsWith("99") && targetControlNumber.length() == 10 && !isOtherMainEntityId(targetControlNumber)) {
            // Target looks like a LibrisIII record that no longer exists
            if (supplementTo.containsKey("marc:displayText")) {
                _logSkip("could not find target ${targetControlNumber}, looks like LibrisIII, but has marc:displayText: ${supplementTo['marc:displayText']}${alsoSearched}")
                return
            }

            supplementTos.remove(supplementTo)

            if (hasTitlePart(sourceThing)) {
                // The part title already says what this is a part of; just drop the supplementTo
                notfound_removed.println("${doc.doc.getShortId()} ${targetControlNumber}")
            } else {
                // Keep what we know about the parent as a local isPartOf entity
                def localParent = new LinkedHashMap(supplementTo)
                localParent.remove("describedBy")
                if (localParent.keySet() - ["@type"]) {
                    def isPartOf = asList(sourceThing["isPartOf"])
                    if (!isPartOf.contains(localParent)) {
                        isPartOf << localParent
                    }
                    sourceThing["isPartOf"] = isPartOf
                    notfound_moved.println("${doc.doc.getShortId()} ${targetControlNumber}")
                } else {
                    _logInfo("supplementTo has nothing but describedBy; removing it without adding isPartOf")
                    notfound_removed.println("${doc.doc.getShortId()} ${targetControlNumber}")
                }
            }

            if (supplementTos.isEmpty()) {
                sourceThing.remove("supplementTo")
            } else {
                sourceThing["supplementTo"] = supplementTos
            }
            doc.scheduleSave()
        } else {
            _logSkip("could not find target ${targetControlNumber}${alsoSearched}")
        }
        return
    } else if (properUris.size() > 1) {
        _logSkip("found more than one target via ${foundVia} ${targetControlNumber}: ${properUris}")
        return
    } else {
        properUri = properUris[0]
    }

    def targetDoc = whelk.storage.loadDocumentByMainId(properUri)
    def targetRecord = targetDoc.data["@graph"][0]
    def targetThing = targetDoc.data["@graph"][1]

    // Sanity check
    if (doc.doc.getShortId() == targetDoc.getShortId()) {
        _logSkip("Source and target are equal! NOPEing out.")
        return
    }
    if (!hasHuvudpostNote(targetRecord)) {
        _logSkip("correct TechnicalNote not found in target ${targetDoc.getShortId()}")
        return
    }

    if (supplementTo.containsKey("marc:displayText")) {
        _logSkip("skipping due to marc:displayText: ${supplementTo['marc:displayText']}")
        // Once *all* supplementTos have been processed, *then* we remove TechnicalNote
        // from the targets. However, it can (maybe) happen that for a given target there's
        // one supplementTo with marc:displayText and one without. In that case, we'll have to
        // handle the one *with* marc:displayText at some later point, and until that happens
        // we don't want to remove TechnicalNote from the target.
        // So the following is to track what targets we should exclude from TechnicalNote removal.
        processedTargetsToSkip.add(targetDoc.getShortId())
        return
    }

    // Added to do a quick check; deemed unnecessary; might be useful later for less simple cases
/*
    def supplementToMainTitle = asList(getAtPath(supplementTo, ['hasTitle', 0, 'mainTitle'], [])).join(" ")
    if (supplementToMainTitle) {
        def targetMainTitle = asList(getAtPath(targetThing, ['hasTitle', 0, 'mainTitle'], [])).join(" ")
        def (isSameTitle, titleResult) = isSeeminglySameTitle(supplementToMainTitle, targetMainTitle, properUri)
        if (!isSameTitle) {
            _logSkip("title mismatch: source: ${titleResult.source}, target: ${titleResult.target}, words not in target: ${titleResult.notInTarget}. Target ${properUri}")
            _logSkip("title: ${supplementToMainTitle}\t\t${targetMainTitle}")
            return
        }
    } else {
        _logInfo("no title in supplementTo")
    }
*/
    processedTargets.add(targetDoc.getShortId())

    sourceThing.remove("supplementTo")
    def isPartOf = asList(sourceThing["isPartOf"])
    if (isPartOf.any { it['@id'] == properUri }) {
        _logInfo("target already linked in isPartOf, just removing supplementTo")
    } else {
        isPartOf << ["@id": properUri]
        sourceThing["isPartOf"] = isPartOf
    }

    modified_flerband.println(doc.doc.getShortId())
    linkedVia[foundVia].println("${doc.doc.getShortId()} ${targetDoc.getShortId()} ${foundVia} ${targetControlNumber}")
    doc.scheduleSave()
}

processedTargets.removeAll(processedTargetsToSkip)

// Re-scan: collect every control number still referenced from a supplementTo after phase 1
// (whatever the reason it was skipped, including records excluded by the where clause above).
// A target keeps its TechnicalNote if anything it can be looked up by (LibrisIIINumber,
// legacy id, ISBN/ISSN) is still referenced.
Set remainingControlNumbers = ConcurrentHashMap.newKeySet()
selectBySqlWhere("""
    collection = 'bib' and deleted = false
    and jsonb_path_exists(data, '\$."@graph"[1].supplementTo[*].describedBy[*].controlNumber')
""") { doc ->
    asList(doc.graph[1]["supplementTo"]).each { supplementTo ->
        if (!(supplementTo instanceof Map)) {
            return
        }
        asList(supplementTo["describedBy"]).each { describedBy ->
            if (!(describedBy instanceof Map)) {
                return
            }
            asList(describedBy["controlNumber"]).each { controlNumber ->
                if (controlNumber instanceof String) {
                    remainingControlNumbers.add(referenceKey(controlNumber))
                }
            }
        }
    }
}

selectByIds(processedTargets) { doc ->
    def record = doc.graph[0]

    def stillReferenced = targetReferenceKeys(record, doc.graph[1]).findAll { it in remainingControlNumbers }
    if (stillReferenced) {
        kept_technicalnote.println("${doc.doc.getShortId()}: still referenced from supplementTo via ${stillReferenced}")
        return
    }

    def technicalNotes = asList(record.technicalNote)

    technicalNotes.removeIf { isHuvudpostNote(it) }

    if (technicalNotes.isEmpty()) {
        record.remove("technicalNote")
    } else {
        record.technicalNote = technicalNotes
    }

    modified_huvudpost.println(doc.doc.getShortId())
    doc.scheduleSave()
}

// Returns [via: "Libris3ID" or "legacyId", ids: [...]], or [via: null, ids: []] if not found
Map findMainEntityIds(String ctrlNumber) {
    //String mainId = null
    //try {
    //    mainId = findCanonicalId("${baseUri.resolve(ctrlNumber)}#it")
    //} catch (IllegalArgumentException e) {
    //}
    //if (mainId) {
    //    return [mainId]
    //}
    //def legacyId = "http://libris.kb.se/resource/bib/${ctrlNumber}"
    //mainId = findCanonicalId(legacyId)
    //if (mainId) {
    //    return [mainId]
    //}

    def byLibris3Ids = []
    // IMPORTANT: This REQUIRES an index on '@graph[0]identifiedBy*.value'.
    // If that is removed, this slows to a GLACIAL crawl!
    ctrlNumber = ctrlNumber.replaceAll(/['"\\]/, '')
    selectBySqlWhere("""
    data #> '{@graph,0,identifiedBy}' @> '[{"@type": "LibrisIIINumber", "value": "${ctrlNumber}"}]'::jsonb and collection = 'bib'
    """, silent: true) {
        List mainEntityIDs = it.doc.getThingIdentifiers()
        if (mainEntityIDs.size() > 0)
            byLibris3Ids << mainEntityIDs[0]
    }
    if (byLibris3Ids.size() > 0) {
        return [via: "Libris3ID", ids: byLibris3Ids]
    }

    String mainId = null
    def legacyId = "http://libris.kb.se/resource/bib/${ctrlNumber}"
    mainId = findCanonicalId(legacyId)
    if (mainId) {
        return [via: "legacyId", ids: [mainId]]
    }

    return [via: null, ids: []]
}

// Returns [[id: <thing id>, hasHuvudpostNote: <boolean>], ...] for bib records having any of
// the given values as ISBN/ISSN in the instance's identifiedBy. Uses idx_lddb_thing_identifiers.
List<Map> findByStandardIdentifier(String type, List<String> values) {
    def conditions = values.collect { value ->
        // Values come from standardIdentifierVariants and only contain [0-9X-], so safe to interpolate
        """data #> '{@graph,1,identifiedBy}' @> '[{"@type": "${type}", "value": "${value}"}]'::jsonb"""
    }
    def result = []
    selectBySqlWhere("""
    collection = 'bib' and deleted = false and (${conditions.join(' or ')})
    """, silent: true) {
        List mainEntityIDs = it.doc.getThingIdentifiers()
        if (mainEntityIDs.size() > 0) {
            result << [id: mainEntityIDs[0], hasHuvudpostNote: hasHuvudpostNote(it.graph[0])]
        }
    }
    return result
}

// Does any hasTitle have a hasPart of type TitlePart?
static boolean hasTitlePart(Map thing) {
    return asList(thing.hasTitle).any { title ->
        title instanceof Map && asList(title.hasPart).any { it instanceof Map && it["@type"] == "TitlePart" }
    }
}

static boolean isHuvudpostNote(Object note) {
    return note instanceof Map &&
        note["@type"] == "TechnicalNote" &&
        "Huvudpost (flerbandsverk)" in [note["label"]].flatten()
}

static boolean hasHuvudpostNote(Map record) {
    return asList(record?.technicalNote).any { isHuvudpostNote(it) }
}

// Key used to compare control numbers in supplementTo with what a target can be looked up by
static String referenceKey(String value) {
    return normalizeControlNumber(value).replace('-', '').toUpperCase()
}

// Everything a target can be found by in the lookup above: LibrisIIINumber, legacy bib id,
// ISBN (both 10 and 13 forms) and ISSN.
static Set<String> targetReferenceKeys(Map record, Map thing) {
    Set<String> keys = [] as Set

    asList(record.identifiedBy)
        .findAll { it instanceof Map && it["@type"] == "LibrisIIINumber" }
        .collectMany { asList(it["value"]) }
        .findAll { it instanceof String }
        .each { keys << referenceKey(it) }

    (asList(record.sameAs) + asList(thing.sameAs)).each {
        def m = (it instanceof Map && it["@id"] instanceof String) ? (it["@id"] =~ /^https?:\/\/libris\.kb\.se\/(?:resource\/)?bib\/(\w+)$/) : null
        if (m) {
            keys << referenceKey(m.group(1))
        }
    }

    asList(thing.identifiedBy)
        .findAll { it instanceof Map && it["@type"] in ["ISBN", "ISSN"] }
        .collectMany { asList(it["value"]) }
        .findAll { it instanceof String && it.trim() }
        .each { String value ->
            // Values can carry qualifiers, e.g. "1234-5678 (HELA VERKET)"; only use the first token
            String key = referenceKey(value.trim().split(/\s+/)[0])
            keys << key
            if (isValidIsbn10(key)) {
                keys << isbn10To13(key)
            } else if (key.startsWith("978") && isValidIsbn13(key)) {
                keys << isbn13To10(key)
            }
        }

    return keys
}

// If value looks like an ISBN or ISSN (valid check digit), return [type: "ISBN"/"ISSN", values: [...]]
// with the forms to search for; otherwise null.
// Note that LibrisIII numbers (ten characters starting with 99) use the same check digit scheme
// as ISBN-10, so they also pass as ISBNs here. That's intentional: some of them really are ISBNs
// (e.g. 9985… is Estonia), and this is only used after the LibrisIII lookup has failed.
static Map standardIdentifierVariants(String value) {
    String key = referenceKey(value)
    if (isValidIsbn10(key)) {
        return [type: "ISBN", values: [key, isbn10To13(key)]]
    }
    if (isValidIsbn13(key)) {
        def values = [key]
        if (key.startsWith("978")) {
            values << isbn13To10(key)
        }
        return [type: "ISBN", values: values]
    }
    if (isValidIssn(key)) {
        // ISSN is normally stored hyphenated
        return [type: "ISSN", values: ["${key.substring(0, 4)}-${key.substring(4)}".toString(), key]]
    }
    return null
}

static boolean isValidIsbn10(String s) {
    if (!(s ==~ /\d{9}[\dX]/)) {
        return false
    }
    int sum = 0
    for (int i = 0; i < 10; i++) {
        int d = s[i] == 'X' ? 10 : (s[i] as int)
        sum += d * (10 - i)
    }
    return sum % 11 == 0
}

static boolean isValidIsbn13(String s) {
    if (!(s ==~ /97[89]\d{10}/)) {
        return false
    }
    int sum = 0
    for (int i = 0; i < 13; i++) {
        sum += (s[i] as int) * (i % 2 == 0 ? 1 : 3)
    }
    return sum % 10 == 0
}

static boolean isValidIssn(String s) {
    if (!(s ==~ /\d{7}[\dX]/)) {
        return false
    }
    int sum = 0
    for (int i = 0; i < 8; i++) {
        int d = s[i] == 'X' ? 10 : (s[i] as int)
        sum += d * (8 - i)
    }
    return sum % 11 == 0
}

static String isbn10To13(String isbn10) {
    String base = "978" + isbn10.substring(0, 9)
    int sum = 0
    for (int i = 0; i < 12; i++) {
        sum += (base[i] as int) * (i % 2 == 0 ? 1 : 3)
    }
    return base + ((10 - sum % 10) % 10)
}

static String isbn13To10(String isbn13) {
    String base = isbn13.substring(3, 12)
    int sum = 0
    for (int i = 0; i < 9; i++) {
        sum += (base[i] as int) * (10 - i)
    }
    int check = (11 - sum % 11) % 11
    return base + (check == 10 ? 'X' : check.toString())
}

boolean isOtherMainEntityId(String ctrlNumber) {
    String mainId = null
    try {
        mainId = findCanonicalId("${baseUri.resolve(ctrlNumber)}#it")
    } catch (IllegalArgumentException e) {
    }
    if (mainId) {
        return true
    }
    def legacyId = "http://libris.kb.se/resource/bib/${ctrlNumber}"
    mainId = findCanonicalId(legacyId)
    if (mainId) {
        return true
    }
    return false
}

static String sanitize(String value) {
    return value.replaceAll(/(?U)[\s\p{Cntrl}\p{Cf}]/, '')
}

// Same normalization as used for the lookup in phase 1 (sanitize + findMainEntityIds quote stripping)
static String normalizeControlNumber(String value) {
    return sanitize(value).replaceAll(/['"\\]/, '')
}

static List isSeeminglySameTitle(String sourceTitle, String targetTitle, String targetProperUri) {
    boolean isMatch = false

    Set sourceTitleWords = extractWords(sourceTitle) as Set
    Set targetTitleWords = extractWords(targetTitle) as Set
    List wordsToRemove = [
        "ljudupptagning",
        "red",
        "av",
        "redaktor",
        "och",
        "by",
        "de",
        "den",
        "dem",
        "ett",
        "edited",
        "redaktion",
        "1",
        "2",
        "utgiven",
        "i",
        "for",
        "redigerad",
        "vol",
        "huvudredaktor",
        "redaktionskommitte",
        "suecana",
        "elektronisk",
        "sammanstallare",
        "resurs",
        "tidskrift",
        "medlemstidning",
        "utgivare",
        "foreningen",
        "editor",
        "forfattare",
        "sammanstallning",
        "sammanstalld",
        "urval",
        "huvudred",
        "redaktorer",
        "sverges",
        "idellt",
        "titelflt",
        "saknas",
        "okober",
        "the",
        "of",
        "in",
        "a",
        "an",
        "and",
        "by",
        "der",
        "die",
        "das",
        "roman",
        "report",
        "rapport",
        "en",
        "le",
        "la",
        "les",
        "un",
        "une",
        "et",
        "und",
        "e",
        "y",
    ]
    sourceTitleWords.removeAll(wordsToRemove)
    targetTitleWords.removeAll(wordsToRemove)

    if (targetTitleWords.containsAll(sourceTitleWords) || sourceTitleWords.containsAll(targetTitleWords)) {
        isMatch = true
    }

    String info

    if (!isMatch) {
        def wordDiff = sourceTitleWords - targetTitleWords
        def threshold = Math.max(1, (int) Math.ceil(sourceTitleWords.size() * 0.3))
        def sourceTitleJoined = sourceTitleWords.join("").take(100)
        def targetTitleJoined = targetTitleWords.join("").take(100)

        if (wordDiff.size() < threshold) {
            isMatch = true
        } else if (Unicode.damerauLevenshteinDistance(sourceTitleJoined, targetTitleJoined) < 3 && sourceTitleJoined.length() > 9 && targetTitleJoined.length() > 9) {
            isMatch = true
        } else {
            info = "${sourceTitle}\nTarget: ${targetProperUri} ${targetTitle}\n${wordDiff.size()} source word(s) not anywhere in whole target record: ${wordDiff}\n\n"
        }
    }

    return [
        isMatch,
        [
            source: sourceTitleWords,
            target: targetTitleWords,
            //difference: (targetTitleWords + sourceTitleWords) - sourceTitleWords.intersect(targetTitleWords)
            notInTarget: sourceTitleWords - targetTitleWords,
            info: info,
        ]
    ]
}

static Set extractWords(String title) {
    return Unicode.removeAllDiacritics(title).replaceAll(/\//, " ").replaceAll("-", " ").replaceAll(/[^a-zA-Z0-9 ]/, "").toLowerCase().split('\\s+')
}
