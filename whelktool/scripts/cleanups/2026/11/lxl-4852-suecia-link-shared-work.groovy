/**
 * Replace local works in pairs of (digital, physical) descriptions in the SAHF/SAHT/SAH bibliographies
 * with a shared linked work.
 *
 * Pairs are identified by the digital instance having reproductionOf -> the physical instance.
 * Both records must be in the selection.
 * Only pairs with identical local works (exact equality, except work @id) get a new linked work.
 * Pairs with differing works are logged in diff.tsv together with the differing properties.
 * Records in the selection that are neither a reproduction nor reproduced are logged in unpaired.tsv.
 * For pairs with identical works, all properties in the digital instance that have the same value
 * (DocumentComparator.isEqual) as in the physical instance are also removed, except those in
 * KEPT_DIGITAL_PROPERTIES.
 */

import whelk.JsonLd
import whelk.datatool.util.DocumentComparator

PrintWriter created = getReportWriter("created.tsv")
PrintWriter diffs = getReportWriter("diff.tsv")
PrintWriter unpaired = getReportWriter("unpaired.tsv")

created.println("work\tdigital\tphysical")
diffs.println("digital\tphysical\tdiffering work properties")
unpaired.println("id\tinstance type")

def KEPT_DIGITAL_PROPERTIES = ['hasTitle', 'instanceOf'] as Set

def BIBLIOGRAPHIES = ['SAHF', 'SAHT', 'SAH'].collect { "https://libris.kb.se/library/$it" }

String where = "collection = 'bib' AND deleted = false AND (" +
        BIBLIOGRAPHIES.collect { """data#>'{@graph,0,bibliography}' @> '[{"@id":"$it"}]'""" }.join(' OR ') +
        ")"

// Collect selection

class Desc {
    String shortId
    String recordIri
    String instanceType
    Map instance
    Map work
    List<String> reproductionOf
}

Map<String, Desc> byShortId = Collections.synchronizedMap([:])
Map<String, Desc> byThingIri = Collections.synchronizedMap([:])

def collectDesc = { bib ->
    Map instance = bib.graph[1]
    def desc = new Desc(
            shortId: bib.doc.shortId,
            recordIri: bib.doc.completeId,
            instanceType: instance['@type'],
            instance: instance,
            work: instance.instanceOf instanceof Map ? (Map) instance.instanceOf : null,
            reproductionOf: asList(instance.reproductionOf).findResults { it instanceof Map ? it['@id'] : null }
    )
    byShortId[desc.shortId] = desc
    byThingIri[(String) instance['@id']] = desc
}

selectBySqlWhere(where, collectDesc)

// Pair up and compare

static Map stripId(Map work) {
    work.findAll { k, v -> k != '@id' }
}

static List<String> differingProperties(Map a, Map b) {
    (a.keySet() + b.keySet()).unique().findAll { it != '@id' && a[it] != b[it] }.sort()
}

def comparator = new DocumentComparator()

static List<Map> workTitleFromInstance(Map instance) {
    JsonLd.asList(instance.hasTitle)
            .findAll { it instanceof Map && it['@type'] == 'Title' }
            .collect { Map t ->
                t.subMap(['@type', 'mainTitle', 'subtitle', 'titleRemainder', 'marc:nonfilingChars']) +
                        ['source': [['@id': instance['@id']]]]
            }
}

def redundantProperties = { Map digital, Map physical ->
    digital.keySet()
            .findAll { it !in KEPT_DIGITAL_PROPERTIES && physical.containsKey(it) }
            .findAll { comparator.isEqual([(it): digital[it]], [(it): physical[it]]) }
}

Map<String, List<String>> digitalIdToRedundantProperties = [:]

Map<Desc, List<Desc>> physicalToDigital = [:]

byShortId.values().each { Desc desc ->
    if (!desc.reproductionOf || desc.reproductionOf.size() > 1) {
        return
    }
    Desc digital = desc
    Desc physical = byThingIri[digital.reproductionOf.first()]
    if (!physical) {
        return
    }
    physicalToDigital.computeIfAbsent(physical) { [] }.add(digital)
}

List<Tuple2<Desc, Desc>> identicalPairs = []

physicalToDigital.each { Desc physical, List<Desc> digitals ->
    if (digitals.size() > 1) {
        return
    }
    Desc digital = digitals.first()
    if ([digital, physical].any { !it.work || JsonLd.isLink(it.work) }) {
        return
    }

    incrementStats('pairs', 'total')
    if (stripId(digital.work) == stripId(physical.work)) {
        incrementStats('pairs', 'identical works', digital.shortId)
        identicalPairs.add(new Tuple2(digital, physical))

        digitalIdToRedundantProperties[digital.shortId] = redundantProperties(digital.instance, physical.instance)
    } else {
        def props = differingProperties(digital.work, physical.work)
        diffs.println("${digital.shortId}\t${physical.shortId}\t${props.join(',')}")
        incrementStats('pairs', 'differing works', digital.shortId)
        props.each { incrementStats('differing properties', it, digital.shortId) }
    }
}

byShortId.values().each { Desc d ->
    if (!d.reproductionOf && !physicalToDigital.containsKey(d)) {
        unpaired.println("${d.shortId}\t${d.instanceType}")
        incrementStats('unpaired', d.instanceType, d.shortId)
    }
}

// Create shared works and link

List newWorks = []
Map<String, String> instanceIdToWorkIri = [:]

identicalPairs.each { Desc digital, Desc physical ->
    Map workData = digital.work
    workData['@id'] = 'TEMPID#it'
    workData['hasTitle'] = workTitleFromInstance(physical.instance)
    Map data = [
            '@graph': [
                    [
                            '@id'                : 'TEMPID',
                            '@type'              : 'Record',
                            'mainEntity'         : ['@id': 'TEMPID#it'],
                            'derivedFrom'        : [['@id': digital.recordIri], ['@id': physical.recordIri]],
                            'descriptionLanguage': ['@id': 'https://id.kb.se/language/swe']
                    ],
                    workData
            ]
    ]
    def workItem = create(data)
    newWorks.add(workItem)

    String workIri = workItem.doc.thingIdentifiers.first()
    [digital, physical].each { instanceIdToWorkIri[it.shortId] = workIri }
    created.println("${workItem.doc.shortId}\t${digital.shortId}\t${physical.shortId}")
}

selectFromIterable(newWorks) {
    it.scheduleSave()
}

selectByIds(instanceIdToWorkIri.keySet()) { bib ->
    Map instance = bib.graph[1]
    instance.instanceOf = ['@id': instanceIdToWorkIri[bib.doc.shortId]]
    digitalIdToRedundantProperties[bib.doc.shortId]?.each { prop ->
        instance.remove(prop)
        incrementStats('removed digital properties', prop, bib.doc.shortId)
    }
    bib.scheduleSave()
}