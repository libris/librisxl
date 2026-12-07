/**
 * Replace local relatedTo entities in preparatory descriptions (förlagor) in the SAHF/SAHT/SAH bibliographies
 * with preparatoryFor links to the instance of the finished resource (target).
 *
 * A relatedTo entity marks a preparatory description if its marc:displayText contains the word "till" and
 * "förlaga" or "förarbete".
 * The target is the bib record matching relatedTo.describedBy.controlNumber (XL id or Voyager id).
 *
 * Preparatory descriptions are handled in pairs of physical and digital instances sharing the same linked work
 * (the one with reproductionOf is the digital). A pair refers to a target if either of them does, and only the
 * physical one gets preparatoryFor. Preparatory relatedTo entities whose target is found are removed from both.
 * Instances not in a pair are handled on their own.
 * A relatedTo entity in the target pointing back to any of the pair is removed.
 * relatedTo is removed when empty, in both preparatory and target records.
 * Several preparatory descriptions may point to the same target.
 *
 * All links are logged in linked.tsv.
 *
 * The ids of the selection are saved in selection-ids.txt in the report dir. If that file exists, it is used as
 * the selection instead of the SQL query, to make subsequent runs faster. Delete it to select from scratch.
 */

import whelk.JsonLd

// The word "till" and "förlaga" or "förarbete", case insensitive
def isPreparatory = { String displayText ->
    String text = displayText?.toLowerCase()
    text && text =~ /\btill\b/ && (text.contains('förlaga') || text.contains('förarbete'))
}

PrintWriter linked = getReportWriter("linked.tsv")
linked.println(["physical", "digital", "to", "to type", "referenced from", "referenced back to",
                "from marc:displayText", "to marc:displayText", "to remaining relatedTo controlNumbers"].join('\t'))

def BIBLIOGRAPHIES = ['SAHF', 'SAHT', 'SAH'].collect { "https://libris.kb.se/library/$it" }

String where = "collection = 'bib' AND deleted = false AND (" +
        BIBLIOGRAPHIES.collect { """data#>'{@graph,0,bibliography}' @> '[{"@id":"$it"}]'""" }.join(' OR ') +
        ")"

// Returns the value if single, otherwise null
def single = { Object value ->
    List values = asList(value)
    return values.size() == 1 ? values.first() : null
}

def displayTextsOf = { Object entry ->
    entry instanceof Map ? asList(entry['marc:displayText']).findAll { it instanceof String } : []
}

// The first marc:displayText that marks a preparatory description, if any
def preparatoryDisplayTextOf = { Object entry ->
    displayTextsOf(entry).find { isPreparatory(it) }
}

// Counts the marc:displayText strings of a relatedTo entity in the given statistics category
def countDisplayTexts = { String category, Object entry, String id ->
    (displayTextsOf(entry) ?: ['<none>']).each { incrementStats(category, it, id) }
}

def controlNumberOf = { Object entry ->
    def describedBy = entry instanceof Map ? single(entry.describedBy) : null
    describedBy instanceof Map ? single(describedBy.controlNumber) : null
}

class Desc {
    String shortId
    String controlNumber
    String type
    String workIri
    boolean isDigital
    // target controlNumber -> marc:displayText of the preparatory relatedTo entity
    Map<String, String> preparatoryDisplayTextByTarget
}

class PreparatoryUnit {
    Desc physical
    Desc digital

    List<Desc> members() {
        [physical, digital].findAll()
    }

    Set<String> targetControlNumbers() {
        members().collectMany { it.preparatoryDisplayTextByTarget.keySet() } as Set
    }
}

class Target {
    String shortId
    String thingIri
    String type
    Map<String, String> removedDisplayTextBySourceControlNumber = [:]
    List<String> remainingControlNumbers = []
}

// Pass 1: collect the selection and find preparatory descriptions

Map<String, Desc> descs = Collections.synchronizedMap([:])

def collectDesc = { bib ->
    String id = bib.doc.shortId
    Map instance = bib.graph[1]

    Map<String, String> preparatoryDisplayTextByTarget = [:]
    asList(instance.relatedTo).each { entry ->
        String displayText = preparatoryDisplayTextOf(entry)
        if (!displayText) {
            countDisplayTexts('not preparatory', entry, id)
            return
        }
        String controlNumber = controlNumberOf(entry)
        if (!controlNumber) {
            countDisplayTexts('preparatory without controlNumber', entry, id)
            return
        }
        preparatoryDisplayTextByTarget.putIfAbsent(controlNumber, displayText)
    }

    Map work = instance.instanceOf instanceof Map ? (Map) instance.instanceOf : null
    descs[id] = new Desc(
            shortId: id,
            controlNumber: single(bib.graph[0].controlNumber)?.toString(),
            type: instance['@type'],
            workIri: work && JsonLd.isLink(work) ? work['@id'] : null,
            isDigital: !asList(instance.reproductionOf).isEmpty(),
            preparatoryDisplayTextByTarget: preparatoryDisplayTextByTarget
    )
}

File selectionIdsFile = new File(reportsDir, 'selection-ids.txt')
if (selectionIdsFile.exists()) {
    selectByIds(selectionIdsFile.readLines().findAll(), collectDesc)
} else {
    PrintWriter selectionIds = getReportWriter(selectionIdsFile.name)
    selectBySqlWhere(where) { bib ->
        selectionIds.println(bib.doc.shortId)
        collectDesc(bib)
    }
}

// Pair physical and digital instances sharing the same work

List<PreparatoryUnit> units = []
Set<String> paired = [] as Set

descs.values().findAll { it.workIri }.groupBy { it.workIri }.each { workIri, List<Desc> group ->
    Desc digital = group.find { it.isDigital }
    Desc physical = group.find { !it.isDigital }
    if (group.size() != 2 || !digital || !physical) {
        return
    }
    paired.addAll([physical.shortId, digital.shortId])
    def unit = new PreparatoryUnit(physical: physical, digital: digital)
    if (unit.targetControlNumbers()) {
        units << unit
        incrementStats('units', 'pair', physical.shortId)
    }
}

descs.values().each { Desc d ->
    if (!(d.shortId in paired) && d.preparatoryDisplayTextByTarget) {
        units << new PreparatoryUnit(physical: d)
        incrementStats('units', 'single', d.shortId)
    }
}

// Pass 2: find targets and remove their relatedTo pointing back to any of the preparatory descriptions

Map<String, Set<String>> targetToSourceControlNumbers = [:]
units.each { u ->
    Set<String> memberControlNumbers = u.members()*.controlNumber.findAll() as Set
    u.targetControlNumbers().each { targetToSourceControlNumbers.computeIfAbsent(it) { [] as Set }.addAll(memberControlNumbers) }
}

Map<String, Target> targetsByControlNumber = Collections.synchronizedMap([:])

selectByIdsAndCollection(targetToSourceControlNumbers.keySet(), 'bib') { bib ->
    String targetControlNumber = single(bib.graph[0].controlNumber)?.toString()
    String key = [targetControlNumber, bib.doc.shortId].find { targetToSourceControlNumbers.containsKey(it) }
    if (!key) {
        return
    }
    Set<String> sourceControlNumbers = targetToSourceControlNumbers[key]
    Map instance = bib.graph[1]

    def target = new Target(shortId: bib.doc.shortId, thingIri: bib.doc.thingIdentifiers.first(), type: instance['@type'])
    targetsByControlNumber[key] = target

    List relatedTo = asList(instance.relatedTo)
    List kept = relatedTo.findAll { entry ->
        String controlNumber = controlNumberOf(entry)
        if (controlNumber in sourceControlNumbers) {
            target.removedDisplayTextBySourceControlNumber[controlNumber] = displayTextsOf(entry).join(' | ')
            countDisplayTexts('removed back references', entry, bib.doc.shortId)
            return false
        }
        if (controlNumber) {
            target.remainingControlNumbers << controlNumber
            countDisplayTexts('remaining on targets', entry, bib.doc.shortId)
        }
        return true
    }

    if (kept.size() < relatedTo.size()) {
        if (kept) {
            instance.relatedTo = kept
        } else {
            instance.remove('relatedTo')
        }
        bib.scheduleSave()
    }
}

// Log links per unit and target

units.each { PreparatoryUnit u ->
    Set<String> memberIds = u.members()*.shortId as Set
    u.targetControlNumbers().each { String controlNumber ->
        Target target = targetsByControlNumber[controlNumber]
        if (!target || target.shortId in memberIds) {
            return
        }
        List<Desc> referencing = u.members().findAll { it.preparatoryDisplayTextByTarget.containsKey(controlNumber) }
        List<Desc> referencedBack = u.members().findAll {
            it.controlNumber && target.removedDisplayTextBySourceControlNumber.containsKey(it.controlNumber)
        }
        linked.println([
                u.physical.shortId,
                u.digital?.shortId ?: '',
                target.shortId,
                target.type,
                referencing*.type.join(','),
                referencedBack*.type.join(','),
                referencing.collect { it.preparatoryDisplayTextByTarget[controlNumber] }.join(' | '),
                referencedBack.collect { target.removedDisplayTextBySourceControlNumber[it.controlNumber] }.join(' | '),
                target.remainingControlNumbers.join(',')
        ].join('\t'))
    }
}

// Pass 3: remove preparatory relatedTo with found targets, and link from the physical instance with preparatoryFor

Map<String, PreparatoryUnit> unitByMemberId = [:]
units.each { u -> u.members().each { unitByMemberId[it.shortId] = u } }

selectByIds(unitByMemberId.keySet()) { bib ->
    String id = bib.doc.shortId
    PreparatoryUnit unit = unitByMemberId[id]
    Set<String> memberIds = unit.members()*.shortId as Set
    Map instance = bib.graph[1]

    List relatedTo = asList(instance.relatedTo)
    List kept = relatedTo.findAll { entry ->
        String displayText = preparatoryDisplayTextOf(entry)
        if (!displayText) {
            return true
        }
        String controlNumber = controlNumberOf(entry)
        Target target = controlNumber ? targetsByControlNumber[controlNumber] : null
        if (!target) {
            // Without controlNumber it's already counted in pass 1
            if (controlNumber) {
                countDisplayTexts('target not found', entry, id)
            }
            return true
        }
        if (target.shortId in memberIds) {
            incrementStats('points to itself', displayText, id)
            return true
        }
        incrementStats('linked', displayText, id)
        return false
    }

    boolean modified = kept.size() < relatedTo.size()
    if (modified) {
        if (kept) {
            instance.relatedTo = kept
        } else {
            instance.remove('relatedTo')
        }
    }

    if (unit.physical.shortId == id) {
        List preparatoryFor = asList(instance.preparatoryFor)
        unit.targetControlNumbers().each { controlNumber ->
            Target target = targetsByControlNumber[controlNumber]
            Map link = target ? ['@id': target.thingIri] : null
            if (link && !(target.shortId in memberIds) && !(link in preparatoryFor)) {
                preparatoryFor << link
                modified = true
            }
        }
        if (preparatoryFor) {
            instance.preparatoryFor = preparatoryFor
        }
    }

    if (modified) {
        bib.scheduleSave()
    }
}
