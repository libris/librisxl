/**
 * Replace local relatedTo entities in preparatory descriptions (förlagor) in the SAHF/SAHT/SAH bibliographies
 * with preparatoryFor links from the work of the preparatory description to the work of the finished resource (target).
 *
 * A relatedTo entity marks a preparatory description if its marc:displayText contains the word "till".
 * The target is the bib record matching relatedTo.describedBy.controlNumber.
 * Only targets with a linked work are handled, others are left as they are.
 *
 * Preparatory descriptions are handled in pairs of physical and digital instances sharing the same linked work.
 * A pair refers to a target if either of them does.
 * Instances not in a pair are handled on their own. Their work gets preparatoryFor as well, also when it is a local work.
 * Preparatory relatedTo entities whose target is handled are removed, and so are relatedTo entities in the target
 * pointing back to the preparatory descriptions. relatedTo is removed when empty.
 * Several preparatory descriptions may point to the same target.
 * A target may also point to a preparatory description in the selection without any relatedTo in the opposite
 * direction, if its marc:displayText contains "förlaga" or "förarbete". It is then handled the same way.
 *
 * The marc:displayText of the removed relatedTo entities is trimmed and moved to hasNote in the work of the
 * preparatory description, unless the content is already expressed by preparatoryFor plus the categories of the
 * physical preparatory description (see DISPLAY_TEXT_WORDS).
 *
 * All links are logged in linked.tsv. Preparatory relatedTo entities whose target has a local work are logged in
 * target-work-not-linked.tsv.
 */

import whelk.JsonLd

// The word "till", case insensitive
def isPreparatory = { String displayText ->
    displayText && displayText.toLowerCase() =~ /\btill\b/
}

PrintWriter targetWorkNotLinked = getReportWriter("target-work-not-linked.tsv")
targetWorkNotLinked.println(["from", "from type", "marc:displayText", "to"].join('\t'))

PrintWriter linked = getReportWriter("linked.tsv")
linked.println(["physical", "digital", "from work", "to work", "referenced from", "referenced back to",
                "from marc:displayText", "to marc:displayText", "moved to hasNote",
                "remaining back references"].join('\t'))

def DRAWING = ['https://id.kb.se/marc/Drawing'] +
        ['Blyertsteckningar', 'Laveringar', 'Bl%C3%A4ck-%20och%20tuschteckningar', 'Kalkeringar', 'Akvareller',
         'Kritteckningar', 'Handritade%20kartor'].collect { "https://id.kb.se/term/gmgpc/swe/$it".toString() } +
        ['https://id.kb.se/term/saogf/Teckningar']
def PRINT = ['https://id.kb.se/marc/Print', 'https://id.kb.se/term/saobf/Print',
             'https://id.kb.se/term/gmgpc/swe/Gravyrer', 'https://id.kb.se/term/gmgpc/swe/Provtryck']
def MANUSCRIPT = ['https://id.kb.se/marc/Manuscript', 'https://id.kb.se/term/saogf/Handskrifter']
def PROOF = ['https://id.kb.se/term/gmgpc/swe/Provtryck']
def DETAIL = ['https://id.kb.se/term/gmgpc/swe/Detaljstudier%20%28bilder%29']

// Word in marc:displayText -> categories of which the preparatory description must have one for the word to be
// redundant (empty = expressed by preparatoryFor or no information). Any other word means the text is kept.
def DISPLAY_TEXT_WORDS = [
        'förlaga'    : [],
        'förarbete'  : [],
        'till'       : [],
        'i'          : [],
        'relaterad'  : [],
        'handritad'  : DRAWING,
        'handritat'  : DRAWING,
        'tryckt'     : PRINT,
        'handskriven': MANUSCRIPT,
        'provtryck'  : PROOF,
        'provavdrag' : PROOF,
        'detalj'     : DETAIL,
        'detaljer'   : DETAIL,
]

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

def categoryIdsOf = { Map thing ->
    asList(thing.category).findResults { it instanceof Map ? it['@id'] : null }
}

def controlNumberOf = { Object entry ->
    def describedBy = entry instanceof Map ? single(entry.describedBy) : null
    describedBy instanceof Map ? single(describedBy.controlNumber) : null
}

// Whether all words of the marc:displayText are expressed by preparatoryFor or the categories. "(digital version)"
// is ignored.
def isRedundant = { String displayText, Set<String> categories ->
    String text = displayText.toLowerCase()
            .replaceAll(/\(digital(iserad)? version\)/, ' ')
            .replaceAll(/[\[\]:()]/, ' ')
    text.split(/\s+/).findAll().every { word ->
        DISPLAY_TEXT_WORDS.containsKey(word) && (!DISPLAY_TEXT_WORDS[word] || categories.intersect(DISPLAY_TEXT_WORDS[word]))
    }
}

// marc:displayText in a target pointing to a preparatory description, e.g. "Handritad förlaga:"
def isBackReference = { String displayText ->
    String text = displayText.toLowerCase()
    text.contains('förlaga') || text.contains('förarbete')
}

// "Förmodad handritad förlaga till:" -> "Förmodad handritad förlaga"
// "Handritad förlaga till detaljer i: Swidde, Willem" -> "Handritad förlaga till detaljer"
def trimDisplayText = { String displayText ->
    displayText.replaceAll(/[\[\]]/, '')
            .replaceAll(/\s*:.*$/, '')
            .replaceAll(/\s+(till|i)$/, '')
            .trim()
}

class PreparatoryDesc {
    String shortId
    Set<String> categories
    String controlNumber
    String type
    String workIri
    // target controlNumber -> marc:displayText of the preparatory relatedTo entity
    Map<String, String> preparatoryDisplayTextByTarget
    // In a target: preparatory description controlNumber -> marc:displayText of the relatedTo entity
    Map<String, String> backReferenceDisplayTextByPreparatory
    // In a preparatory description: controlNumber of targets pointing to it without any relatedTo
    // in the opposite direction -> marc:displayText in the target
    Map<String, String> backReferenceOnlyDisplayTextByTarget = [:]
}

class PreparatoryUnit {
    PreparatoryDesc physical
    PreparatoryDesc digital

    List<PreparatoryDesc> members() {
        [physical, digital].findAll()
    }

    Set<String> targetControlNumbers() {
        members().collectMany { it.preparatoryDisplayTextByTarget.keySet() + it.backReferenceOnlyDisplayTextByTarget.keySet() } as Set
    }
}

class Target {
    String shortId
    String type
    String workIri
    Map<String, List<String>> removedDisplayTextsBySourceControlNumber = [:]
    List<String> remainingControlNumbers = []
}

// Pass 1: collect the selection and find preparatory descriptions

Map<String, PreparatoryDesc> descs = Collections.synchronizedMap([:])

def collectDesc = { bib ->
    String id = bib.doc.shortId
    Map instance = bib.graph[1]

    Map<String, String> preparatoryDisplayTextByTarget = [:]
    Map<String, String> backReferenceDisplayTextByPreparatory = [:]
    asList(instance.relatedTo).each { entry ->
        String displayText = preparatoryDisplayTextOf(entry)
        if (!displayText) {
            countDisplayTexts('not preparatory', entry, id)
            String backReference = displayTextsOf(entry).find { isBackReference(it) }
            String controlNumber = controlNumberOf(entry)
            if (backReference && controlNumber) {
                backReferenceDisplayTextByPreparatory.putIfAbsent(controlNumber, backReference)
            }
            return
        }
        incrementStats('preparatory', displayText, id)
        String controlNumber = controlNumberOf(entry)
        if (!controlNumber) {
            countDisplayTexts('preparatory without controlNumber', entry, id)
            return
        }
        preparatoryDisplayTextByTarget.putIfAbsent(controlNumber, displayText)
    }

    Map work = instance.instanceOf instanceof Map ? (Map) instance.instanceOf : null
    boolean linkedWork = work && JsonLd.isLink(work)
    Set<String> categories = categoryIdsOf(instance) as Set
    if (work && !linkedWork) {
        categories.addAll(categoryIdsOf(work))
    }
    descs[id] = new PreparatoryDesc(
            shortId: id,
            categories: Collections.synchronizedSet(categories),
            controlNumber: single(bib.graph[0].controlNumber)?.toString(),
            type: instance['@type'],
            workIri: linkedWork ? work['@id'] : null,
            preparatoryDisplayTextByTarget: preparatoryDisplayTextByTarget,
            backReferenceDisplayTextByPreparatory: backReferenceDisplayTextByPreparatory
    )
}

selectBySqlWhere(where, collectDesc)

// Find targets pointing to preparatory descriptions without any relatedTo in the opposite direction

Map<String, PreparatoryDesc> descByControlNumber = descs.values().findAll { it.controlNumber }
        .collectEntries { [it.controlNumber, it] }

descs.values().each { PreparatoryDesc target ->
    target.backReferenceDisplayTextByPreparatory.each { String controlNumber, String displayText ->
        PreparatoryDesc preparatory = descByControlNumber[controlNumber]
        if (!preparatory) {
            incrementStats('back reference only: preparatory not in selection', displayText, target.shortId)
            return
        }
        String targetId = target.controlNumber ?: target.shortId
        Set<String> targetIds = [target.controlNumber, target.shortId].findAll() as Set
        if (preparatory == target || preparatory.preparatoryDisplayTextByTarget.keySet().intersect(targetIds)) {
            return
        }
        preparatory.backReferenceOnlyDisplayTextByTarget[targetId] = displayText
    }
}

// Pair physical and digital instances sharing the same work

List<PreparatoryUnit> units = []
Set<String> paired = [] as Set

descs.values().findAll { it.workIri }.groupBy { it.workIri }.each { workIri, List<PreparatoryDesc> group ->
    PreparatoryDesc digital = group.find { it.type == 'DigitalResource' }
    PreparatoryDesc physical = group.find { it.type == 'PhysicalResource' }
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

descs.values().each { PreparatoryDesc d ->
    if (!(d.shortId in paired) && (d.preparatoryDisplayTextByTarget || d.backReferenceOnlyDisplayTextByTarget)) {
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
    Map work = instance.instanceOf instanceof Map ? (Map) instance.instanceOf : null

    def target = new Target(
            shortId: bib.doc.shortId,
            type: instance['@type'],
            workIri: work && JsonLd.isLink(work) ? work['@id'] : null
    )
    targetsByControlNumber[key] = target

    if (!target.workIri) {
        incrementStats('target work not linked', target.type, bib.doc.shortId)
        return
    }

    List relatedTo = asList(instance.relatedTo)
    List kept = relatedTo.findAll { entry ->
        String controlNumber = controlNumberOf(entry)
        if (controlNumber in sourceControlNumbers) {
            target.removedDisplayTextsBySourceControlNumber[controlNumber] = displayTextsOf(entry)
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

// The target if it has a linked work
def linkableTarget = { String controlNumber ->
    Target target = targetsByControlNumber[controlNumber]
    return target?.workIri ? target : null
}

// marc:displayTexts of relatedTo entities between the unit and the target to keep as notes, trimmed
def notesOf = { PreparatoryUnit u, String controlNumber ->
    Target target = targetsByControlNumber[controlNumber]
    List<String> displayTexts = u.members().findResults { it.preparatoryDisplayTextByTarget[controlNumber] } +
            u.members().collectMany { target.removedDisplayTextsBySourceControlNumber[it.controlNumber] ?: [] }
    displayTexts.collect { trimDisplayText(it) }.findAll { !isRedundant(it, u.physical.categories) }.unique()
}

// Adds preparatoryFor and hasNote to the work of the preparatory description, returns whether it was modified
def addToWork = { Map work, PreparatoryUnit u ->
    boolean modified = false
    List preparatoryFor = asList(work.preparatoryFor)
    List hasNote = asList(work.hasNote)
    u.targetControlNumbers().each { controlNumber ->
        Target target = linkableTarget(controlNumber)
        if (!target) {
            return
        }
        Map link = ['@id': target.workIri]
        if (!(link in preparatoryFor)) {
            preparatoryFor << link
            modified = true
        }
        notesOf(u, controlNumber).each { String note ->
            if (!hasNote.any { it instanceof Map && note in asList(it.label) }) {
                hasNote << ['@type': 'Note', 'label': note]
                incrementStats('moved to hasNote', note, u.physical.shortId)
                modified = true
            }
        }
    }
    if (preparatoryFor) {
        work.preparatoryFor = preparatoryFor
    }
    if (hasNote) {
        work.hasNote = hasNote
    }
    return modified
}

// Pass 3: link from linked works of the preparatory descriptions

Map<String, List<PreparatoryUnit>> unitsByWorkIri = units.findAll { it.physical.workIri }.groupBy { it.physical.workIri }

selectByIds(unitsByWorkIri.keySet()) { bib ->
    Map work = bib.graph[1]
    List<String> categories = categoryIdsOf(work)
    boolean modified = false
    unitsByWorkIri[work['@id']]?.each { u ->
        u.physical.categories.addAll(categories)
        modified |= addToWork(work, u)
    }
    if (modified) {
        bib.scheduleSave()
    }
}

// Pass 4: remove preparatory relatedTo with linked targets, and link from local works of the preparatory descriptions

Map<String, PreparatoryUnit> unitByMemberId = [:]
units.each { u -> u.members().each { unitByMemberId[it.shortId] = u } }

selectByIds(unitByMemberId.keySet()) { bib ->
    String id = bib.doc.shortId
    PreparatoryUnit unit = unitByMemberId[id]
    Map instance = bib.graph[1]

    List relatedTo = asList(instance.relatedTo)
    List kept = relatedTo.findAll { entry ->
        String displayText = preparatoryDisplayTextOf(entry)
        String controlNumber = displayText ? controlNumberOf(entry) : null
        return !controlNumber || !linkableTarget(controlNumber)
    }

    boolean modified = kept.size() < relatedTo.size()
    if (modified) {
        if (kept) {
            instance.relatedTo = kept
        } else {
            instance.remove('relatedTo')
        }
    }

    // Units without a linked work are single instances with a local work
    if (!unit.physical.workIri) {
        modified |= addToWork((Map) instance.instanceOf, unit)
    }

    if (modified) {
        bib.scheduleSave()
    }
}

// Log preparatory relatedTo entities whose target has a local work

units.each { PreparatoryUnit u ->
    u.members().each { PreparatoryDesc d ->
        (d.preparatoryDisplayTextByTarget + d.backReferenceOnlyDisplayTextByTarget).each { String controlNumber, String displayText ->
            Target target = targetsByControlNumber[controlNumber]
            if (target && !target.workIri) {
                targetWorkNotLinked.println([d.shortId, d.type, displayText, target.shortId].join('\t'))
            }
        }
    }
}

// Log links per unit and target

// https://libris.kb.se/xyz#it -> xyz
def shortIdOf = { String iri ->
    iri.split('/').last().split('#').first()
}

units.each { PreparatoryUnit u ->
    u.targetControlNumbers().each { String controlNumber ->
        Target target = linkableTarget(controlNumber)
        if (!target) {
            return
        }
        List<PreparatoryDesc> referencing = u.members().findAll { it.preparatoryDisplayTextByTarget.containsKey(controlNumber) }
        List<PreparatoryDesc> referencedBack = u.members().findAll {
            it.controlNumber && target.removedDisplayTextsBySourceControlNumber.containsKey(it.controlNumber)
        }
        if (!referencing) {
            referencedBack.each {
                target.removedDisplayTextsBySourceControlNumber[it.controlNumber].each { incrementStats('back reference only', it, target.shortId) }
            }
        }
        linked.println([
                u.physical.shortId,
                u.digital?.shortId ?: '',
                u.physical.workIri ? shortIdOf(u.physical.workIri) : 'local',
                shortIdOf(target.workIri),
                referencing*.type.join(','),
                referencedBack*.type.join(','),
                referencing.collect { it.preparatoryDisplayTextByTarget[controlNumber] }.join(' | '),
                referencedBack.collectMany { target.removedDisplayTextsBySourceControlNumber[it.controlNumber] }.join(' | '),
                notesOf(u, controlNumber).join(' | '),
                target.remainingControlNumbers.join(',')
        ].join('\t'))
    }
}
