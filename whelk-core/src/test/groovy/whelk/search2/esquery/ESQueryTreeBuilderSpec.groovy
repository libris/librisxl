package whelk.search2.esquery

import spock.lang.Specification
import whelk.JsonLd
import whelk.search2.Disambiguate
import whelk.search2.querytree.QueryTree
import whelk.search2.querytree.QueryTreeBuilder
import whelk.search2.TestData
import whelk.search2.querytree.node.Condition
import whelk.search2.querytree.node.Node
import whelk.search2.querytree.value.Link

class ESQueryTreeBuilderSpec extends Specification {
    Disambiguate disambiguate = TestData.getDisambiguate()
    JsonLd jsonLd = TestData.getJsonLd()
    ESMappings esMappings = TestData.getEsMappings()

    def "get nested stem"() {
        expect:
        ESQueryTreeBuilder.getNestedStem(field, esMappings) == Optional.ofNullable(stem)

        where:
        field       | stem
        'p3'        | 'p3'
        'p3.p4.@id' | 'p3'
        'p30.p4'    | null
        'p2'        | null
    }

    def "mixed query with boosted fields"() {
        given:
        Map boostSettings = [
                "field_boost": [
                        "fields"              : [
                                [
                                        "name"        : "fieldA",
                                        "boost"       : 10,
                                        "script_score": [
                                                "name"    : "a function",
                                                "function": "f(_score)",
                                                "apply_if": "condition"
                                        ]
                                ],
                                [
                                        "name" : "fieldB",
                                        "boost": 2
                                ],
                                [
                                        "name" : "fieldC",
                                        "boost": 1
                                ]
                        ]
                ]
        ]
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost(boostSettings))
        String q = '(NOT p1:v1 OR p4:v4) something'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "must": [
                                [
                                        "bool": [
                                                "should": [
                                                        [
                                                                "bool": [
                                                                        "must_not": [
                                                                                "simple_query_string": [
                                                                                        "default_operator"  : "AND",
                                                                                        "query"             : "v1",
                                                                                        "fields"            : ["p1"]
                                                                                ]
                                                                        ]
                                                                ]
                                                        ],
                                                        [
                                                                "simple_query_string": [
                                                                        "default_operator"  : "AND",
                                                                        "query"             : "v4",
                                                                        "fields"            : ["p4._str"]
                                                                ]
                                                        ]
                                                ]
                                        ]
                                ],
                                [
                                        "bool": [
                                                "should": [
                                                        [
                                                                "script_score": [
                                                                        "query" : [
                                                                                "simple_query_string": [
                                                                                        "default_operator"  : "AND",
                                                                                        "query"             : "something",
                                                                                        "fields"            : ["fieldA^10.0", "fieldB^0.0", "fieldC^0.0"]
                                                                                ]
                                                                        ],
                                                                        "script": [
                                                                                "source": "condition ? f(_score) : _score"
                                                                        ]
                                                                ]
                                                        ],
                                                        [
                                                                "simple_query_string": [
                                                                        "default_operator"  : "AND",
                                                                        "query"             : "something",
                                                                        "fields"            : ["fieldA^0.0", "fieldB^2.0", "fieldC"]
                                                                ]
                                                        ]
                                                ]
                                        ]
                                ]
                        ]
                ]
        ]
    }

    def "free-text query using configured boost params"() {
        given:
        Map boostSettings = [
                "field_boost": [
                        "fields"              : [
                                [
                                        "name"        : "fieldA",
                                        "boost"       : 10
                                ]
                        ],
                        "phrase_boost_divisor": 4,
                        "analyze_wildcard": true,
                        "quote_field_suffix": ".exact"
                ]
        ]
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost(boostSettings))
        String q = 'x y'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "must"  : [[
                                           "simple_query_string": [
                                                   "default_operator"  : "AND",
                                                   "query"             : "x y",
                                                   "analyze_wildcard"  : true,
                                                   "quote_field_suffix": ".exact",
                                                   "fields"            : ["fieldA^10.0", "fieldA.exact^10.0"]
                                           ]
                                   ]],
                        "should": [[
                                           "query_string": [
                                                   "default_operator"  : "AND",
                                                   "query"             : "\"x y\"",
                                                   "analyze_wildcard"  : true,
                                                   "quote_field_suffix": ".exact",
                                                   "type"              : "most_fields",
                                                   "fields"            : ["fieldA^2.5", "fieldA.exact^2.5"]
                                           ]
                                   ]]
                ]
        ]
    }

    def "multi-word prefix query"() {
        given:
        Map boostSettings = [
                "field_boost": [
                        "fields"              : [
                                [
                                        "name"        : "fieldA",
                                        "boost"       : 10
                                ]
                        ],
                        "phrase_boost_divisor": 4,
                        "analyze_wildcard": true,
                        "quote_field_suffix": ".exact"
                ]
        ]
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost(boostSettings))
        String q = 'ab cd ef*'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "must"  : [[
                                           "simple_query_string": [
                                                   "default_operator"  : "AND",
                                                   "query"             : "ab cd ef*",
                                                   "analyze_wildcard"  : true,
                                                   "quote_field_suffix": ".exact",
                                                   "fields"            : ["fieldA^10.0", "fieldA.exact^10.0"]
                                           ]
                                   ]],
                        "should": [[
                                           "query_string": [
                                                   "default_operator"  : "AND",
                                                   "query"             : "\"ab cd\"",
                                                   "analyze_wildcard"  : true,
                                                   "quote_field_suffix": ".exact",
                                                   "type"              : "most_fields",
                                                   "fields"            : ["fieldA^2.5", "fieldA.exact^2.5"]
                                           ]
                                   ]]
                ]
        ]
    }

    def "match all if empty"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        Node emptyTree = QueryTree.newEmpty().tree()
        Map result = ESQueryTreeBuilder.buildFrom(emptyTree, esSettings).dsl()

        expect:
        result == Map.of("match_all", Map.of())
    }

    def "nested (CONDITION)"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'p3.p4:"https://id.kb.se/x"'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "nested": [
                        "ignore_unmapped": true,
                        "query": [
                                "bool": [
                                        "filter": [
                                                "term": [
                                                        "p3.p4.@id": "https://id.kb.se/x"
                                                ]
                                        ]
                                ]
                        ],
                        "path" : "p3"
                ]
        ]
    }

    def "nested (CONDITION, include_in_parent=true)"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost(["phrase_boost_divisor": 8]))
        String q = 'p15.p4:"https://id.kb.se/x"'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "bool" : [
                        "filter" : [
                                "term" : [
                                        "p15.p4.@id" : "https://id.kb.se/x"
                                ]
                        ]
                ]
        ]
    }

    def "nested (CONDITION, multi-token value, include_in_parent=true)"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'p15.p4:(x y)'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
            "nested" : [
                "ignore_unmapped" : true,
                "path" : "p15",
                "query" : [
                    "simple_query_string" : [
                        "default_operator" : "AND",
                        "query" : "x y",
                        "fields" : [ "p15.p4._str" ]
                    ]
                ]
            ]
        ]
    }

    def "ES query: nested (CONDITION, multi-token value, composite property)"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'p3.p16:(x y)'
        Node expandedQueryTree = new QueryTree(q, disambiguate).expand(jsonLd).tree()
        Map result = ESQueryTreeBuilder.buildFrom(expandedQueryTree, esSettings).dsl()

        expect:
        result == [
            "nested" : [
                "path" : "p3",
                "query" : [
                    "query_string" : [
                        "default_operator" : "AND",
                        "query" : "x y",
                        "type" : "cross_fields",
                        "fields" : [ "p3.p18", "p3.p17" ]
                    ]
                ],
                "ignore_unmapped" : true
            ]
        ]
    }

    def "group nested (AND)"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'p3.p2:E1 p3.p4:"https://id.kb.se/y"'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "nested": [
                        "ignore_unmapped" : true,
                        "path" : "p3",
                        "query": [
                                "bool": [
                                        "must": [[
                                                         "bool": [
                                                                 "filter": [
                                                                         "term": [
                                                                                 "p3.p2": "E1"
                                                                         ]
                                                                 ]
                                                         ]
                                                 ], [
                                                         "bool": [
                                                                 "filter": [
                                                                         "term": [
                                                                                 "p3.p4.@id": "https://id.kb.se/y"
                                                                         ]
                                                                 ]
                                                         ]
                                                 ]]
                                ]
                        ]
                ]
        ]
    }

    def "group nested (OR)"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'p3.p4:"https://id.kb.se/x" OR p3.p4:"https://id.kb.se/y"'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "nested": [
                        "path" : "p3",
                        "query": [
                                "bool": [
                                        "should": [[
                                                           "bool": [
                                                                   "filter": [
                                                                           "term": [
                                                                                   "p3.p4.@id": "https://id.kb.se/x"
                                                                           ]
                                                                   ]
                                                           ]
                                                   ], [
                                                           "bool": [
                                                                   "filter": [
                                                                           "term": [
                                                                                   "p3.p4.@id": "https://id.kb.se/y"
                                                                           ]
                                                                   ]
                                                           ]
                                                   ]]
                                ]
                        ],
                        "ignore_unmapped": true
                ]
        ]
    }

    def "group nested (OR in AND)"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = '(p3.p4:"https://id.kb.se/x" OR p3.p4:"https://id.kb.se/y") (p3.p2:E1 OR p3.p2:E2)'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "nested": [
                        "path" : "p3",
                        "query": [
                                "bool": [
                                        "must": [[
                                                         "bool": [
                                                                 "should": [[
                                                                                    "bool": [
                                                                                            "filter": [
                                                                                                    "term": [
                                                                                                            "p3.p4.@id": "https://id.kb.se/x"
                                                                                                    ]
                                                                                            ]
                                                                                    ]
                                                                            ], [
                                                                                    "bool": [
                                                                                            "filter": [
                                                                                                    "term": [
                                                                                                            "p3.p4.@id": "https://id.kb.se/y"
                                                                                                    ]
                                                                                            ]
                                                                                    ]
                                                                            ]]
                                                         ]
                                                 ], [
                                                         "bool": [
                                                                 "should": [[
                                                                                    "bool": [
                                                                                            "filter": [
                                                                                                    "term": [
                                                                                                            "p3.p2": "E1"
                                                                                                    ]
                                                                                            ]
                                                                                    ]
                                                                            ], [
                                                                                    "bool": [
                                                                                            "filter": [
                                                                                                    "term": [
                                                                                                            "p3.p2": "E2"
                                                                                                    ]
                                                                                            ]
                                                                                    ]
                                                                            ]]
                                                         ]
                                                 ]]
                                ]
                        ],
                        "ignore_unmapped" : true
                ]
        ]
    }

    def "group nested (AND in OR)"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = '(p3.p4:"https://id.kb.se/y" p3.p2:E1) OR p3.p1:a'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "nested": [
                        "path"           : "p3",
                        "query"          : [
                                "bool": [
                                        "should": [[
                                                           "bool": [
                                                                   "must": [[
                                                                                    "bool": [
                                                                                            "filter": [
                                                                                                    "term": [
                                                                                                            "p3.p4.@id": "https://id.kb.se/y"
                                                                                                    ]
                                                                                            ]
                                                                                    ]
                                                                            ], [
                                                                                    "bool": [
                                                                                            "filter": [
                                                                                                    "term": [
                                                                                                            "p3.p2": "E1"
                                                                                                    ]
                                                                                            ]
                                                                                    ]
                                                                            ]]
                                                           ]
                                                   ], [
                                                           "simple_query_string": [
                                                                   "default_operator": "AND",
                                                                   "query"           : "a",
                                                                   "fields"          : ["p3.p1"]
                                                           ]
                                                   ]]
                                ]
                        ],
                        "ignore_unmapped": true
                ]
        ]
    }

    def "group nested (AND, same non-repeatable field)"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'p3.p2:E1 p3.p2:E2'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "must": [[
                                         "nested": [
                                                 "query": [
                                                         "bool": [
                                                                 "filter": [
                                                                         "term": [
                                                                                 "p3.p2": "E1"
                                                                         ]
                                                                 ]
                                                         ]
                                                 ],
                                                 "path" : "p3",
                                                 "ignore_unmapped": true
                                         ]
                                 ], [
                                         "nested": [
                                                 "query": [
                                                         "bool": [
                                                                 "filter": [
                                                                         "term": [
                                                                                 "p3.p2": "E2"
                                                                         ]
                                                                 ]
                                                         ]
                                                 ],
                                                 "path" : "p3",
                                                 "ignore_unmapped": true
                                         ]
                                 ]]
                ]
        ]
    }

    def "group nested (AND, same non-repeatable field, include_in_parent=true)"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'p15.p2:E1 p15.p2:E2'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "must": [[
                                         "bool": [
                                                 "filter": [
                                                         "term": [
                                                                 "p15.p2": "E1"
                                                         ]
                                                 ]
                                         ]
                                 ], [
                                         "bool": [
                                                 "filter": [
                                                         "term": [
                                                                 "p15.p2": "E2"
                                                         ]
                                                 ]
                                         ]
                                 ]]
                ]
        ]
    }

    def "group nested (OR, same repeatable field)"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'p3.p4:"https://id.kb.se/x" OR p3.p4:"https://id.kb.se/y"'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "nested": [
                        "path" : "p3",
                        "query": [
                                "bool": [
                                        "should": [[
                                                           "bool": [
                                                                   "filter": [
                                                                           "term": [
                                                                                   "p3.p4.@id": "https://id.kb.se/x"
                                                                           ]
                                                                   ]
                                                           ]
                                                   ], [
                                                           "bool": [
                                                                   "filter": [
                                                                           "term": [
                                                                                   "p3.p4.@id": "https://id.kb.se/y"
                                                                           ]
                                                                   ]
                                                           ]
                                                   ]]
                                ]
                        ],
                        "ignore_unmapped" : true
                ]
        ]
    }

    def "group nested (OR, non-nested child)"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'p3.p2:E1 OR p4:"https://id.kb.se/x"'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "should": [[
                                           "nested": [
                                                   "path" : "p3",
                                                   "query": [
                                                           "bool": [
                                                                   "filter": [
                                                                           "term": [
                                                                                   "p3.p2": "E1"
                                                                           ]
                                                                   ]
                                                           ]
                                                   ],
                                                   "ignore_unmapped": true
                                           ]
                                   ], [
                                           "bool": [
                                                   "filter": [
                                                           "term": [
                                                                   "p4.@id": "https://id.kb.se/x"
                                                           ]
                                                   ]
                                           ]
                                   ]]
                ]
        ]
    }

    def "group nested (OR, non-nested child) 2"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'p3.p2:E1 OR p3.p2:E2 OR p4:"https://id.kb.se/x"'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "should": [[
                                           "nested": [
                                                   "path" : "p3",
                                                   "query": [
                                                           "bool": [
                                                                   "filter": [
                                                                           "term": [
                                                                                   "p3.p2": "E1"
                                                                           ]
                                                                   ]
                                                           ]
                                                   ],
                                                   "ignore_unmapped": true
                                           ]
                                   ], [
                                           "nested": [
                                                   "path" : "p3",
                                                   "query": [
                                                           "bool": [
                                                                   "filter": [
                                                                           "term": [
                                                                                   "p3.p2": "E2"
                                                                           ]
                                                                   ]
                                                           ]
                                                   ],
                                                   "ignore_unmapped": true
                                           ]
                                   ], [
                                           "bool": [
                                                   "filter": [
                                                           "term": [
                                                                   "p4.@id": "https://id.kb.se/x"
                                                           ]
                                                   ]
                                           ]
                                   ]]
                ]
        ]
    }

    def "group nested (AND, non-nested child)"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'p3.p2:E1 p4:"https://id.kb.se/y"'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "must": [[
                                         "nested": [
                                                 "query": [
                                                         "bool": [
                                                                 "filter": [
                                                                         "term": [
                                                                                 "p3.p2": "E1"
                                                                         ]
                                                                 ]
                                                         ]
                                                 ],
                                                 "path" : "p3",
                                                 "ignore_unmapped": true
                                         ]
                                 ], [
                                         "bool": [
                                                 "filter": [
                                                         "term": [
                                                                 "p4.@id": "https://id.kb.se/y"
                                                         ]
                                                 ]
                                         ]
                                 ]]
                ]
        ]
    }

    def "group nested (AND, non-nested child) 2"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'p3.p2:E1 p3.p4:"https://id.kb.se/y" p2:E2'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "must": [[
                                         "nested": [
                                                 "path" : "p3",
                                                 "query": [
                                                         "bool": [
                                                                 "must": [[
                                                                                  "bool": [
                                                                                          "filter": [
                                                                                                  "term": [
                                                                                                          "p3.p2": "E1"
                                                                                                  ]
                                                                                          ]
                                                                                  ]
                                                                          ], [
                                                                                  "bool": [
                                                                                          "filter": [
                                                                                                  "term": [
                                                                                                          "p3.p4.@id": "https://id.kb.se/y"
                                                                                                  ]
                                                                                          ]
                                                                                  ]
                                                                          ]]
                                                         ]
                                                 ],
                                                 "ignore_unmapped": true
                                         ]
                                 ], [
                                         "bool": [
                                                 "filter": [
                                                         "term": [
                                                                 "p2": "E2"
                                                         ]
                                                 ]
                                         ]
                                 ]]
                ]
        ]
    }

    def "group nested (AND, grouped by non-repeatable field)"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'p3.p2:E1 p3.p4:"https://id.kb.se/x" p3.p2:E2 p3.p4:"https://id.kb.se/y"'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "must": [[
                                         "nested": [
                                                 "path" : "p3",
                                                 "query": [
                                                         "bool": [
                                                                 "must": [[
                                                                                  "bool": [
                                                                                          "filter": [
                                                                                                  "term": [
                                                                                                          "p3.p2": "E1"
                                                                                                  ]
                                                                                          ]
                                                                                  ]
                                                                          ], [
                                                                                  "bool": [
                                                                                          "filter": [
                                                                                                  "term": [
                                                                                                          "p3.p4.@id": "https://id.kb.se/x"
                                                                                                  ]
                                                                                          ]
                                                                                  ]
                                                                          ]]
                                                         ]
                                                 ],
                                                 "ignore_unmapped": true
                                         ]
                                 ], [
                                         "nested": [
                                                 "path" : "p3",
                                                 "query": [
                                                         "bool": [
                                                                 "must": [[
                                                                                  "bool": [
                                                                                          "filter": [
                                                                                                  "term": [
                                                                                                          "p3.p2": "E2"
                                                                                                  ]
                                                                                          ]
                                                                                  ]
                                                                          ], [
                                                                                  "bool": [
                                                                                          "filter": [
                                                                                                  "term": [
                                                                                                          "p3.p4.@id": "https://id.kb.se/y"
                                                                                                  ]
                                                                                          ]
                                                                                  ]
                                                                          ]]
                                                         ]
                                                 ],
                                                 "ignore_unmapped": true
                                         ]
                                 ]]
                ]
        ]
    }

    def "group nested (AND, grouped by non-repeatable field) 2"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'p3.p2:E1 p3.p4:"https://id.kb.se/x" p3.p4:"https://id.kb.se/y" p3.p2:E2 p3.p4:"https://id.kb.se/z"'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "must": [[
                                         "nested": [
                                                 "path" : "p3",
                                                 "query": [
                                                         "bool": [
                                                                 "must": [[
                                                                                  "bool": [
                                                                                          "filter": [
                                                                                                  "term": [
                                                                                                          "p3.p2": "E1"
                                                                                                  ]
                                                                                          ]
                                                                                  ]
                                                                          ], [
                                                                                  "bool": [
                                                                                          "filter": [
                                                                                                  "term": [
                                                                                                          "p3.p4.@id": "https://id.kb.se/x"
                                                                                                  ]
                                                                                          ]
                                                                                  ]
                                                                          ],
                                                                          [
                                                                                  "bool": [
                                                                                          "filter": [
                                                                                                  "term": [
                                                                                                          "p3.p4.@id": "https://id.kb.se/y"
                                                                                                  ]
                                                                                          ]
                                                                                  ]
                                                                          ]]
                                                         ]
                                                 ],
                                                 "ignore_unmapped": true
                                         ]
                                 ], [
                                         "nested": [
                                                 "path" : "p3",
                                                 "query": [
                                                         "bool": [
                                                                 "must": [[
                                                                                  "bool": [
                                                                                          "filter": [
                                                                                                  "term": [
                                                                                                          "p3.p2": "E2"
                                                                                                  ]
                                                                                          ]
                                                                                  ]
                                                                          ], [
                                                                                  "bool": [
                                                                                          "filter": [
                                                                                                  "term": [
                                                                                                          "p3.p4.@id": "https://id.kb.se/z"
                                                                                                  ]
                                                                                          ]
                                                                                  ]
                                                                          ]]
                                                         ]
                                                 ],
                                                 "ignore_unmapped": true
                                         ]
                                 ]]
                ]
        ]
    }

    def "group nested (AND, non-nested as boundary)"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'p3.p2:E1 p1:x p3.p4:"https://id.kb.se/x" p3.p4:"https://id.kb.se/y"'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "must": [[
                                         "nested": [
                                                 "path"           : "p3",
                                                 "query"          : [
                                                         "bool": [
                                                                 "filter": [
                                                                         "term": [
                                                                                 "p3.p2": "E1"
                                                                         ]
                                                                 ]
                                                         ]
                                                 ],
                                                 "ignore_unmapped": true
                                         ]
                                 ], [
                                         "simple_query_string": [
                                                 "default_operator": "AND",
                                                 "query"           : "x",
                                                 "fields"          : ["p1"]
                                         ]
                                 ], [
                                         "nested": [
                                                 "path"           : "p3",
                                                 "query"          : [
                                                         "bool": [
                                                                 "must": [[
                                                                                  "bool": [
                                                                                          "filter": [
                                                                                                  "term": [
                                                                                                          "p3.p4.@id": "https://id.kb.se/x"
                                                                                                  ]
                                                                                          ]
                                                                                  ]
                                                                          ], [
                                                                                  "bool": [
                                                                                          "filter": [
                                                                                                  "term": [
                                                                                                          "p3.p4.@id": "https://id.kb.se/y"
                                                                                                  ]
                                                                                          ]
                                                                                  ]
                                                                          ]]
                                                         ]
                                                 ],
                                                 "ignore_unmapped": true
                                         ]
                                 ]]
                ]
        ]
    }

    def "group nested (AND, range query on non-repeatable field)"() {
        given:
        def mappings = [
                'properties': [
                        'p3'     : ['type': 'nested'],
                        'p3.date': ['type': 'date']
                ]
        ]
        ESSettings esSettings = new ESSettings(new ESMappings(List.of(mappings)), new ESBoost([:]))
        String q = 'p3.p1=x p3.date>2020-02 p3.date<2021-06-15'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "nested": [
                        "path"           : "p3",
                        "query"          : [
                                "bool": [
                                        "must": [[
                                                         "simple_query_string": [
                                                                 "default_operator": "AND",
                                                                 "query"           : "x",
                                                                 "fields"          : ["p3.p1"]
                                                         ]
                                                 ], [
                                                         "bool": [
                                                                 "filter": [
                                                                         "range": [
                                                                                 "p3.date": [
                                                                                         "gt": "2020-02||/M"
                                                                                 ]
                                                                         ]
                                                                 ]
                                                         ]
                                                 ], [
                                                         "bool": [
                                                                 "filter": [
                                                                         "range": [
                                                                                 "p3.date": [
                                                                                         "lt": "2021-06-15||/d"
                                                                                 ]
                                                                         ]
                                                                 ]
                                                         ]
                                                 ]]
                                ]
                        ],
                        "ignore_unmapped": true
                ]
        ]
    }

    def "group nested (AND, range query on non-repeatable field) 2"() {
        given:
        def mappings = [
                'properties': [
                        'p3'     : ['type': 'nested'],
                        'p3.date': ['type': 'date']
                ]
        ]
        ESSettings esSettings = new ESSettings(new ESMappings(List.of(mappings)), new ESBoost([:]))
        String q = 'p3.date>2020-02 p3.date<2021-06-15 p3.p1=x'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "nested": [
                        "path"           : "p3",
                        "query"          : [
                                "bool": [
                                        "must": [[
                                                         "bool": [
                                                                 "filter": [
                                                                         "range": [
                                                                                 "p3.date": [
                                                                                         "gt": "2020-02||/M"
                                                                                 ]
                                                                         ]
                                                                 ]
                                                         ]
                                                 ], [
                                                         "bool": [
                                                                 "filter": [
                                                                         "range": [
                                                                                 "p3.date": [
                                                                                         "lt": "2021-06-15||/d"
                                                                                 ]
                                                                         ]
                                                                 ]
                                                         ]
                                                 ], [
                                                         "simple_query_string": [
                                                                 "default_operator": "AND",
                                                                 "query"           : "x",
                                                                 "fields"          : ["p3.p1"]
                                                         ]
                                                 ]]
                                ]
                        ],
                        "ignore_unmapped": true
                ]
        ]
    }

    def "group nested (AND, range query on non-repeatable field) 3"() {
        given:
        def mappings = [
                'properties': [
                        'p3'     : ['type': 'nested'],
                        'p3.date': ['type': 'date']
                ]
        ]
        ESSettings esSettings = new ESSettings(new ESMappings(List.of(mappings)), new ESBoost([:]))
        String q = 'p3.p1=x p3.date>2020-02 p3.date<2021-06-15 p3.p1=y'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "must": [[
                                         "nested": [
                                                 "ignore_unmapped": true,
                                                 "query"          : [
                                                         "bool": [
                                                                 "must": [[
                                                                                  "simple_query_string": [
                                                                                          "default_operator": "AND",
                                                                                          "query"           : "x",
                                                                                          "fields"          : ["p3.p1"]
                                                                                  ]
                                                                          ], [
                                                                                  "bool": [
                                                                                          "filter": [
                                                                                                  "range": [
                                                                                                          "p3.date": [
                                                                                                                  "gt": "2020-02||/M"
                                                                                                          ]
                                                                                                  ]
                                                                                          ]
                                                                                  ]
                                                                          ], [
                                                                                  "bool": [
                                                                                          "filter": [
                                                                                                  "range": [
                                                                                                          "p3.date": [
                                                                                                                  "lt": "2021-06-15||/d"
                                                                                                          ]
                                                                                                  ]
                                                                                          ]
                                                                                  ]
                                                                          ]]
                                                         ]
                                                 ],
                                                 "path"           : "p3"
                                         ]
                                 ], [
                                         "nested": [
                                                 "ignore_unmapped": true,
                                                 "query"          : [
                                                         "simple_query_string": [
                                                                 "default_operator": "AND",
                                                                 "query"           : "y",
                                                                 "fields"          : ["p3.p1"]
                                                         ]
                                                 ],
                                                 "path"           : "p3"
                                         ]
                                 ]]
                ]
        ]
    }

    def "nested (NOT)"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'NOT p3:"https://id.kb.se/x"'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "must_not": [
                                "nested": [
                                        "query": [
                                                "bool": [
                                                        "filter": [
                                                                "term": [
                                                                        "p3.@id": "https://id.kb.se/x"
                                                                ]
                                                        ]
                                                ]
                                        ],
                                        "path" : "p3",
                                        "ignore_unmapped" : true,
                                ]
                        ]
                ]
        ]
    }

    def "nested (NOT, include_in_parent=true)"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'NOT p15:"https://id.kb.se/x"'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "must_not": [
                                "bool": [
                                        "filter": [
                                                "term": [
                                                        "p15.@id": "https://id.kb.se/x"
                                                ]
                                        ]
                                ]
                        ]
                ]
        ]
    }

    def "group nested (NOT in AND, mixed with non-negated)"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'p3.p2:E1 NOT p3.p4:"https://id.kb.se/x"'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "nested": [
                        "path" : "p3",
                        "query": [
                                "bool": [
                                        "must": [[
                                                         "bool": [
                                                                 "filter": [
                                                                         "term": [
                                                                                 "p3.p2": "E1"
                                                                         ]
                                                                 ]
                                                         ]
                                                 ], [
                                                         "bool": [
                                                                 "must_not": [
                                                                         "bool": [
                                                                                 "filter": [
                                                                                         "term": [
                                                                                                 "p3.p4.@id": "https://id.kb.se/x"
                                                                                         ]
                                                                                 ]
                                                                         ]
                                                                 ]
                                                         ]
                                                 ]]
                                ]
                        ],
                        "ignore_unmapped" : true
                ]
        ]
    }

    def "group nested (NOT in AND, mixed with non-negated) 2"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'p3.p2:E1 NOT p3.p4:"https://id.kb.se/x" NOT p3.p4:"https://id.kb.se/y" NOT p3.p1:1'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "nested": [
                        "query": [
                                "bool": [
                                        "must": [[
                                                         "bool": [
                                                                 "filter": [
                                                                         "term": [
                                                                                 "p3.p2": "E1"
                                                                         ]
                                                                 ]
                                                         ]
                                                 ], [
                                                         "bool": [
                                                                 "must_not": [
                                                                         "bool": [
                                                                                 "filter": [
                                                                                         "term": [
                                                                                                 "p3.p4.@id": "https://id.kb.se/x"
                                                                                         ]
                                                                                 ]
                                                                         ]
                                                                 ]
                                                         ]
                                                 ], [
                                                         "bool": [
                                                                 "must_not": [
                                                                         "bool": [
                                                                                 "filter": [
                                                                                         "term": [
                                                                                                 "p3.p4.@id": "https://id.kb.se/y"
                                                                                         ]
                                                                                 ]
                                                                         ]
                                                                 ]
                                                         ]
                                                 ], [
                                                         "bool": [
                                                                 "must_not": [
                                                                         "simple_query_string": [
                                                                                 "default_operator"  : "AND",
                                                                                 "query"             : "1",
                                                                                 "fields"            : ["p3.p1"]
                                                                         ]
                                                                 ]
                                                         ]
                                                 ]]
                                ]
                        ],
                        "path" : "p3",
                        "ignore_unmapped" : true
                ]
        ]
    }

    def "group nested (NOT in AND, non-repeatable field) "() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'p3.p2:E1 NOT p3.p2:E2'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "must": [[
                                         "nested": [
                                                 "ignore_unmapped": true,
                                                 "query"          : [
                                                         "bool": [
                                                                 "filter": [
                                                                         "term": [
                                                                                 "p3.p2": "E1"
                                                                         ]
                                                                 ]
                                                         ]
                                                 ],
                                                 "path"           : "p3"
                                         ]
                                 ], [
                                         "bool": [
                                                 "must_not": [
                                                         "nested": [
                                                                 "ignore_unmapped": true,
                                                                 "query"          : [
                                                                         "bool": [
                                                                                 "filter": [
                                                                                         "term": [
                                                                                                 "p3.p2": "E2"
                                                                                         ]
                                                                                 ]
                                                                         ]
                                                                 ],
                                                                 "path"           : "p3"
                                                         ]
                                                 ]
                                         ]
                                 ]]
                ]
        ]
    }

    def "group nested (NOT in AND, all negated)"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'NOT p3.p2:E1 NOT p3.p4:"https://id.kb.se/x"'
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "must": [[
                                         "bool": [
                                                 "must_not": [
                                                         "nested": [
                                                                 "path" : "p3",
                                                                 "query": [
                                                                         "bool": [
                                                                                 "filter": [
                                                                                         "term": [
                                                                                                 "p3.p2": "E1"
                                                                                         ]
                                                                                 ]
                                                                         ]
                                                                 ],
                                                                 "ignore_unmapped" : true
                                                         ]
                                                 ]
                                         ]
                                 ], [
                                         "bool": [
                                                 "must_not": [
                                                         "nested": [
                                                                 "path" : "p3",
                                                                 "query": [
                                                                         "bool": [
                                                                                 "filter": [
                                                                                         "term": [
                                                                                                 "p3.p4.@id": "https://id.kb.se/x"
                                                                                         ]
                                                                                 ]
                                                                         ]
                                                                 ],
                                                                 "ignore_unmapped" : true
                                                         ]
                                                 ]
                                         ]
                                 ]]
                ]
        ]
    }

    def "CONDITION expanding to OR should result in dis_max query"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'type:T2x p1:x'
        Node expandedTree = new QueryTree(q, disambiguate).expand(jsonLd).tree()
        Map result = ESQueryTreeBuilder.buildFrom(expandedTree, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "must": [[
                                         "bool": [
                                                 "filter": [
                                                         "term": [
                                                                 "@type": "T2x"
                                                         ]
                                                 ]
                                         ]
                                 ], [
                                         "dis_max": [
                                                 "queries": [[
                                                                     "simple_query_string": [
                                                                             "default_operator": "AND",
                                                                             "query"           : "x",
                                                                             "fields"          : ["@reverse.instanceOf.p1"]
                                                                     ]
                                                             ], [
                                                                     "simple_query_string": [
                                                                             "default_operator": "AND",
                                                                             "query"           : "x",
                                                                             "fields"          : ["p1"]
                                                                     ]
                                                             ]]
                                         ]
                                 ]]
                ]
        ]
    }

    def "composite property: text fields should be combined into a single query clause composite property"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'p16:(x y)' // p16 is a composite property
        Node expandedTree = new QueryTree(q, disambiguate).expand(jsonLd).tree()
        Map result = ESQueryTreeBuilder.buildFrom(expandedTree, esSettings).dsl()

        expect:
        result == [
                "query_string": [
                        "default_operator": "AND",
                        "query"           : "x y",
                        "type"            : "cross_fields",
                        "fields"          : ["p18", "p17"]
                ]
        ]
    }

    def "composite property: text fields should be combined into a single query clause (2)"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'p1:x OR p16:(x y)' // p16 is a composite property
        Node expandedTree = new QueryTree(q, disambiguate).expand(jsonLd).tree()
        Map result = ESQueryTreeBuilder.buildFrom(expandedTree, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "should": [[
                                           "simple_query_string": [
                                                   "default_operator": "AND",
                                                   "query"           : "x",
                                                   "fields"          : ["p1"]
                                           ]
                                   ], [
                                           "query_string": [
                                                   "default_operator": "AND",
                                                   "query"           : "x y",
                                                   "type"            : "cross_fields",
                                                   "fields"          : ["p18", "p17"]
                                           ]
                                   ]]
                ]
        ]
    }

    def "composite property: text fields should be combined into a single query clause (3)"() {
        given:
        Map boostSettings = [
                "field_boost": [
                        "default_boost_factor": 400,
                        "phrase_boost_divisor": 8
                ]
        ]
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost(boostSettings))
        String q = 'p1:x OR p16:(x y)' // p16 is a composite property
        Node expandedTree = new QueryTree(q, disambiguate).expand(jsonLd).tree()
        Map result = ESQueryTreeBuilder.buildFrom(expandedTree, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "should": [[
                                           "simple_query_string": [
                                                   "default_operator": "AND",
                                                   "query"           : "x",
                                                   "fields"          : ["p1^400.0"]
                                           ]
                                   ], [
                                           "bool": [
                                                   "must"  : [[
                                                                      "query_string": [
                                                                              "default_operator": "AND",
                                                                              "query"           : "x y",
                                                                              "type"            : "cross_fields",
                                                                              "fields"          : ["p18^400.0", "p17^400.0"]
                                                                      ]
                                                              ]],
                                                   "should": [[
                                                                      "query_string": [
                                                                              "default_operator": "AND",
                                                                              "query"           : "\"x y\"",
                                                                              "type"            : "cross_fields",
                                                                              "fields"          : ["p18^50.0", "p17^50.0"]
                                                                      ]
                                                              ]]
                                           ]
                                   ]]
                ]
        ]
    }

    def "composite property: term queries should be evaluated against every field, term by term"() {
        given:
        def mappings = [
                'properties': [
                        'p17': ['type': 'keyword'],
                        'p18': ['type': 'keyword']
                ]
        ]
        ESSettings esSettings = new ESSettings(new ESMappings(List.of(mappings)), new ESBoost([:]))
        String q = 'p16:(x y)' // p16 is a composite property
        Node expandedTree = new QueryTree(q, disambiguate).expand(jsonLd).tree()
        Map result = ESQueryTreeBuilder.buildFrom(expandedTree, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "must": [[
                                         "bool": [
                                                 "should": [[
                                                                    "bool": [
                                                                            "filter": [
                                                                                    "term": [
                                                                                            "p18": "x"
                                                                                    ]
                                                                            ]
                                                                    ]
                                                            ], [
                                                                    "bool": [
                                                                            "filter": [
                                                                                    "term": [
                                                                                            "p17": "x"
                                                                                    ]
                                                                            ]
                                                                    ]
                                                            ]]
                                         ]
                                 ], [
                                         "bool": [
                                                 "should": [[
                                                                    "bool": [
                                                                            "filter": [
                                                                                    "term": [
                                                                                            "p18": "y"
                                                                                    ]
                                                                            ]
                                                                    ]
                                                            ], [
                                                                    "bool": [
                                                                            "filter": [
                                                                                    "term": [
                                                                                            "p17": "y"
                                                                                    ]
                                                                            ]
                                                                    ]
                                                            ]]
                                         ]
                                 ]]
                ]
        ]
    }

    def "composite property: treat unmapped fields as text, mapped keyword fields as terms"() {
        given:
        def mappings = [
                'properties': [
                        'p17': ['type': 'keyword']
                ]
        ]
        ESSettings esSettings = new ESSettings(new ESMappings(List.of(mappings)), new ESBoost([:]))
        String q = 'p16:(x y)' // p16 is a composite property, p18 is not mapped
        Node expandedTree = new QueryTree(q, disambiguate).expand(jsonLd).tree()
        Map result = ESQueryTreeBuilder.buildFrom(expandedTree, esSettings).dsl()

        def tokenQuery = { String token ->
            [
                    "bool": [
                            "should": [[
                                               "bool": [
                                                       "filter": [
                                                               "term": [
                                                                       "p17": token
                                                               ]
                                                       ]
                                               ]
                                       ], [
                                               "query_string": [
                                                       "default_operator": "AND",
                                                       "query"           : token,
                                                       "fields"          : ["p18"]
                                               ]
                                       ]]
                    ]
            ]
        }

        expect:
        result == ["bool": ["must": [tokenQuery("x"), tokenQuery("y")]]]
    }

    def "exists query"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [ "exists" : [ "field" : "p" ] ]

        where:
        q << ["p:()", "p:*"]
    }

    def "text query vs term queries"() {
        given:
        def mappings = [
                'properties': [
                        'p1'                   : ['type': 'long'],
                        'p2'                   : ['type': 'keyword'],
                        'p3.@id'               : ['type': 'keyword'],
                        'date'                 : ['type': 'date'],
                        'p9'                   : ['type': 'text', 'fields': ['keyword': ['type': 'keyword']]],
                        'year'                 : ['type': 'text'],
                        'year_4_digits_keyword': ['type': 'keyword']
                ]
        ]
        ESSettings esSettings = new ESSettings(new ESMappings(List.of(mappings)), new ESBoost([:]))
        String v = v2 ? "$v1 $connective $v2" : v1
        String q = "$p:($v)"
        String esConn = connective == 'AND' ? "must" : "should"

        Map textQuery = [
            "simple_query_string" : [
                "default_operator" : (connective),
                "query" : v2 ? "$v1 $v2" : v1,
                "fields" : [ esField ]
            ]
        ]

        Map termQueries = [
                "bool": [
                        (esConn): [[
                                           "bool": [
                                                   "filter": [
                                                           "term": [
                                                                   (esField): esTerm1
                                                           ]
                                                   ]
                                           ]
                                   ], [
                                           "bool": [
                                                   "filter": [
                                                           "term": [
                                                                   (esField): esTerm2
                                                           ]
                                                   ]
                                           ]
                                   ]]
                ]
        ]

        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == (shouldProduceTermQueries ? termQueries : textQuery)

        where:
        p      | v1                     | v2                     | connective | esField                 | esTerm1              | esTerm2              | shouldProduceTermQueries
        'p1'   | '123'                  | '4567'                 | 'AND'      | 'p1'                    | 123                  | 4567                 | true
        'p1'   | 'x'                    | 'y'                    | 'AND'      | 'p1'                    | null                 | null                 | false
        'p1'   | '123'                  | '4567'                 | 'OR'       | 'p1'                    | 123                  | 4567                 | true
        'p1'   | '"åäö"'                | null                   | 'AND'      | 'p1'                    | null                 | null                 | false
        'p2'   | 'E1'                   | 'E2'                   | 'AND'      | 'p2'                    | 'E1'                 | 'E2'                 | true
        'p2'   | "E1"                   | "E2"                   | 'OR'       | 'p2'                    | "E1"                 | 'E2'                 | true
        'p3'   | 'x'                    | 'y'                    | 'AND'      | 'p3._str'               | null                 | null                 | false
        'p3'   | '"https://id.kb.se/x"' | '"https://id.kb.se/y"' | 'AND'      | 'p3.@id'                | 'https://id.kb.se/x' | 'https://id.kb.se/y' | true
        'p3'   | '"https://id.kb.se/x"' | '"https://id.kb.se/y"' | 'OR'       | 'p3.@id'                | 'https://id.kb.se/x' | 'https://id.kb.se/y' | true
        'date' | '1999-01'              | '2000-06'              | 'OR'       | 'date'                  | '1999-01||/M'        | '2000-06||/M'        | true
        'date' | '1999-01'              | '2000-06'              | 'AND'      | 'date'                  | '1999-01||/M'        | '2000-06||/M'        | true
        'year' | '1999'                 | '2000'                 | 'OR'       | 'year_4_digits_keyword' | '1999'               | '2000'               | true
        'year' | '1999'                 | '2000'                 | 'AND'      | 'year_4_digits_keyword' | '1999'               | '2000'               | true
        'year' | '199u'                 | null                   | 'AND'      | 'year'                  | null                 | null                 | false
        'year' | '19*'                  | null                   | 'AND'      | 'year'                  | null                 | null                 | false
        'p9'   | '1234556789'           | '987654321'            | 'OR'       | 'p9.keyword'            | '1234556789'         | '987654321'          | true
        'p9'   | '1234556789'           | '987654321'            | 'AND'      | 'p9.keyword'            | '1234556789'         | '987654321'          | true
        'p9'   | '123*'                 | null                   | 'AND'      | 'p9'                    | null                 | null                 | false
    }

    def "build OR-connected free-text as per-token should clauses"() {
        given:
        Map boostSettings = [
                "field_boost": [
                        "fields": [
                                [
                                        "name": "freeTextField",
                                        "boost": 1
                                ]
                        ]
                ]
        ]
        ESSettings esSettings = new ESSettings(new ESMappings([]), new ESBoost(boostSettings))
        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "should": [[
                                           "simple_query_string": [
                                                   "default_operator": "AND",
                                                   "query"           : "x",
                                                   "fields"          : [esField]
                                           ]
                                   ], [
                                           "simple_query_string": [
                                                   "default_operator": "AND",
                                                   "query"           : "y",
                                                   "fields"          : [esField]
                                           ]
                                   ]]
                ]
        ]

        where:
        q             | esField
        'p1:(x OR y)' | 'p1'
        'p3:(x OR y)' | 'p3._str'
        'x OR y'      | 'freeTextField'
    }

    def "range query"() {
        given:
        def mappings = [
                'properties': [
                        'p1'                 : ['type': 'long'],
                        'date'               : ['type': 'date'],
                        'year_4_digits_short': ['type': 'keyword']
                ]
        ]
        ESSettings esSettings = new ESSettings(new ESMappings(List.of(mappings)), new ESBoost([:]))

        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        Map gt = [
                "bool": [
                        "filter": [
                                "range": [
                                        (esField): [
                                                "gt": esMin
                                        ]
                                ]
                        ]
                ]
        ]
        Map lt = [
                "bool": [
                        "filter": [
                                "range": [
                                        (esField): [
                                                "lt": esMax
                                        ]
                                ]
                        ]
                ]
        ]

        Map gtlt = ["bool": ["must": [gt, lt]]]

        Map expected = (esMin && esMax)
                ? gtlt
                : (esMin ? gt : lt)

        expect:
        result == expected

        where:
        q                              | esField               | esMin         | esMax
        'p1>1'                         | 'p1'                  | 1             | null
        'p1<2'                         | 'p1'                  | null          | 2
        'p1>10000 p1<2000000'          | 'p1'                  | 10000         | 2000000
        'date>2020-02'                 | 'date'                | '2020-02||/M' | null
        'date<2021-06-15'              | 'date'                | null          | '2021-06-15||/d'
        'date>2020-02 date<2021-06-15' | 'date'                | '2020-02||/M' | '2021-06-15||/d'
        'year>1850'                    | 'year_4_digits_short' | 1850          | null
        'year<1950'                    | 'year_4_digits_short' | null          | 1950
        'year>1850 year<1950'          | 'year_4_digits_short' | 1850          | 1950
    }

    def "year range query"() {
        given:
        def mappings = [
                'properties': [
                        'date'               : ['type': 'date'],
                        'year_4_digits_short': ['type': 'keyword']
                ]
        ]
        ESSettings esSettings = new ESSettings(new ESMappings(List.of(mappings)), new ESBoost([:]))

        Node queryTree = QueryTreeBuilder.buildTree(q, disambiguate)
        Map result = ESQueryTreeBuilder.buildFrom(queryTree, esSettings).dsl()

        Map ranges = [:]
        if (esMin) {
            ranges['gte'] = esMin
        }
        if (esMax) {
            ranges['lte'] = esMax
        }

        expect:
        result == [
                "bool": [
                        "filter": [
                                "range": [
                                        (esField): ranges
                                ]
                        ]
                ]
        ]

        where:
        q                | esField               | esMin      | esMax
        'date:1900-'     | 'date'                | '1900||/y' | null
        'date:-2000'     | 'date'                | null       | '2000||/y'
        'date:1900-2000' | 'date'                | '1900||/y' | '2000||/y'
        'year:1899-'     | 'year_4_digits_short' | 1899       | null
        'year:-1999'     | 'year_4_digits_short' | null       | 1999
        'year:1899-1999' | 'year_4_digits_short' | 1899       | 1999
    }

    def "like query"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'p4~"https://id.kb.se/X"'
        Condition likeCondition = (Condition) QueryTreeBuilder.buildTree(q, disambiguate)
        ((Link) likeCondition.value()).setSearchNeedle("a b c")
        Map<String, Object> result = ESQueryTreeBuilder.buildFrom(likeCondition, esSettings).dsl()

        expect:
        result == [
                "bool": [
                        "should": [[
                                           "constant_score": [
                                                   "filter": [
                                                           "bool": [
                                                                   "filter": [
                                                                           "term": [
                                                                                   "p4.@id": "https://id.kb.se/X"
                                                                           ]
                                                                   ]
                                                           ]
                                                   ],
                                                   "boost" : 50000.0
                                           ]
                                   ], [
                                           "bool": [
                                                   "must": [[
                                                                    "simple_query_string": [
                                                                            "default_operator": "AND",
                                                                            "query"           : "\"a\" \"b\" \"c\"",
                                                                            "fields"          : ["p4._str"]
                                                                    ]
                                                            ], [
                                                                    "bool": [
                                                                            "must_not": [
                                                                                    "bool": [
                                                                                            "filter": [
                                                                                                    "term": [
                                                                                                            "p4.@id": "https://id.kb.se/X"
                                                                                                    ]
                                                                                            ]
                                                                                    ]
                                                                            ]
                                                                    ]
                                                            ]]
                                           ]
                                   ]]
                ]
        ]
    }

    def "nested like query"() {
        given:
        ESSettings esSettings = new ESSettings(esMappings, new ESBoost([:]))
        String q = 'p3~"https://id.kb.se/X"'
        Condition likeCondition = (Condition) QueryTreeBuilder.buildTree(q, disambiguate)
        ((Link) likeCondition.value()).setSearchNeedle("a b c")
        Map<String, Object> result = ESQueryTreeBuilder.buildFrom(likeCondition, esSettings).dsl()

        expect:
        result == [
                "nested": [
                        "ignore_unmapped": true,
                        "path"           : "p3",
                        "query"          : [
                                "bool": [
                                        "should": [[
                                                           "constant_score": [
                                                                   "filter": [
                                                                           "bool": [
                                                                                   "filter": [
                                                                                           "term": [
                                                                                                   "p3.@id": "https://id.kb.se/X"
                                                                                           ]
                                                                                   ]
                                                                           ]
                                                                   ],
                                                                   "boost" : 50000.0
                                                           ]
                                                   ], [
                                                           "bool": [
                                                                   "must": [[
                                                                                    "simple_query_string": [
                                                                                            "default_operator": "AND",
                                                                                            "query"           : "\"a\" \"b\" \"c\"",
                                                                                            "fields"          : ["p3._str"]
                                                                                    ]
                                                                            ], [
                                                                                    "bool": [
                                                                                            "must_not": [
                                                                                                    "exists": [
                                                                                                            "field": "p3.@id"
                                                                                                    ]
                                                                                            ]
                                                                                    ]
                                                                            ]]
                                                           ]
                                                   ]]
                                ]
                        ]
                ]
        ]
    }

    def "isSimple"() {
        expect:
        ESQueryTreeBuilder.isSimple(query) == result

        where:
        query       | result
        "Hästar"    | true
        "Häst*"     | true
        "H*star"    | false
        "*star"     | false
        "Häst?"     | true // don't treat ? as wildcard when last char in word. (e.g. pasted titles)
        "Häst? abc" | true // don't treat ? as wildcard when last char in word. (e.g. pasted titles)
        "Häst? Ko?" | true // don't treat ? as wildcard when last char in word. (e.g. pasted titles)
        "Häst\\?"   | false
        "H?star"    | false
        "H?star?"   | false
        "H*star?"   | false
        "?ästar"    | false
        'Это дом'   | true
        'Это д?м'   | false
        'վիրված'    | true
        'վիրվ?ած'   | false
    }

    def "escape"() {
        expect:
        new ESNode.QueryString(query, ESNode.MultiMatchType.most_fields).query() == result

        where:
        query          | result
        "H*star"       | "H*star"
        "Häst\\?"      | "Häst?"
        "*star"        | "*star"
        "Häs^tak"      | "Häs\\^tak"
        "hyp-hen -not" | "hyp\\-hen -not"
        "-not"         | "-not"
    }
}
