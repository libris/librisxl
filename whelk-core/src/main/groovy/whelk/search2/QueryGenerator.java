package whelk.search2;

import org.slf4j.LoggerFactory;
import org.slf4j.Logger;
import whelk.JsonLd;
import whelk.Whelk;
import whelk.exception.InvalidQueryException;

import whelk.search2.querytree.node.Condition;
import whelk.search2.querytree.value.FreeText;
import whelk.search2.querytree.selector.Key;
import whelk.search2.querytree.node.Node;
import whelk.search2.querytree.value.Token;

import whelk.util.DocumentUtil;
import whelk.util.FresnelUtil;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static whelk.JsonLd.ID_KEY;
import static whelk.JsonLd.REVERSE_KEY;
import static whelk.JsonLd.THING_KEY;
import static whelk.JsonLd.WORK_KEY;
import static whelk.JsonLd.asList;

/*
    TODO
    We will have to revisit how we generate queries.
    Replace this whole hard-coded structure
     */
public class QueryGenerator {
    private static final Logger log = LoggerFactory.getLogger(QueryGenerator.class);

    private static final List<List<Object>> PATHS = List.of(
            List.of(THING_KEY, "classification", "*"),
            List.of(THING_KEY, WORK_KEY, "classification", "*"),
            List.of(THING_KEY, "subject", "*"),
            List.of(THING_KEY, WORK_KEY, "subject", "*"),
            List.of(THING_KEY, "keyword", "*"),
            List.of(THING_KEY, WORK_KEY, "keyword", "*"),
            List.of(THING_KEY, "publication", "*", "agent"),
            List.of(THING_KEY, REVERSE_KEY, WORK_KEY, "*", "publication", "*", "agent")
    );

    private static final List<List<Object>> SWEPUB_PATHS = List.of(
            List.of(THING_KEY, "keyword", "*"),
            List.of(THING_KEY, WORK_KEY, "keyword", "*"),
            List.of(THING_KEY, "publication", "*", "agent"),
            List.of(THING_KEY, REVERSE_KEY, WORK_KEY, "*", "publication", "*", "agent"),
            List.of(THING_KEY, "swepub:funder"),
            List.of(THING_KEY, REVERSE_KEY, WORK_KEY, "swepub:funder"),
            List.of(THING_KEY, "isPartOf"),
            List.of(THING_KEY, REVERSE_KEY, WORK_KEY, "isPartOf"),
            List.of(THING_KEY, "contribution", "*", "agent"),
            List.of(THING_KEY, WORK_KEY, "contribution", "*", "agent")
    );

    // TODO: from vocab
    private static final Map<String, String> PATH_TO_SHORTHAND = Map.of(
            "publication.agent", "publisher",
            "contribution.agent", "contributor"
    );

    public static void insertFindLinksOnBlankNodes(Object data, Whelk whelk) {
        try {
            _insertFindLinksOnBlankNodes(data, whelk);
        } catch (Exception e) {
            var id = DocumentUtil.getAtPath(data, List.of(JsonLd.ID_KEY));
            log.error("Failed to insert queries for {}", id, e);
        }
    }

    private static void _insertFindLinksOnBlankNodes(Object data, Whelk whelk) {
        var isSwepub = ((String) DocumentUtil.getAtPath(data, List.of(THING_KEY, ID_KEY), ""))
                .startsWith("https://swepub.kb.se/");

        var paths = isSwepub ? SWEPUB_PATHS : PATHS;

        for (var path : paths) {
            var nodes = DocumentUtil.getAtPath(data, path, Collections.emptyList());

            if (nodes instanceof List<?> l) {
                for (var value : l) {
                    if (value instanceof Map<?, ?> map) {
                        var node = QueryUtil.castToStringObjectMap(map);
                        if (isBlank(node)) {
                            insert(path, node, whelk);
                        }
                    }
                }
            }
        }

        var mainEntity = DocumentUtil.getAtPath(data, List.of(THING_KEY), null);
        if (mainEntity == null) {
            return;
        }

        DocumentUtil.traverse(mainEntity, (value, path) -> {
            if (path != null && path.size() > 1 && value instanceof Map<?,?> map) {
                var node = QueryUtil.castToStringObjectMap(map);
                if (node.containsKey(JsonLd.TYPE_KEY)) {
                    var t = node.get(JsonLd.TYPE_KEY);
                    if (t instanceof String type) {
                        if (type.equals("ISSN") && !"identifiedBy".equals(path.getFirst()) && !isSwepub) {
                            if (node.containsKey("value") && node.get("value") instanceof String issn) {
                                insert(new Condition(toKey("identifier"), Operator.EQUALS, scopedFreeText(issn)), node);
                            }
                        }
                        else if (type.equals("Record") && path.contains("describedBy") &&!isSwepub) {
                            if (node.containsKey("controlNumber") && node.get("controlNumber") instanceof String controlNumber) {
                                insert(new Condition(toKey("controlNumber"), Operator.EQUALS, scopedFreeText(controlNumber)), node);
                            }
                        }
                        else if (type.equals("SeriesMembership")) {
                            if (node.containsKey("seriesStatement")) {
                                List<?> statements = asList(node.get("seriesStatement"));
                                node.put("seriesStatement", statements.stream()
                                        .map(statement -> {
                                            if (!(statement instanceof String s)) {
                                                return statement;
                                            }
                                            
                                            var v  = new HashMap<String, Object>();
                                            v.put(JsonLd.TYPE_KEY, "_Value");
                                            v.put("label", s);
                                            insert(
                                                    new Condition(toKey("seriesMembership"), Operator.EQUALS, scopedFreeText(s)),
                                                    QueryUtil.castToStringObjectMap(v)
                                            );
                                            return v;
                                        }).toList());
                            }
                        }
                        else if (type.equals("Title") && path.contains("inSeries") && node.containsKey("mainTitle")) {
                            var title = String.valueOf(node.get("mainTitle"));
                            insert(
                                    new Condition(toKey("seriesMembership"), Operator.EQUALS, scopedFreeText(title)),
                                    node
                            );
                        }
                    }
                }
            }

            return DocumentUtil.NOP;
        });
    }

    private static void insert(List<Object> path, Map<String, Object> node, Whelk whelk) {
        var qKey = toQueryKey(path, whelk.jsonld);

        var text = whelk.getFresnelUtil().asString(node, FresnelUtil.Lenses.SEARCH_NEEDLE);
        if (text.isBlank()) {
            return;
        }

        var q = qKey.isEmpty()
                ? new FreeText(text).asNode()
                : new Condition(toKey(PATH_TO_SHORTHAND.getOrDefault(qKey, qKey)), Operator.EQUALS, scopedFreeText(text));

        insert(q, node);
    }

    private static void insert(Node query, Map<String, Object> node) {
        try {
            var url = QueryUtil.makeViewFindUrl(query.toQueryString(), new QueryParams(Collections.emptyMap()));
            node.put("_find", Map.of(
                    JsonLd.TYPE_KEY, "_Query",
                    JsonLd.ID_KEY, url
            ));
        } catch (InvalidQueryException e) {
            throw new RuntimeException(e);
        }
    }

    private static String toQueryKey(List<Object> docPath, JsonLd jsonLd) {
        return docPath.stream()
                .filter(s -> !THING_KEY.equals(s))
                .filter(s -> !(s instanceof Number))
                .filter(s -> !"*".equals(s))
                .filter(s -> !JsonLd.REVERSE_KEY.equals(s))
                .map(String::valueOf)
                .filter(s -> !jsonLd.isIntegral(s))
                .collect(Collectors.joining("."));
    }

    private static Key.UnrecognizedKey toKey(String s) {
        return new Key.UnrecognizedKey(new Token.Raw(s, 0));
    }

    private static FreeText scopedFreeText(String s) {
        var tokens = Arrays.stream(s.split("\\s")).map(t -> (Token) new Token.Raw(t)).toList();
        return new FreeText(tokens, Query.Connective.AND);
    }

    private static boolean isBlank(Map<String, Object> node) {
        return !node.containsKey(JsonLd.ID_KEY)
                && node.containsKey(JsonLd.TYPE_KEY);
    }
}
