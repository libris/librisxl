package whelk.search2.esquery;

import whelk.search.QueryDateTime;
import whelk.search2.Operator;
import whelk.search2.Query;
import whelk.search2.QueryUtil;
import whelk.search2.querytree.node.And;
import whelk.search2.querytree.node.Group;
import whelk.search2.querytree.selector.Selector;
import whelk.search2.querytree.value.Any;
import whelk.search2.querytree.node.Condition;
import whelk.search2.querytree.value.DateTime;
import whelk.search2.querytree.node.FilterAlias;
import whelk.search2.querytree.value.FreeText;
import whelk.search2.querytree.value.InvalidValue;
import whelk.search2.querytree.value.Link;
import whelk.search2.querytree.node.Node;
import whelk.search2.querytree.node.Not;
import whelk.search2.querytree.node.Or;
import whelk.search2.querytree.QueryTree;
import whelk.search2.querytree.value.Term;
import whelk.search2.querytree.value.Token;
import whelk.search2.querytree.value.Value;
import whelk.search2.querytree.value.VocabTerm;
import whelk.search2.querytree.value.YearRange;
import whelk.util.Unicode;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static whelk.JsonLd.ID_KEY;
import static whelk.JsonLd.SEARCH_KEY;
import static whelk.search2.esquery.ESMappings.FOUR_DIGITS_KEYWORD_SUFFIX;
import static whelk.search2.esquery.ESMappings.FOUR_DIGITS_SHORT_SUFFIX;
import static whelk.search2.esquery.ESMappings.KEYWORD;
import static whelk.search2.QueryUtil.quote;
import static whelk.search2.esquery.ESNode.MultiMatchType.cross_fields;
import static whelk.search2.esquery.ESNode.MultiMatchType.most_fields;

public class ESQueryTreeBuilder {
    private enum OwlPropertyType {
        OBJECT_PROPERTY, DATATYPE_PROPERTY;

        static OwlPropertyType of(Selector selector) {
            return selector.isObjectProperty() ? OwlPropertyType.OBJECT_PROPERTY : OwlPropertyType.DATATYPE_PROPERTY;
        }
    }

    public static ESNode buildFrom(Node queryTreeNode, ESSettings settings) {
        return switch (queryTreeNode) {
            case Condition c -> buildFromCondition(c, settings);
            case FilterAlias fa -> buildFrom(fa.getParsed(), settings);
            case And and -> buildFromAnd(and, settings);
            case Or or -> buildFromOr(or, settings);
            case Not not -> buildFromNot(not, settings);
        };
    }

    private static ESNode buildFromNot(Not not, ESSettings esSettings) {
        return new ESNode.MustNot(buildFrom(not.node(), esSettings));
    }

    private static ESNode buildFromOr(Or or, ESSettings esSettings) {
        if (or instanceof QueryTree.ExpandedTree.DerivedOr derivedOr) {
            return buildFromDerivedOr(derivedOr, esSettings);
        }

        List<ESNode> subQueries = buildChildren(or, esSettings);
        return factorOutNested(new ESNode.Should(subQueries));
    }

    private static ESNode buildFromDerivedOr(QueryTree.ExpandedTree.DerivedOr derivedOr, ESSettings esSettings) {
        Condition origCondition = derivedOr.originalCondition();
        Selector s = origCondition.selector();
        Value v = origCondition.value();

        boolean shouldCombineFields = s.isComposite() && v instanceof FreeText;

        if (shouldCombineFields) {
            List<Node> other = new ArrayList<>();
            List<Condition> conditions = new ArrayList<>();

            for (Node n : derivedOr.children()) {
                if (n instanceof Condition c && c.value().equals(v)) {
                    conditions.add(c);
                } else {
                    other.add(n);
                }
            }

            List<ESNode> subQueries = other.stream()
                    .map(n -> buildFrom(n, esSettings))
                    .collect(Collectors.toList());

            subQueries.addAll(buildCombinedFields(conditions, (FreeText) v, esSettings, OwlPropertyType.of(s)));

            return subQueries.size() == 1
                    ? subQueries.getFirst()
                    : factorOutNested(new ESNode.DisMax(subQueries));
        }

        List<ESNode> subQueries = buildChildren(derivedOr, esSettings);
        return factorOutNested(new ESNode.DisMax(subQueries));
    }

    private static List<ESNode> buildCombinedFields(List<Condition> conditions, FreeText ft, ESSettings esSettings, OwlPropertyType owlPropertyType) {
        Map<String, Condition> fieldToCondition = new LinkedHashMap<>();
        conditions.forEach(c -> fieldToCondition.put(c.esField(), c));

        Map<Optional<String>, List<String>> fieldsGroupedByNestedStem = fieldToCondition.keySet()
                .stream()
                .collect(Collectors.groupingBy(f -> getNestedStem(f, esSettings.mappings())));

        List<ESNode> result = new ArrayList<>();

        fieldsGroupedByNestedStem.forEach((stem, fields) -> {
            ESNode query = buildFieldedQuery(fields, ft, esSettings, owlPropertyType, cross_fields);

            if (fields.stream().map(fieldToCondition::get).anyMatch(Condition::isFlaggedForPostFilter)) {
                query = new ESNode.PostFilter(query);
            }

            if (stem.isEmpty()) {
                result.add(query);
            } else {
                boolean includeInParent = esSettings.mappings().isNestedIncludeInParentField(stem.get());
                ESNode.NestedStem nestedStem = new ESNode.NestedStem(stem.get(), includeInParent);
                Set<ESNode.NestedField> nestedFields = fields.stream()
                        .map(f -> {
                            Condition condition = fieldToCondition.get(f);
                            boolean isRepeatable = condition.selector().isLdSetContainer();
                            return new ESNode.NestedField(f, isRepeatable, condition.operator());
                        })
                        .collect(Collectors.toSet());
                result.add(new ESNode.Nested(query, nestedStem, nestedFields));
            }
        });

        return result;
    }

    private static List<ESNode> buildChildren(Group group, ESSettings esSettings) {
        return group.children().stream()
                .map(child -> buildFrom(child, esSettings))
                .toList();
    }

    private static ESNode factorOutNested(ESNode.Disjunction dis) {
        boolean allSubQueriesAreNested = dis.subQueries().stream().allMatch(ESNode.Nested.class::isInstance);
        if (!allSubQueriesAreNested) {
            return dis;
        }

        List<ESNode.Nested> nestedSubQueries = dis.subQueries().stream()
                .map(ESNode.Nested.class::cast)
                .toList();

        boolean differentStems = nestedSubQueries.stream().map(ESNode.Nested::stem).distinct().count() > 1;
        if (differentStems) {
            return dis;
        }

        List<ESNode> subQueriesAsNonNested = nestedSubQueries.stream()
                .map(ESNode.Nested::query)
                .toList();
        ESNode.NestedStem stem = nestedSubQueries.getFirst().stem();
        Set<ESNode.NestedField> nestedFields = nestedSubQueries.stream()
                .map(ESNode.Nested::fields)
                .flatMap(Collection::stream)
                .collect(Collectors.toSet());

        return new ESNode.Nested(dis.withSubQueries(subQueriesAsNonNested), stem, nestedFields);
    }

    private static ESNode buildFromAnd(And and, ESSettings esSettings) {
        List<ESNode> subQueries = buildChildren(and, esSettings);
        ESNode.Must must = new ESNode.Must(subQueries);
        return groupNested(must);
    }

    // FIXME
    private static final Pattern LIBRARY_OR_ORG_FIELD =
            Pattern.compile("@reverse\\.itemOf\\.heldBy\\.(isPartOf\\.)?(@id|_str)$");

    private static ESNode groupNested(ESNode.Must must) {
        List<ESNode> subQueries = new ArrayList<>();

        AtomicReference<ESNode.NestedStem> currentNestedStem = new AtomicReference<>();
        List<ESNode.Nested> currentGroup = new ArrayList<>();

        Runnable collectNested = () -> {
            if (currentGroup.size() == 1) {
                subQueries.add(currentGroup.getFirst());
            }
            else if (currentGroup.size() > 1){
                List<ESNode> subQueriesAsNonNested = currentGroup.stream()
                        .map(ESNode.Nested::query)
                        .toList();
                Set<ESNode.NestedField> nestedFields = currentGroup.stream()
                        .map(ESNode.Nested::fields)
                        .flatMap(Collection::stream)
                        .collect(Collectors.toSet());
                ESNode.Nested outerNested = new ESNode.Nested(new ESNode.Must(subQueriesAsNonNested),
                        currentNestedStem.get(),
                        nestedFields);
                subQueries.add(outerNested);
            }

            currentNestedStem.set(null);
            currentGroup.clear();
        };

        Predicate<ESNode.Nested> isCompatibleWithCurrentGroup = n -> {
            ESNode.NestedStem stem = n.stem();
            Set<ESNode.NestedField> fields = n.fields();
            Set<ESNode.NestedField> currentFields = currentGroup.stream()
                    .map(ESNode.Nested::fields)
                    .flatMap(Set::stream)
                    .collect(Collectors.toSet());

            Supplier<Boolean> noRepeatedNonRepeatableField = () -> fields.stream()
                    .noneMatch(f -> !f.isRepeatable()
                            && !f.operator().isRange() // Allow repeated range queries on same non-repeatable field
                            && currentFields.contains(f));

            // FIXME: Temporary check to avoid libraries and library organizations being grouped as nested
            // Compare the new clause against the current group rather than counting fields over both combined,
            // since a single clause may itself cover both alternatives (e.g. a non-coerced library value
            // expanded to heldBy OR heldBy.isPartOf), which must not prevent grouping with other item conditions.
            Function<Set<ESNode.NestedField>, Set<String>> libraryOrOrgFields = fs -> fs.stream()
                    .map(ESNode.NestedField::field)
                    .filter(f -> LIBRARY_OR_ORG_FIELD.matcher(f).find())
                    .collect(Collectors.toSet());
            Supplier<Boolean> isMixOfLibraryAndLibraryOrganization = () -> {
                Set<String> newLibOrOrg = libraryOrOrgFields.apply(fields);
                Set<String> currentLibOrOrg = libraryOrOrgFields.apply(currentFields);
                return !newLibOrOrg.isEmpty() && !currentLibOrOrg.isEmpty() && !newLibOrOrg.equals(currentLibOrOrg);
            };

            return stem.equals(currentNestedStem.get())
                    && noRepeatedNonRepeatableField.get()
                    && !isMixOfLibraryAndLibraryOrganization.get();
        };

        for (ESNode subQuery : must.subQueries()) {
            if (subQuery instanceof ESNode.Nested nested) {
                if (isCompatibleWithCurrentGroup.test(nested)) {
                    currentGroup.add(nested);
                } else {
                    // Collect previous group
                    collectNested.run();
                    // Then begin new group
                    currentNestedStem.set(nested.stem());
                    currentGroup.add(nested);
                }
            } else if (subQuery instanceof ESNode.MustNot(ESNode.Nested nested)
                    // A must_not(nested(...)) clause may only join an existing nested group if that group
                    // already contains a "positive" nested clause for the same path.
                    && isCompatibleWithCurrentGroup.test(nested)) {
                // Move the negation inside the nested query so it can be grouped with the existing nested clauses
                ESNode.MustNot nonNested = new ESNode.MustNot(nested.query());
                ESNode.Nested outerNested = new ESNode.Nested(nonNested, nested.stem(), Set.of());
                currentGroup.add(outerNested);
            } else {
                // A non-nested sub-query works as a separator for nested groups
                collectNested.run(); // Collect previous group
                subQueries.add(subQuery);
            }
        }

        collectNested.run();

        return subQueries.size() == 1
                ? subQueries.getFirst()
                : new ESNode.Must(subQueries);
    }

    private static ESNode buildFromCondition(Condition c, ESSettings esSettings) {
        if (c.isAnyQuery()) {
            return new ESNode.MatchAll();
        }
        if (c.isTextQuery()) {
            return buildFromFreeText(c.freeTextValue(), esSettings.boost());
        }

        String f = c.esField();
        Operator op = c.operator();
        Value v = c.value();

        ESNode query = switch (v) {
            case Any ignored -> new ESNode.Exists(f);
            case DateTime dateTime -> buildFromDateTimeValue(f, op, dateTime, esSettings);
            case FreeText freeText -> buildFromFreeTextValue(f, op, freeText, esSettings, OwlPropertyType.of(c.selector()));
            case InvalidValue ignored -> new ESNode.MatchNone();
            case Link link -> buildFromLinkValue(f, op, link, esSettings);
            case VocabTerm vocabTerm -> new ESNode.TermQuery(f, vocabTerm.jsonForm());
            case Term term -> new ESNode.TermQuery(f, term.term());
            case YearRange yearRange -> buildFromYearRangeValue(f, op, yearRange, esSettings);
        };

        if (c.isFlaggedForPostFilter()) {
            query = new ESNode.PostFilter(query);
        }

        ESMappings esMappings = esSettings.mappings();

        Optional<String> stem = getNestedStem(f, esMappings);
        if (stem.isPresent()) {
            boolean includeInParent = esMappings.isNestedIncludeInParentField(stem.get());
            boolean isRepeatable = c.selector().isLdSetContainer();
            ESNode.NestedStem nestedStem = new ESNode.NestedStem(stem.get(), includeInParent);
            ESNode.NestedField nestedField = new ESNode.NestedField(f, isRepeatable, op);
            return new ESNode.Nested(query, nestedStem, Set.of(nestedField));
        }

        return query;
    }

    private static ESNode buildFromFreeText(FreeText ft, ESBoost esBoost) {
        return buildTextQuery(ft, esBoost.freeTextFields(), esBoost.freeTextQuerySettings(), most_fields);
    }

    private static ESNode buildFromDateTimeValue(String field, Operator operator, DateTime dateTime, ESSettings esSettings) {
        if (esSettings.mappings().isDateTypeField(field)) {
            return switch (operator) {
                case EQUALS -> new ESNode.TermQuery(field, dateTime.dateTime().toElasticDateString());
                case GREATER_THAN, LESS_THAN, LESS_THAN_OR_EQUALS, GREATER_THAN_OR_EQUALS -> new ESNode.RangeQuery(field, Map.of(operator, dateTime.dateTime().toElasticDateString()));
                case LIKE -> new ESNode.MatchNone(); // Makes no sense
            };
        }
        return buildFromFreeTextValue(field, operator, new FreeText(dateTime.toString()), esSettings, OwlPropertyType.DATATYPE_PROPERTY);
    }

    private static ESNode buildFromFreeTextValue(String field, Operator operator, FreeText ft, ESSettings esSettings, OwlPropertyType owlPropertyType) {
        return switch (operator) {
            case EQUALS, LIKE ->
                    buildFieldedQuery(List.of(field), ft, esSettings, owlPropertyType, most_fields);
            case LESS_THAN, GREATER_THAN, LESS_THAN_OR_EQUALS, GREATER_THAN_OR_EQUALS ->
                    buildRangeQuery(field, operator, ft, esSettings.mappings());
        };
    }

    private static ESNode buildFromLinkValue(String field, Operator operator, Link link, ESSettings esSettings) {
        return operator == Operator.LIKE && !"".equals(link.getNeedle())
                ? buildWithNeedle(field, link, esSettings.mappings())
                : new ESNode.TermQuery(field, link.jsonForm());
    }

    private static ESNode buildWithNeedle(String field, Link link, ESMappings esMappings) {
        String needle = Arrays.stream(link.getNeedle().split("\\s"))
                .map(QueryUtil::quote)
                .collect(Collectors.joining(" "));

        String strField = field.replace(ID_KEY, SEARCH_KEY);

        ESNode idQuery = new ESNode.TermQuery(field, link.jsonForm());
        ESNode textQuery = ESNode.TextQuery.simpleUnboostedQuery(needle, strField);

        ESNode notLinked = isNested(field, esMappings)
                ? new ESNode.MustNot(new ESNode.Exists(field))
                : new ESNode.MustNot(idQuery);
        ESNode.Must blankQuery = new ESNode.Must(List.of(textQuery, notLinked));

        float linkedBeforeBlank = 50_000f;
        ESNode boostedIdQuery = new ESNode.ConstantScore(idQuery, linkedBeforeBlank);

        return new ESNode.Should(List.of(boostedIdQuery, blankQuery));
    }

    private static ESNode buildFromYearRangeValue(String field, Operator operator, YearRange yearRange, ESSettings esSettings) {
        if (operator == Operator.EQUALS) {
            if (esSettings.mappings().hasFourDigitsShortField(field)) {
                return buildFromYearRangeValue(field + FOUR_DIGITS_SHORT_SUFFIX, yearRange, Integer::parseInt);
            } else if (esSettings.mappings().isDateTypeField(field)) {
                return buildFromYearRangeValue(field, yearRange, v -> QueryDateTime.parse(v).toElasticDateString());
            } else {
                return buildFieldedDatatypeQuery(List.of(field), new FreeText(yearRange.toString()), esSettings, most_fields);
            }
        }

        return new ESNode.MatchNone(); // Makes no sense
    }

    private static ESNode buildFromYearRangeValue(String field, YearRange yearRange, Function<String, Object> parseLimit) {
        Map<Operator, Object> rangeMap = new HashMap<>();

        if (!yearRange.min().isEmpty()) {
            rangeMap.put(Operator.GREATER_THAN_OR_EQUALS, parseLimit.apply(yearRange.min()));
        }
        if (!yearRange.max().isEmpty()) {
            rangeMap.put(Operator.LESS_THAN_OR_EQUALS, parseLimit.apply(yearRange.max()));
        }

        return new ESNode.RangeQuery(field, rangeMap);
    }

    private static ESNode buildFieldedQuery(List<String> fields, FreeText ft, ESSettings esSettings,
                                            OwlPropertyType owlPropertyType, ESNode.MultiMatchType matchType) {
        return switch (owlPropertyType) {
            case OBJECT_PROPERTY -> buildFieldedTextQuery(fields, ft, esSettings.boost().fieldedQuerySettings(), matchType);
            case DATATYPE_PROPERTY -> buildFieldedDatatypeQuery(fields, ft, esSettings, matchType);
        };
    }

    private static ESNode buildFieldedDatatypeQuery(List<String> fields, FreeText ft, ESSettings esSettings,
                                                     ESNode.MultiMatchType matchType) {
        ESMappings mappings = esSettings.mappings();

        // Known placeholder values (0000, 9999) are excluded from 4-digit fields to prevent them from being treated as valid years in sorting and aggregations.
        Predicate<String> isFourDigitsFieldValue = s -> s.length() == 4 && !s.equals("0000") && !s.equals("9999");

        List<ESNode> perTokenQueries = new ArrayList<>();

        for (Token t : ft.tokens()) {
            String s = t.value();
            List<String> finalFields = new ArrayList<>();

            for (String field : fields) {
                if (mappings.hasFourDigitsKeywordField(field) && t.isDigits() && isFourDigitsFieldValue.test(s)) {
                    finalFields.add(field + FOUR_DIGITS_KEYWORD_SUFFIX);
                } else if (mappings.isKeywordTypeField(field)) {
                    finalFields.add(field);
                } else if (mappings.hasKeywordSubfield(field) && !isMaskedOrTruncated(s)) {
                    finalFields.add(String.format("%s.%s", field, KEYWORD));
                } else if (mappings.isLongTypeField(field) && t.isDigits()) {
                    finalFields.add(field);
                } else {
                    // The field/token combination has no special significance,
                    // so treat the entire expression as a text query rather than
                    // generating individual term queries for each token.
                    return buildFieldedTextQuery(fields, ft, esSettings.boost().fieldedQuerySettings(), matchType);
                }
            }

            List<ESNode> perFieldTermQueries = new ArrayList<>();

            for (String f : finalFields) {
                var v = mappings.isLongTypeField(f)
                        ? Long.parseLong(s)
                        : (Unicode.looksLikeIsbn(s) ? s.replace("-", "") : s);
                perFieldTermQueries.add(new ESNode.TermQuery(f, v));
            }

            perTokenQueries.add(perFieldTermQueries.size() == 1
                    ? perFieldTermQueries.getFirst()
                    : new ESNode.Should(perFieldTermQueries));
        }

        if (perTokenQueries.size() == 1) {
            return perTokenQueries.getFirst();
        }

        return switch (ft.connective()) {
            case OR -> new ESNode.Should(perTokenQueries);
            case AND -> new ESNode.Must(perTokenQueries);
        };
    }

    private static ESNode buildFieldedTextQuery(String fieldName, FreeText ft, ESBoost.FieldedQuerySettings boostSettings) {
        return buildFieldedTextQuery(List.of(fieldName), ft, boostSettings, most_fields);
    }

    private static ESNode buildFieldedTextQuery(List<String> fieldNames, FreeText ft, ESBoost.FieldedQuerySettings boostSettings,
                                                 ESNode.MultiMatchType matchType) {
        List<ESBoost.Field> fields = fieldNames.stream()
                .map(f -> new ESBoost.Field(f, boostSettings.defaultBoostFactor()))
                .toList();
        return buildTextQuery(ft, fields, boostSettings, matchType);
    }

    private static ESNode buildTextQuery(FreeText ft, List<ESBoost.Field> fields, ESBoost.TextQuerySettings boostSettings,
                                          ESNode.MultiMatchType matchType) {
        if (Query.Connective.OR.equals(ft.connective())) {
            List<ESNode> perTokenQueries = ft.tokens().stream()
                    .map(FreeText::new)
                    .map(freeText -> buildTextQuery(freeText, fields, boostSettings, matchType))
                    .toList();
            return new ESNode.Should(perTokenQueries);
        }

        String s = ft.toEsString();
        s = Unicode.normalizeForSearch(s);

        // TODO search for original string OR stripped string?
        if (Unicode.looksLikeIsbn(s) && s.contains("-")) {
            s = s.replace("-", "");
        }

        ESNode.TextQueryMode textQueryMode = chooseTextQueryMode(s, matchType);

        ESNode.TextQuery baseQuery = new ESNode.TextQuery(textQueryMode, fields, boostSettings);

        if (boostSettings.boostPhrase()) {
            return buildWithPhraseBoost(baseQuery, ft.tokens());
        }

        return buildWithNormalizers(baseQuery);
    }

    private static ESNode buildRangeQuery(String field, Operator op, FreeText ft, ESMappings esMappings) {
        if (ft.isRangeOpCompatible() && esMappings.isRangeQueryCompatible(field)) {
            String digitsField = esMappings.hasFourDigitsShortField(field)
                    ? field + FOUR_DIGITS_SHORT_SUFFIX
                    : field;
            long limit = Long.parseLong(ft.toEsString());
            return new ESNode.RangeQuery(digitsField, Map.of(op, limit));
        }
        return new ESNode.MatchNone();
    }

    private static ESNode buildWithNormalizers(ESNode.TextQuery query) {
        List<ESBoost.Field> fields = query.boostFields();
        List<ESBoost.ScriptScoreNormalizer> normalizers = collectNormalizers(fields);

        if (normalizers.isEmpty()) {
            return query;
        }

        List<ESNode> queries = new ArrayList<>();

        normalizers.forEach(n -> {
            // Apply each normalizer in its own query clause.
            // Other fields are included for matching but excluded from scoring.
            List<ESBoost.Field> scoreFromNormalizedFieldsOnly = fields.stream()
                    .map(f -> n.equals(f.normalizer()) ? f : ESBoost.Field.nonScoring(f.name()))
                    .toList();

            ESNode.TextQuery tq = query.withFields(scoreFromNormalizedFieldsOnly);
            ESNode.Script script = getScript(query, n);

            queries.add(new ESNode.ScriptScore(tq, script));
        });

        // Add a clause where normalized fields do not contribute to the score,
        // because they are scored by their respective clauses above.
        List<ESBoost.Field> noScoreFromNormalizedFields = fields.stream()
                .map(f -> f.normalizer() != null ? ESBoost.Field.nonScoring(f.name()) : f)
                .toList();
        queries.add(query.withFields(noScoreFromNormalizedFields));

        return queries.size() == 1 ? queries.getFirst() : new ESNode.Should(queries);
    }

    private static ESNode buildWithPhraseBoost(ESNode.TextQuery baseQuery, List<Token> tokens) {
        List<String> simplePhrases = getSimplePhrases(tokens);

        if (simplePhrases.isEmpty()) {
            return buildWithNormalizers(baseQuery);
        }

        ESBoost.TextQuerySettings settings = baseQuery.settings();

        int divisor = settings.phraseBoostDivisor();
        List<ESBoost.Field> dividedBoosts = baseQuery.boostFields()
                .stream()
                .map(f -> f.withBoost(f.boost() / divisor))
                .toList();

        List<ESNode> phraseQueries = simplePhrases.stream()
                .map(s -> new ESNode.QueryString(s, baseQuery.query().multiMatchType())) // We can't use simple_query_string for phrase query
                .map(qs -> new ESNode.TextQuery(qs, dividedBoosts, settings))
                .map(ESNode.class::cast)
                .toList();

        return new ESNode.MustWithShould(List.of(buildWithNormalizers(baseQuery)), phraseQueries);
    }

    private static List<ESBoost.ScriptScoreNormalizer> collectNormalizers(List<ESBoost.Field> fields) {
        return fields.stream()
                .map(ESBoost.Field::normalizer)
                .filter(Objects::nonNull)
                .distinct()
                .toList();
    }

    private static List<String> getSimplePhrases(List<Token> tokens) {
        List<String> simplePhrases = new ArrayList<>();
        List<String> currentSimpleSequence = new ArrayList<>();

        for (int i = 0; i < tokens.size(); i++) {
            Token token = tokens.get(i);
            if (!token.isQuoted() && !isMaskedOrTruncated(token.value())) {
                currentSimpleSequence.add(token.value());
            } else {
                if (currentSimpleSequence.size() > 1) {
                    simplePhrases.add(quote(String.join(" ", currentSimpleSequence)));
                }
                currentSimpleSequence.clear();
            }
            if (i == tokens.size() - 1 && currentSimpleSequence.size() > 1) {
                simplePhrases.add(quote(String.join(" ", currentSimpleSequence)));
            }
        }

        return simplePhrases;
    }

    private static ESNode.Script getScript(ESNode.TextQuery query, ESBoost.ScriptScoreNormalizer n) {
        String source = n.applyIf() == null ? n.function() : String.format("%s ? %s : _score", n.applyIf(), n.function());
        Map<String, Object> params = new HashMap<>();
        if ("length_normalizer".equals(n.name())) {
            String s = query.query().query();
            int qNumTokens = s.split("[\\s-]+").length;
            int lengthNormMultiplier = QueryUtil.isQuoted(s) ? qNumTokens : 1;
            params.put("q_num_tokens", qNumTokens);
            params.put("multiplier", lengthNormMultiplier);
        }
        return new ESNode.Script(source, params);
    }

    private static boolean isNested(String field, ESMappings esMappings) {
        return getNestedStem(field, esMappings).isPresent();
    }

    public static Optional<String> getNestedStem(String field, ESMappings esMappings) {
        if (esMappings.isNestedTypeField(field)) {
            return Optional.of(field);
        }
        return esMappings.getNestedTypeFields().stream().filter(stem -> field.startsWith(stem + ".")).findFirst();
    }

    private static ESNode.TextQueryMode chooseTextQueryMode(String s, ESNode.MultiMatchType matchType) {
        return switch (matchType) {
            case cross_fields -> new ESNode.QueryString(s, cross_fields);
            case most_fields -> isSimple(s)
                    ? new ESNode.SimpleQueryString(s)
                    : new ESNode.QueryString(s, most_fields);
        };
    }

    // leading wildcards e.g. "*foo" are removed by simple_query_string
    private static final Pattern NON_SIMPLE_QUERY = Pattern.compile("\\\\[?]|([*?])\\S+");

    /**
     * Can this query string be handled by ES simple_query_string?
     */
    public static boolean isSimple(String queryString) {
        return !NON_SIMPLE_QUERY.matcher(queryString).find();
    }

    private static boolean isMaskedOrTruncated(String s) {
        return !isSimple(s) || s.endsWith(Operator.WILDCARD);
    }
}
