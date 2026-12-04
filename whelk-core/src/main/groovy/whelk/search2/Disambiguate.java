package whelk.search2;

import groovy.transform.PackageScope;
import whelk.JsonLd;

import whelk.search2.querytree.selector.Path;
import whelk.search2.querytree.selector.PathElement;
import whelk.search2.querytree.selector.Property;
import whelk.search2.querytree.selector.Selector;
import whelk.search2.querytree.value.Any;
import whelk.search2.querytree.node.FilterAlias;
import whelk.search2.querytree.value.FreeText;
import whelk.search2.querytree.value.DateTime;
import whelk.search2.querytree.value.InvalidValue;
import whelk.search2.querytree.selector.Key;
import whelk.search2.querytree.value.Link;
import whelk.search2.querytree.value.Token;
import whelk.search2.querytree.value.Value;
import whelk.search2.querytree.value.VocabTerm;
import whelk.search2.querytree.value.YearRange;

import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static whelk.JsonLd.ID_KEY;
import static whelk.JsonLd.LD_KEYS;
import static whelk.JsonLd.looksLikeIri;
import static whelk.search2.Query.NONE_CATEGORY;
import static whelk.search2.Query.WORK_CATEGORY;
import static whelk.search2.QueryUtil.encodeUri;
import static whelk.search2.ResourceLookup.expandPrefixed;

public class Disambiguate {
    private final JsonLd jsonLd;

    private final ResourceLookup resourceLookup;
    private final Map<String, FilterAlias> filterAliasMappings;

    private static final List<String> defaultNsPrecedenceOrder = List.of("rdf", "librissearch", "kbv", "bibdb", "bulk", "marc", "swepub"); // TODO: Get from configuration

    public Disambiguate(ResourceLookup resourceLookup, Collection<FilterAlias> appFilterAliases, Collection<FilterAlias.QueryDefinedAlias> queryFilterAliases, JsonLd jsonLd) {
        this.resourceLookup = resourceLookup;
        this.filterAliasMappings = getFilterAliasMappings(appFilterAliases, queryFilterAliases);
        this.jsonLd = jsonLd;
    }

    // For test only
    @PackageScope
    public Disambiguate(ResourceLookup resourceLookup, Collection<FilterAlias> filterAliasMappings, JsonLd jsonLd) {
        this.resourceLookup = resourceLookup;
        this.filterAliasMappings = getFilterAliasMappings(filterAliasMappings, List.of());
        this.jsonLd = jsonLd;
    }

    public Selector mapQueryKey(Token token) {
        return _mapQueryKey(token);
    }

    public Optional<Value> mapValueForSelector(Selector selector, Token token) {
        return switch (selector) {
            case Property p -> mapValueForProperty(p, token.value(), token);
            case Path path -> mapValueForSelector(path.last(), token);
            case Key ignored -> Optional.empty();
        };
    }

    public Optional<Value> mapValueForProperty(Property property, String value) {
        return mapValueForProperty(property, value, null);
    }

    public boolean isRestrictedByValue(Selector selector) {
        return switch (selector) {
            case Property p -> isRestrictedByValue(p.name());
            case Path path -> isRestrictedByValue(path.last());
            case Key ignored -> false;
        };
    }

    public Selector restrictByValue(Selector selector, String value) {
        return switch (selector) {
            case Property p -> restrictByValue(p, value);
            case Path path -> {
                var coerced = restrictByValue(path.last(), value);
                List<PathElement> newPath = new ArrayList<>(path.path());
                newPath.removeLast();
                newPath.addAll(coerced.path());
                yield new Path(newPath, path.originalToken());
            }
            case Key k -> k;
        };
    }

    public static Property getPropertyByKey(String key, JsonLd jsonLd) {
        return getPropertyByKey(key, jsonLd, defaultNsPrecedenceOrder);
    }

    public static Property getPropertyByKey(String key, JsonLd jsonLd, List<String> nsPrecedenceOrder) {
        Map<String, Map<String, Object>> vocab = jsonLd.vocabIndex;
        String vocabPrefix = ResourceLookup.getVocabPrefix(jsonLd);

        String[] keyParts = key.split(":");
        boolean isPrefixed = keyParts.length == 2;

        if (isPrefixed) {
            String vocabKey = vocabPrefix.equals(keyParts[0]) ? keyParts[1] : key;
            if (vocab.containsKey(vocabKey)) {
                return Property.buildProperty(vocabKey, jsonLd, new Key.RecognizedKey(new Token.Quoted(key)));
            }
        } else {
            for (String ns : nsPrecedenceOrder) {
                String vocabKey = vocabPrefix.equals(ns) ? key : String.format("%s:%s", ns, key);
                if (vocab.containsKey(vocabKey)) {
                    return Property.buildProperty(vocabKey, jsonLd, new Key.RecognizedKey(new Token.Raw(key)));
                }
            }
        }

        throw new IllegalArgumentException("No such property key: " + key);
    }

    private boolean isRestrictedByValue(String propertyKey) {
        return resourceLookup.vocabMappings().propertiesRestrictedByValue().containsKey(propertyKey);
    }

    private Property restrictByValue(Property property, String value) {
        var coercing = tryCoerce(property.name(), value);
        if (coercing != null) {
            return new Property.CoercingSubProperty(property, coercing, jsonLd);
        } else if (property.name().equals(WORK_CATEGORY)) {
            // FIXME: Don't hardcode
            return new Property.CoercingSubProperty(property, NONE_CATEGORY, jsonLd);
        }
        return property;
    }

    private String tryCoerce(String property, String value) {
        var coercingSubPropertyKey = resourceLookup.vocabMappings().propertiesRestrictedByValue()
                .getOrDefault(property, Map.of())
                .get(value);
        if (coercingSubPropertyKey != null) {
            return coercingSubPropertyKey.getFirst();
        }
        return null;
    }

    private Selector _mapQueryKey(Token token) {
        var s = mapSingleKey(token);

        if (s instanceof Key.UnrecognizedKey) {
            boolean isPath = token.value().matches("^[^.]+(\\.[^.]+)+$");
            if (isPath) {
                List<PathElement> path = new ArrayList<>();
                int currentOffset = token.offset();
                for (String key : token.value().split("\\.")) {
                    path.add(mapSingleKey(new Token.Raw(key, currentOffset)));
                    currentOffset += key.length() + 1;
                }
                return new Path(path, token);
            }
        }

        return s;
    }

    private PathElement mapSingleKey(Token token) {
        for (String ns : defaultNsPrecedenceOrder) {
            Set<String> mappedProperties = resourceLookup.vocabMappings().properties()
                    .getOrDefault(token.value().toLowerCase(), Map.of())
                    .getOrDefault(ns, Set.of());
            if (mappedProperties.size() == 1) {
                String p = getUnambiguous(mappedProperties);
                return buildProperty(p, token);
            }
            if (mappedProperties.size() > 1) {
                // Ambiguous
                Optional<String> equalPropertyKey = mappedProperties.stream().filter(token.value()::equalsIgnoreCase).findFirst();
                if (equalPropertyKey.isPresent()) {
                    return buildProperty(equalPropertyKey.get(), token);
                }
                Optional<Property> propertyWithCode = mappedProperties.stream()
                        .map(pKey -> buildProperty(pKey, token))
                        .filter(property -> property.definition().containsKey("librisQueryCode"))
                        .findFirst();
                if (propertyWithCode.isPresent()) {
                    return propertyWithCode.get();
                }
                return new Key.AmbiguousKey(token);
            }
        }

        // TODO: Get valid keys from ES index? Add totalItemsByRelation to vocab?
        if (LD_KEYS.contains(token.value()) || token.value().startsWith("_") || token.value().contains("totalItemsByRelation")) {
            return new Key.RecognizedKey(token);
        }

        return new Key.UnrecognizedKey(token);
    }

    private Property buildProperty(String propertyKey, Token token) {
        return Property.buildProperty(propertyKey, jsonLd, new Key.RecognizedKey(token));
    }

    private Optional<Value> mapValueForProperty(Property property, String value, Token token) {
        if (property instanceof Property.TextQuery) {
            return Optional.of(new FreeText(token));
        }
        if (value.equals(Operator.WILDCARD)) {
            return Optional.of(new Any.Wildcard());
        }
        if (property.isXsdDate()) {
            var yearRange = YearRange.parse(value, token);
            if (yearRange != null) {
                return Optional.of(yearRange);
            }
            try {
                return Optional.of(DateTime.parse(value, token));
            } catch (DateTimeParseException e) {
                return Optional.of(token != null ? InvalidValue.forbidden(token) : InvalidValue.forbidden(value));
            }
        }
        if (property.isType() || property.isVocabTerm()) {
            for (String ns : defaultNsPrecedenceOrder) {
                var vocabMappings = resourceLookup.vocabMappings();
                var mappings = property.isType() ? vocabMappings.classes() : vocabMappings.enums();
                Set<String> mappedClasses = mappings.getOrDefault(value.toLowerCase(), Map.of()).getOrDefault(ns, Set.of());
                if (mappedClasses.size() == 1) {
                    return mappedClasses.stream().findFirst().map(term -> new VocabTerm(term, jsonLd.vocabIndex.get(term), token));
                }
                if (mappedClasses.size() > 1) {
                    // Ambiguous
                    Optional<String> equalTermKey = mappedClasses.stream().filter(value::equalsIgnoreCase).findFirst();
                    if (equalTermKey.isPresent()) {
                        return equalTermKey.map(term -> new VocabTerm(term, jsonLd.vocabIndex.get(term), token));
                    }
                    return Optional.of(token != null ? InvalidValue.ambiguous(token) : InvalidValue.ambiguous(value));
                }
            }
            return Optional.of(token != null ? InvalidValue.forbidden(token) : InvalidValue.forbidden(value));
        }
        if (property.isObjectProperty()) {
            String expanded = expandPrefixed(value);
            if (looksLikeIri(expanded)) {
                return Optional.of(new Link(encodeUri(expanded), token));
            } else {
                for (String range : property.range()) {
                    var mappedResourceDescription = resourceLookup.externalMappings().byType()
                            .getOrDefault(range, Map.of())
                            .getOrDefault(value.toLowerCase(), Map.of());
                    if (!mappedResourceDescription.isEmpty()) {
                        var link = new Link((String) mappedResourceDescription.get(ID_KEY), token);
                        link.setChip(mappedResourceDescription);
                        return Optional.of(link);
                    }
                }
            }
        }
        if (property.isDatatypeProperty()) {
            var yearRange = YearRange.parse(value, token);
            if (yearRange != null) {
                return Optional.of(yearRange);
            }
        }
        return Optional.empty();
    }

    public Optional<FilterAlias> mapToFilter(String alias) {
        return Optional.ofNullable(filterAliasMappings.get(alias.toLowerCase()));
    }

    public Property.TextQuery getTextQueryProperty() {
        return new Property.TextQuery(jsonLd);
    }

    private static String getUnambiguous(Set<String> mappedTerms) {
        return mappedTerms.iterator().next();
    }

    private Map<String, FilterAlias> getFilterAliasMappings(Collection<FilterAlias> appFilterAliases, Collection<FilterAlias.QueryDefinedAlias> queryFilterAliases) {
        // query filter aliases may override
        var result = new HashMap<String, FilterAlias>();
        for (var f : appFilterAliases) {
            result.put(f.alias().toLowerCase(), f);
        }
        for (var f : queryFilterAliases) {
            var k = f.alias().toLowerCase();
            if (result.containsKey(k)) {
                if (result.get(k).isQueryFilterTemplate()) {
                    f = f.withPrefLabel(result.get(k));
                }
            }

            result.put(f.alias().toLowerCase(), f);
        }
        return result;
    }
}
