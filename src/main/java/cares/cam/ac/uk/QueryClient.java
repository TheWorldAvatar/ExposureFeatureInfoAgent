package cares.cam.ac.uk;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoField;
import java.time.temporal.TemporalAccessor;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import javax.xml.datatype.DatatypeConstants;
import javax.xml.datatype.DatatypeConfigurationException;
import javax.xml.datatype.DatatypeFactory;
import javax.xml.datatype.XMLGregorianCalendar;

import org.apache.logging.log4j.Logger;
import org.apache.jena.sparql.engine.http.QueryExceptionHTTP;
import org.eclipse.rdf4j.model.vocabulary.RDFS;
import org.eclipse.rdf4j.sparqlbuilder.constraint.Expressions;
import org.eclipse.rdf4j.sparqlbuilder.core.Prefix;
import org.eclipse.rdf4j.sparqlbuilder.core.SparqlBuilder;
import org.eclipse.rdf4j.sparqlbuilder.core.Variable;
import org.eclipse.rdf4j.sparqlbuilder.core.query.Queries;
import org.eclipse.rdf4j.sparqlbuilder.core.query.SelectQuery;
import org.eclipse.rdf4j.sparqlbuilder.graphpattern.GraphPattern;
import org.eclipse.rdf4j.sparqlbuilder.graphpattern.GraphPatterns;
import org.eclipse.rdf4j.sparqlbuilder.graphpattern.TriplePattern;
import org.eclipse.rdf4j.sparqlbuilder.rdf.Iri;
import org.eclipse.rdf4j.sparqlbuilder.rdf.Rdf;
import org.json.JSONArray;
import org.json.JSONObject;

import com.cmclinnovations.stack.clients.blazegraph.BlazegraphClient;
import com.cmclinnovations.stack.clients.ontop.OntopClient;
import com.cmclinnovations.stack.clients.postgis.PostGISClient;
import com.cmclinnovations.stack.clients.rdf4j.Rdf4jClient;
import com.cmclinnovations.stack.services.Rdf4jService;
import java.util.function.Predicate;

import cares.cam.ac.uk.classes.CalculationMethod;
import cares.cam.ac.uk.classes.ExposureResult;
import uk.ac.cam.cares.jps.base.derivation.ValuesPattern;
import uk.ac.cam.cares.jps.base.exception.JPSRuntimeException;
import uk.ac.cam.cares.jps.base.query.RemoteStoreClient;
import uk.ac.cam.cares.jps.base.query.RemoteRDBStoreClient;
import uk.ac.cam.cares.jps.base.timeseries.TimeSeriesClientFactory;
import uk.ac.cam.cares.jps.base.timeseries.TimeSeries;
import uk.ac.cam.cares.jps.base.timeseries.TimeSeriesClient;

import org.apache.commons.io.IOUtils;
import org.apache.logging.log4j.LogManager;

public class QueryClient {
    private static final Logger LOGGER = LogManager.getLogger(QueryClient.class);
    private static final Set<String> DATASET_ACRONYMS = Set.of("ndvi", "utci");

    static String formatDatasetLabel(String name) {
        String label = name.strip().replace('_', ' ')
                .replaceAll("([a-z0-9])([A-Z])", "$1 $2")
                .replaceAll("\\s+", " ");
        if (label.isEmpty()) {
            return label;
        }

        String[] words = label.split(" ");
        for (int i = 0; i < words.length; i++) {
            if (DATASET_ACRONYMS.contains(words[i].toLowerCase(Locale.ROOT))) {
                words[i] = words[i].toUpperCase(Locale.ROOT);
            }
        }
        label = String.join(" ", words);
        return Character.toUpperCase(label.charAt(0)) + label.substring(1);
    }

    private static String formatCalculationLabel(String name) {
        String label = name.replaceAll("([A-Z]+)([A-Z][a-z])", "$1 $2")
                .replaceAll("([a-z0-9])([A-Z])", "$1 $2")
                .toLowerCase(Locale.ROOT);
        return label.isEmpty() ? label : Character.toUpperCase(label.charAt(0)) + label.substring(1);
    }

    RemoteStoreClient federateClient;
    private final Map<String, JSONObject> timelineMeasuresByPoint = new ConcurrentHashMap<>();
    private final Map<String, String> timeClassesByPoint = new ConcurrentHashMap<>();
    private final Map<String, List<JSONObject>> calculationPropertiesByIri = new ConcurrentHashMap<>();
    private record ResultMetadataKey(String pointIri, String resultIri) {}
    private final Map<ResultMetadataKey, JSONObject> resultMetadataCache = new ConcurrentHashMap<>();
    private TimeSeriesClient<Object> sqlTimelineClient;
    private RemoteStoreClient dictionaryStore;

    private RemoteStoreClient dictionaryStore() {
        if (dictionaryStore == null) dictionaryStore = BlazegraphClient.getInstance().getRemoteStoreClient("kb");
        return dictionaryStore;
    }

    JSONObject initialiseDictionary(JSONObject request) {
        String name = request.optString("datasetName", "");
        JSONObject config = DictionaryMetadata.select(request.optString("configuration", name));
        String selector = request.has("datasetIri")
                ? "VALUES ?dataset { " + DictionaryMetadata.iri(request.getString("datasetIri")) + " }"
                : "?dataset ?nameProperty ?name . VALUES ?nameProperty { <http://www.w3.org/2000/01/rdf-schema#label> <http://purl.org/dc/terms/title> } FILTER(STR(?name) = "
                    + DictionaryMetadata.literal(name.isEmpty() ? config.getString("datasetName") : name) + ")";
        JSONArray datasets = executeSparqlQuery(dictionaryStore(), "SELECT DISTINCT ?dataset WHERE { ?dataset a <http://www.w3.org/ns/dcat#Dataset> . " + selector + " }");
        if (datasets.length() != 1) throw new IllegalArgumentException("Expected exactly one dataset in kb; candidates: " + datasets);
        String dataset = datasets.getJSONObject(0).getString("dataset");
        JSONObject existing = DictionaryMetadata.read(dictionaryStore(), dataset);
        if (existing != null && !existing.similar(config)) throw new IllegalArgumentException("Conflicting naming metadata already exists for " + dataset);
        JSONArray rows = executeSparqlQuery(ontopClient, "SELECT DISTINCT ?calculation WHERE { ?derivation <https://www.theworldavatar.com/kg/ontoexposure/hasExposureDataset> "
                + DictionaryMetadata.iri(dataset) + " . ?result <https://www.theworldavatar.com/kg/ontoderivation/belongsTo> ?derivation ; <https://www.theworldavatar.com/kg/ontoexposure/hasCalculationMethod> ?calculation . }");
        Map<String, CalculationMethod> methods = new HashMap<>();
        for (Object item : rows) { String id = ((JSONObject) item).getString("calculation"); methods.put(id, new CalculationMethod(id)); }
        if (!methods.isEmpty()) setCalculationProperties(methods);
        JSONArray examples = new JSONArray();
        JSONArray missing = new JSONArray();
        JSONArray skipped = new JSONArray();
        if (methods.isEmpty()) missing.put("No linked calculations found");
        methods.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(entry -> {
            if (DictionaryMetadata.excluded(config, entry.getValue())) {
                skipped.put(new JSONObject().put("calculationIri", entry.getKey())
                        .put("rdfTypes", entry.getValue().getRdfTypes()).put("reason", "Calculation type explicitly excluded"));
                return;
            }
            try { examples.put(new JSONObject().put("calculationIri", entry.getKey()).put("variableCode", DictionaryMetadata.code(config, entry.getValue()))); }
            catch (IllegalArgumentException | org.json.JSONException e) { missing.put(new JSONObject().put("calculationIri", entry.getKey()).put("error", e.getMessage())); }
        });
        String triple = DictionaryMetadata.iri(dataset) + " <" + DictionaryMetadata.PROPERTY + "> " + DictionaryMetadata.literal(config.toString()) + " .";
        boolean dryRun = request.optBoolean("dryRun", true);
        if (!dryRun && !missing.isEmpty()) throw new IllegalArgumentException("Cannot write: incomplete metadata: " + missing);
        if (!dryRun) {
            // A conditional insert makes repeated identical writes harmless and prevents replacement.
            dictionaryStore().executeUpdate("INSERT { " + triple + " } WHERE { FILTER NOT EXISTS { " + DictionaryMetadata.iri(dataset) + " <" + DictionaryMetadata.PROPERTY + "> ?existing } }");
            JSONObject stored = DictionaryMetadata.read(dictionaryStore(), dataset);
            if (stored == null || !stored.similar(config)) throw new IllegalArgumentException("Naming configuration conflict during write");
        }
        return new JSONObject().put("datasetIri", dataset).put("dryRun", dryRun)
                .put("status", missing.isEmpty() ? (dryRun ? "ready" : "stored") : "incomplete")
                .put("configuration", config).put("examples", examples).put("missingMetadata", missing)
                .put("skippedCalculations", skipped).put("proposedTriples", triple);
    }

    private Map<String, JSONObject> dictionaryProfiles(Set<String> datasets) {
        Map<String, JSONObject> profiles = new HashMap<>();
        for (String dataset : datasets) {
            JSONObject profile = DictionaryMetadata.read(dictionaryStore(), dataset);
            if (profile != null) profiles.put(dataset, profile);
        }
        return profiles;
    }
    RemoteStoreClient ontopClient;
    RemoteStoreClient blazegraphClient;

    static final Prefix PREFIX_DERIVATION = SparqlBuilder
            .prefix("derivation", Rdf.iri("https://www.theworldavatar.com/kg/ontoderivation/"));
    static final Prefix PREFIX_EXPOSURE = SparqlBuilder
            .prefix("exposure", Rdf.iri("https://www.theworldavatar.com/kg/ontoexposure/"));
    static final Prefix PREFIX_TIMESERIES = SparqlBuilder
            .prefix("timeseries", Rdf.iri("https://www.theworldavatar.com/kg/ontotimeseries/"));

    static final Iri DERIVATION = PREFIX_DERIVATION.iri("Derivation");
    static final Iri HAS_SUBJECT = PREFIX_EXPOSURE.iri("hasSubject");
    static final Iri HAS_EXPOSURE_DATASET = PREFIX_EXPOSURE.iri("hasExposureDataset");
    static final Iri HAS_CALCULATION_METHOD = PREFIX_EXPOSURE.iri("hasCalculationMethod");
    static final Iri BELONGS_TO = PREFIX_DERIVATION.iri("belongsTo");
    static final Iri HAS_VALUE = PREFIX_EXPOSURE.iri("hasValue");
    static final Iri HAS_PERCENTILE = PREFIX_EXPOSURE.iri("hasPercentile");
    static final Iri HAS_DISTANCE = PREFIX_EXPOSURE.iri("hasDistance");
    static final Iri HAS_COLUMN_NAME = PREFIX_EXPOSURE.iri("hasColumnName");
    static final Iri HAS_TIME_SERIES = PREFIX_TIMESERIES.iri("hasTimeSeries");
    static final Iri HAS_TIME_CLASS = PREFIX_TIMESERIES.iri("hasTimeClass");
    static final Iri HAS_UNIT = PREFIX_EXPOSURE.iri("hasUnit");
    static final Iri HAS_DATASET_FILTER = PREFIX_EXPOSURE.iri("hasDatasetFilter");
    static final Iri HAS_FILTER_COLUMN = PREFIX_EXPOSURE.iri("hasFilterColumn");
    static final Iri HAS_FILTER_VALUE = PREFIX_EXPOSURE.iri("hasFilterValue");

    static final Iri TRIP = PREFIX_EXPOSURE.iri("Trip");

    public QueryClient() {
        String stackOutgoing = Rdf4jClient.getInstance().readEndpointConfig().getOutgoingRepositoryUrl();
        federateClient = new RemoteStoreClient(stackOutgoing);

        String ontopUrl = OntopClient.getInstance("ontop").readEndpointConfig().getUrl();
        ontopClient = new RemoteStoreClient(ontopUrl);

        String namespace;
        if (Config.NAMESPACE != null) {
            namespace = Config.NAMESPACE;
            blazegraphClient = BlazegraphClient.getInstance().getRemoteStoreClient(namespace);
        }
    }

    JSONArray getDatasets(String rdfType) {
        return queryOutgoing(buildDatasetsQuery(rdfType));
    }

    static String buildDatasetsQuery(String rdfType) {
        String type = rdfType == null ? "http://www.w3.org/ns/dcat#Dataset" : rdfType;
        try {
            // Reject relative IRIs and characters that could escape a SPARQL IRI reference.
            if (!new URI(type).isAbsolute() || type.codePoints().anyMatch(c ->
                    c <= 0x20 || Character.isWhitespace(c) || Character.isISOControl(c)
                            || "<>\"{}|^`\\".indexOf(c) >= 0)) {
                throw new IllegalArgumentException("rdf_type must be a valid absolute IRI");
            }
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("rdf_type must be a valid absolute IRI", e);
        }
        return """
                PREFIX dcat: <http://www.w3.org/ns/dcat#>
                PREFIX dcterms: <http://purl.org/dc/terms/>
                PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>

                SELECT ?iri
                       (COALESCE(MIN(STR(?label)), MIN(STR(?title))) AS ?name)
                WHERE {
                    ?catalog a dcat:Catalog ;
                             dcat:dataset ?iri .
                    ?iri a <%s> ;
                                 dcterms:title ?title .
                    OPTIONAL { ?iri rdfs:label ?label . }
                }
                GROUP BY ?iri
                ORDER BY ?name ?iri
                """.formatted(type);
    }

    JSONObject getExposureResults(String iri) {
        SelectQuery query = Queries.SELECT();
        Iri subject = Rdf.iri(iri);
        Variable derivation = query.var();
        Variable exposure = query.var();
        Variable calculation = query.var();
        Variable exposureResult = query.var();
        Variable exposureValueVar = query.var();
        Variable unitVar = query.var();
        Variable percentileVar = query.var();

        GraphPattern gp1 = derivation.isA(DERIVATION).andHas(HAS_SUBJECT, subject)
                .andHas(HAS_EXPOSURE_DATASET, exposure);
        TriplePattern gp2 = exposureResult.has(BELONGS_TO, derivation).andHas(HAS_VALUE, exposureValueVar)
                .andHas(HAS_CALCULATION_METHOD, calculation).andHas(HAS_UNIT, unitVar);

        GraphPattern percentilePattern = exposureResult.has(HAS_PERCENTILE, percentileVar).optional();

        query.where(gp1, gp2, percentilePattern).select(exposureValueVar, exposure, calculation, unitVar, percentileVar).prefix(
                PREFIX_DERIVATION, PREFIX_EXPOSURE).distinct();

        JSONArray queryResult = executeSparqlQuery(ontopClient, query.getQueryString());

        Map<String, CalculationMethod> calculationMap = new HashMap<>();
        Set<String> exposureSet = new HashSet<>();
        List<ExposureResult> resultList = new ArrayList<>();

        for (int i = 0; i < queryResult.length(); i++) {
            String exposureIri = queryResult.getJSONObject(i).getString(exposure.getVarName());
            String calculationIri = queryResult.getJSONObject(i).getString(calculation.getVarName());
            double value = queryResult.getJSONObject(i).getDouble(exposureValueVar.getVarName());
            String unit = queryResult.getJSONObject(i).getString(unitVar.getVarName());
            Double percentile = queryResult.getJSONObject(i).isNull(percentileVar.getVarName())
                    ? null : queryResult.getJSONObject(i).getDouble(percentileVar.getVarName());

            calculationMap.computeIfAbsent(calculationIri, k -> new CalculationMethod(k));
            exposureSet.add(exposureIri);
            resultList.add(new ExposureResult(exposureIri, calculationIri, value, unit, percentile));
        }
        return formatExposureResults(resultList, calculationMap, exposureSet);
    }

    JSONObject getExposureResultsSql(String iri) {
        RemoteRDBStoreClient rdbClient = PostGISClient.getInstance().getRemoteStoreClient(Config.DATABASE);
        String sql = "SELECT DISTINCT exposure, calculation, value, unit, percentile "
                + "FROM exposure_result WHERE subject = ? "
                + "AND exposure <> subject AND calculation IS NOT NULL "
                + "AND value IS NOT NULL AND unit IS NOT NULL";
        Map<String, CalculationMethod> calculationMap = new HashMap<>();
        Set<String> exposureSet = new HashSet<>();
        List<ExposureResult> resultList = new ArrayList<>();
        try (Connection connection = rdbClient.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, iri);
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    String exposureIri = rows.getString("exposure");
                    String calculationIri = rows.getString("calculation");
                    double percentileValue = rows.getDouble("percentile");
                    Double percentile = rows.wasNull() ? null : percentileValue;
                    calculationMap.computeIfAbsent(calculationIri, CalculationMethod::new);
                    exposureSet.add(exposureIri);
                    resultList.add(new ExposureResult(exposureIri, calculationIri,
                            rows.getDouble("value"), rows.getString("unit"), percentile));
                }
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to query exposure results", e);
        }
        return formatExposureResults(resultList, calculationMap, exposureSet);
    }

    private JSONObject formatExposureResults(List<ExposureResult> resultList,
            Map<String, CalculationMethod> calculationMap, Set<String> exposureSet) {
        setCalculationProperties(calculationMap);
        Map<String, String> exposureMap = getExposureName(exposureSet);

        return formatExposureResults(resultList, calculationMap, exposureMap, false, dictionaryProfiles(exposureSet));
    }

    static JSONObject formatExposureResults(List<ExposureResult> resultList,
            Map<String, CalculationMethod> calculationMap, Map<String, String> exposureMap, boolean trajectory) {
        return formatExposureResults(resultList, calculationMap, exposureMap, trajectory, Map.of());
    }

    static JSONObject formatExposureResults(List<ExposureResult> resultList,
            Map<String, CalculationMethod> calculationMap, Map<String, String> exposureMap, boolean trajectory,
            Map<String, JSONObject> profiles) {
        JSONObject metadata = new JSONObject();

        // Calculation IRIs can differ across filters and distances; group by the
        // displayed calculation name within each dataset, using unrounded values.
        Map<List<String>, Boolean> fractionalGroups = new HashMap<>();
        for (ExposureResult result : resultList) {
            CalculationMethod method = calculationMap.get(result.getCalculationIri());
            if (method != null) {
                List<String> group = List.of(result.getExposureIri(), method.getName());
                double value = result.getValue();
                fractionalGroups.merge(group, value != Math.rint(value), Boolean::logicalOr);
            }
        }

        for (ExposureResult result : resultList) {
            String datasetName;
            if (exposureMap.containsKey(result.getExposureIri())) {
                datasetName = formatDatasetLabel(exposureMap.get(result.getExposureIri()));
            } else {
                datasetName = result.getExposureIri();
            }

            if (!calculationMap.containsKey(result.getCalculationIri())) {
                continue;
            }

            CalculationMethod calcMethod = calculationMap.get(result.getCalculationIri());
            int decimalPlaces = fractionalGroups.get(List.of(result.getExposureIri(), calcMethod.getName())) ? 2 : 0;
            String formattedValue = result.getFormattedValue(decimalPlaces);
            if (!metadata.has(datasetName)) {
                JSONObject datasetJson = new JSONObject();
                metadata.put(datasetName, datasetJson);
            }

            JSONObject datasetJson = metadata.getJSONObject(datasetName);
            datasetJson.put("collapse", true);

            // cycle through to check each dataset filter is initialised
            JSONObject currentLevel = datasetJson;
            for (String filter : calcMethod.getDatasetFilters()) {
                if (!currentLevel.has(filter)) {
                    JSONObject filterJson = new JSONObject();
                    filterJson.put("collapse", true);
                    currentLevel.put(filter, filterJson);
                }

                List<String> order = currentLevel.has("display_order")
                        ? new ArrayList<>(currentLevel.getJSONArray("display_order").toList().stream()
                                .map(Object::toString).toList())
                        : new ArrayList<>();
                if (!order.contains(filter)) {
                    order.add(filter);
                    order.sort(QueryClient::compareDatasetFilters);
                    currentLevel.put("display_order", order);
                }

                currentLevel = currentLevel.getJSONObject(filter);
            }

            // now actually adding values
            currentLevel = datasetJson;
            if (!calcMethod.getDatasetFilters().isEmpty()) {
                for (String filter : calcMethod.getDatasetFilters()) {
                    currentLevel = currentLevel.getJSONObject(filter);
                }
            }

            for (String group : calcMethod.getColumnGroups()) {
                if (!currentLevel.has(group)) {
                    currentLevel.put(group, new JSONObject().put("collapse", true));
                }
                currentLevel = currentLevel.getJSONObject(group);
            }

            String calculationLabel = calcMethod.getDisplayName();
            if (!currentLevel.has(calculationLabel)) {
                JSONObject newJson = new JSONObject();
                newJson.put("collapse", true);
                currentLevel.put(calculationLabel, newJson);
            }

            currentLevel = currentLevel.getJSONObject(calculationLabel);

            String formattedDistance = calcMethod.getFormattedDistance();
            if (formattedDistance != null && profiles.containsKey(result.getExposureIri())
                    && !DictionaryMetadata.excluded(profiles.get(result.getExposureIri()), calcMethod)) {
                try { formattedDistance += " (" + DictionaryMetadata.code(profiles.get(result.getExposureIri()), calcMethod) + ")"; }
                catch (IllegalArgumentException | org.json.JSONException e) { LOGGER.warn("Cannot generate dictionary code for {}: {}", result.getCalculationIri(), e.getMessage()); }
            }
            if (formattedDistance != null) {
                if (trajectory) putTrajectoryValue(currentLevel, formattedDistance, calcMethod.getBoundsLabel(), formattedValue); else currentLevel.put(formattedDistance, formattedValue);

                // the purpose of this is to display distances in ascending order
                if (currentLevel.has("display_order")) {
                    List<String> order = new ArrayList<>(currentLevel.getJSONArray("display_order").toList().stream()
                            .map(Object::toString).toList());

                    if (!order.contains(formattedDistance)) {
                        order.add(formattedDistance);
                        List<String> distanceSorted = order.stream().filter(d -> !d.contentEquals("collapse"))
                                .sorted(Comparator.comparingDouble(QueryClient::extractNumber))
                                .collect(Collectors.toList());
                        currentLevel.put("display_order", distanceSorted);
                    }
                } else {
                    List<String> order = List.of(formattedDistance);
                    currentLevel.put("display_order", order);
                }
            } else {
                if (trajectory) putTrajectoryValue(currentLevel, "-", calcMethod.getBoundsLabel(), formattedValue); else currentLevel.put("-", formattedValue);
            }
        }

        addDisplayOrder(metadata);
        return metadata;
    }

    // Apply ordering to every metadata object, excluding presentation control keys.
    static void addDisplayOrder(JSONObject object) {
        List<String> keys = object.keySet().stream()
                .filter(key -> !key.equals("collapse") && !key.equals("display_order"))
                .sorted(QueryClient::compareDisplayKeys).collect(Collectors.toList());
        for (String key : keys) {
            Object value = object.get(key);
            if (value instanceof JSONObject) {
                addDisplayOrder((JSONObject) value);
            }
        }
        object.put("display_order", keys);
    }

    private static int compareDisplayKeys(String left, String right) {
        if (left.contains("=") && right.contains("=")) {
            return compareDatasetFilters(left, right);
        }
        // Natural ordering also handles labels such as "2 m" and "10 m".
        Matcher leftTokens = Pattern.compile("[0-9]+(?:\\.[0-9]+)?|[^0-9]+").matcher(left);
        Matcher rightTokens = Pattern.compile("[0-9]+(?:\\.[0-9]+)?|[^0-9]+").matcher(right);
        while (leftTokens.find()) {
            if (!rightTokens.find()) return 1;
            int comparison = compareFilterValues(leftTokens.group(), rightTokens.group());
            if (comparison != 0) return comparison;
        }
        return rightTokens.find() ? -1 : left.compareTo(right);
    }

    // Compare combined filters component by component, using numeric order where possible.
    private static int compareDatasetFilters(String left, String right) {
        String[] leftParts = left.split(", ");
        String[] rightParts = right.split(", ");
        for (int i = 0; i < Math.min(leftParts.length, rightParts.length); i++) {
            String[] leftPair = leftParts[i].split("=", 2);
            String[] rightPair = rightParts[i].split("=", 2);
            int comparison = leftPair[0].compareTo(rightPair[0]);
            if (comparison == 0 && leftPair.length == 2 && rightPair.length == 2) {
                comparison = compareFilterValues(leftPair[1], rightPair[1]);
            }
            if (comparison != 0) {
                return comparison;
            }
        }
        int comparison = Integer.compare(leftParts.length, rightParts.length);
        return comparison != 0 ? comparison : left.compareTo(right);
    }

    private static int compareFilterValues(String left, String right) {
        BigDecimal leftNumber = parseFilterNumber(left);
        BigDecimal rightNumber = parseFilterNumber(right);
        if (leftNumber != null && rightNumber != null) {
            return leftNumber.compareTo(rightNumber);
        }
        // Keep mixed numeric/text values in separate groups for a consistent total order.
        if (leftNumber != null) return -1;
        if (rightNumber != null) return 1;
        return left.compareTo(right);
    }

    private static BigDecimal parseFilterNumber(String value) {
        try {
            return new BigDecimal(value);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    void setCalculationProperties(Map<String, CalculationMethod> calculationMap) {
        SelectQuery query = Queries.SELECT();

        Variable calculation = SparqlBuilder.var("calculation");
        Variable calculationType = SparqlBuilder.var("calculationType");
        Variable columnNameVar = SparqlBuilder.var("columnName");
        Variable distanceVar = SparqlBuilder.var("distance");
        Variable datasetFilter = SparqlBuilder.var("datasetFilter");
        Variable filterColumnVar = SparqlBuilder.var("filterColumn");
        Variable filterValueVar = SparqlBuilder.var("filterValue");

        Map<String, List<JSONObject>> properties = new HashMap<>();
        List<String> missing = new ArrayList<>();
        for (String iri : calculationMap.keySet()) {
            List<JSONObject> cached = calculationPropertiesByIri.get(iri);
            if (cached == null) {
                missing.add(iri);
            } else {
                properties.put(iri, cached);
            }
        }
        if (!missing.isEmpty()) {
            ValuesPattern vPattern = new ValuesPattern(calculation,
                    missing.stream().map(Rdf::iri).collect(Collectors.toList()));
            GraphPattern filters = GraphPatterns.and(calculation.has(HAS_DATASET_FILTER, datasetFilter),
                    datasetFilter.has(HAS_FILTER_COLUMN, filterColumnVar).andHas(HAS_FILTER_VALUE, filterValueVar))
                    .optional();
            query.where(calculation.isA(calculationType), calculation.has(HAS_DISTANCE, distanceVar).optional(),
                    filters, calculation.has(HAS_COLUMN_NAME, columnNameVar).optional(), vPattern)
                    .prefix(PREFIX_EXPOSURE).distinct();
            RemoteStoreClient store = Config.NAMESPACE != null ? blazegraphClient : federateClient;
            JSONArray rows = store == federateClient ? queryOutgoing(query.getQueryString())
                    : executeSparqlQuery(store, query.getQueryString());
            Map<String, List<JSONObject>> fetched = new HashMap<>();
            for (int i = 0; i < rows.length(); i++) {
                JSONObject row = rows.getJSONObject(i);
                fetched.computeIfAbsent(row.getString(calculation.getVarName()), ignored -> new ArrayList<>()).add(row);
            }
            fetched.forEach((iri, rowsForIri) -> properties.put(iri,
                    calculationPropertiesByIri.computeIfAbsent(iri, ignored -> List.copyOf(rowsForIri))));
        }

        List<JSONObject> queryResult = properties.values().stream().flatMap(List::stream).collect(Collectors.toList());

        for (JSONObject row : queryResult) {
            String calculationIri = row.getString(calculation.getVarName());
            String calcType = row.getString(calculationType.getVarName());
            calculationMap.get(calculationIri).addRdfType(calcType);
            calcType = calcType.substring(calcType.lastIndexOf('/') + 1);
            calculationMap.get(calculationIri).setName(formatCalculationLabel(calcType));
            if (row.has(columnNameVar.getVarName())) {
                calculationMap.get(calculationIri).setColumnName(
                        row.getString(columnNameVar.getVarName()));
            }

            if (row.has(distanceVar.getVarName())) {
                double distance = row.getDouble(distanceVar.getVarName());
                calculationMap.get(calculationIri).setDistance(distance);
            }

            if (row.has(datasetFilter.getVarName())) {
                String filterColumn = row.getString(filterColumnVar.getVarName());
                String filterValue = row.getString(filterValueVar.getVarName());

                calculationMap.get(calculationIri).setDatasetFilter(filterColumn, filterValue);
            }
        }

        // this should not be needed unless previously there are deleted calculations
        // from blazegraph and the corresponding results are not removed from postgis
        if (properties.size() != calculationMap.size()) {
            LOGGER.warn("Some calculation instances in the exposure_results table are not present in the triple store");
        }

        calculationMap.keySet().retainAll(properties.keySet());
    }

    Map<String, String> getExposureName(Set<String> exposureSet) {
        SelectQuery query = Queries.SELECT();
        Variable exposureVar = query.var();
        Variable labelVar = query.var();

        ValuesPattern valuesPattern = new ValuesPattern(exposureVar,
                exposureSet.stream().map(k -> Rdf.iri(k)).collect(Collectors.toList()));

        query.where(exposureVar.has(RDFS.LABEL, labelVar), valuesPattern);

        JSONArray queryResult = queryOutgoing(query.getQueryString());

        Map<String, String> exposureMap = new HashMap<>();
        for (int i = 0; i < queryResult.length(); i++) {
            String exposureIri = queryResult.getJSONObject(i).getString(exposureVar.getVarName());
            String label = queryResult.getJSONObject(i).getString(labelVar.getVarName());
            exposureMap.put(exposureIri, label);
        }

        return exposureMap;
    }

    /**
     * extracts number from strings like "400 m" or "400m"
     */
    private static double extractNumber(String s) {
        Pattern numberPattern = Pattern.compile("(\\d+(?:\\.\\d+)?)");
        Matcher m = numberPattern.matcher(s);

        if (m.find()) {
            return Double.parseDouble(m.group(1));
        } else {
            String errmsg = "Failed to extract number from " + s;
            LOGGER.error(errmsg);
            throw new RuntimeException(errmsg);
        }
    }

    /**
     * with trips
     * 
     * @param iri
     * @param tripIndex
     * @return
     */
    JSONObject getResultsTrajectory(String iri, Integer tripIndex, String time) {
        return getResultsTrajectory(iri, tripIndex, NativeTime.numeric(time));
    }

    private JSONObject getResultsTrajectory(String iri, Integer tripIndex, NativeTime time) {
        return getResultsTrajectory(iri, tripIndex, time, true);
    }

    private JSONObject getResultsTrajectory(String iri, Integer tripIndex, NativeTime time, boolean useDictionary) {
        // split into two queries due to performance issues
        // first query focuses more on time series data
        // second query gets the metadata of the results

        String query1;
        if (tripIndex != null) {
            try (InputStream is = QueryClient.class.getResourceAsStream("trajectory_query.sparql")) {
                query1 = IOUtils.toString(is, StandardCharsets.UTF_8).replace("[TRIP_IRI]", getTripIri(iri)).replace(
                        "[TRIP_VALUE]", String.valueOf(tripIndex))
                        .replace("[TIME_PREDICATE]", time.predicate())
                        .replace("[TIME_VALUE]", time.sparqlValue());
            } catch (IOException e) {
                String errmsg = "Failed to process trajectory_query.sparql";
                LOGGER.error(errmsg);
                LOGGER.error(e.getMessage());
                throw new RuntimeException(errmsg, e);
            }
        } else {
            if (getTripIri(iri) != null) {
                String errmsg = "Trip instance detected, trip index must be provided in the request";
                LOGGER.error(errmsg);
                throw new RuntimeException(errmsg);
            }
            try (InputStream is = QueryClient.class.getResourceAsStream("query_without_trips.sparql")) {
                query1 = IOUtils.toString(is, StandardCharsets.UTF_8).replace("[POINT_IRI]", iri)
                        .replace("[TIME_PREDICATE]", time.predicate())
                        .replace("[TIME_VALUE]", time.sparqlValue());
            } catch (IOException e) {
                String errmsg = "Failed to process query_without_trips.sparql";
                LOGGER.error(errmsg);
                LOGGER.error(e.getMessage());
                throw new RuntimeException(errmsg, e);
            }
        }

        LOGGER.info("Executing time series query");
        JSONArray queryResult = queryOutgoing(query1);

        Map<String, Double> resultToValueMap = new HashMap<>();

        for (int i = 0; i < queryResult.length(); i++) {
            // variable names are in trajectory_query.sparql in the resources folder
            String resultIri = queryResult.getJSONObject(i).getString("result");
            double exposureValue = queryResult.getJSONObject(i).getDouble("val");
            resultToValueMap.put(resultIri, exposureValue);
        }
        return formatTrajectoryResults(iri, resultToValueMap, useDictionary);
    }

    private JSONObject formatTrajectoryResults(String iri, Map<String, Double> resultToValueMap, boolean useDictionary) {
        if (resultToValueMap.isEmpty()) {
            return new JSONObject();
        }
        List<JSONObject> metadataRows = getTrajectoryResultMetadata(iri, resultToValueMap.keySet());
        Map<String, CalculationMethod> calculations = new HashMap<>();
        Map<String, String> datasets = new HashMap<>();
        List<ExposureResult> results = new ArrayList<>();
        for (JSONObject row : metadataRows) {
            String resultIri = row.getString("result");
            String calculationIri = row.getString("calculation");
            CalculationMethod calculation = calculations.computeIfAbsent(calculationIri, CalculationMethod::new);
            calculation.setBounds(row.has("lowerbound") ? row.getString("lowerbound") : null,
                    row.has("upperbound") ? row.getString("upperbound") : null);
            String dataset = row.getString("exposure_dataset");
            if (row.has("exposure_dataset_name")) datasets.put(dataset, row.getString("exposure_dataset_name"));
            String unit = row.optString("unit").strip();
            results.add(new ExposureResult(dataset, calculationIri, resultToValueMap.get(resultIri),
                    unit.isBlank() ? "[-]" : unit));
        }
        setCalculationProperties(calculations);
        Map<String, JSONObject> profiles = useDictionary ? dictionaryProfiles(datasetsForResults(results)) : Map.of();
        return formatExposureResults(results, calculations, datasets, true, profiles);
    }

    private static Set<String> datasetsForResults(List<ExposureResult> results) {
        return results.stream().map(ExposureResult::getExposureIri).collect(Collectors.toSet());
    }

    private List<JSONObject> getTrajectoryResultMetadata(String pointIri, Set<String> resultIris) {
        Map<String, JSONObject> rows = new HashMap<>();
        Set<String> missing = new HashSet<>();
        for (String resultIri : resultIris) {
            JSONObject cached = resultMetadataCache.get(new ResultMetadataKey(pointIri, resultIri));
            if (cached == null) {
                missing.add(resultIri);
            } else {
                rows.put(resultIri, cached);
            }
        }
        if (!missing.isEmpty()) {
            ValuesPattern values = new ValuesPattern(SparqlBuilder.var("result"),
                    missing.stream().map(Rdf::iri).collect(Collectors.toList()));
            String query;
            try (InputStream is = QueryClient.class.getResourceAsStream("result_query.sparql")) {
                query = IOUtils.toString(is, StandardCharsets.UTF_8)
                        .replace("[VALUES_CLAUSE]", values.getQueryString()).replace("[SUBJECT]", pointIri);
            } catch (IOException e) {
                throw new IllegalStateException("Failed to read result_query.sparql", e);
            }

            LOGGER.info("Executing query to get metadata of results");
            JSONArray fetched = queryOutgoing(query, results -> missingMetadata(results, missing));
            Map<String, JSONObject> fetchedByIri = new HashMap<>();
            for (int i = 0; i < fetched.length(); i++) {
                JSONObject row = fetched.getJSONObject(i);
                if (fetchedByIri.putIfAbsent(row.getString("result"), row) != null) {
                    throw new IllegalStateException("Multiple metadata rows for the same exposure result");
                }
            }
            if (!fetchedByIri.keySet().equals(missing)) {
                throw new IllegalStateException("Unexpected trajectory result metadata");
            }
            fetchedByIri.forEach((resultIri, row) -> rows.put(resultIri, resultMetadataCache.computeIfAbsent(
                    new ResultMetadataKey(pointIri, resultIri), ignored -> row)));
        }
        return new ArrayList<>(rows.values());
    }

    /**
     * without trips
     */
    JSONObject getResultsTrajectory(String iri) {
        if (getTripIri(iri) != null) {
            String errmsg = "Trip instance detected, trip index must be provided in the request";
            throw new RuntimeException(errmsg);
        }
        JSONObject metadata = new JSONObject();

        return metadata;
    }

    String getTripIri(String trajectoryIri) {
        SelectQuery query = Queries.SELECT();
        Variable tripVar = query.var();
        Variable timeseriesVar = query.var();

        query.where(Rdf.iri(trajectoryIri).has(HAS_TIME_SERIES, timeseriesVar),
                tripVar.has(HAS_TIME_SERIES, timeseriesVar).andIsA(TRIP)).prefix(PREFIX_TIMESERIES, PREFIX_EXPOSURE);

        JSONArray queryResult = queryOutgoing(query.getQueryString());

        if (queryResult.isEmpty()) {
            return null;
        }
        return queryResult.getJSONObject(0).getString(tripVar.getVarName());
    }

    /** Bounds use the native numeric or Java time representation of the trajectory. */
    JSONArray getTimelineResults(String userId, String lower, String upper) {
        return getTimelineResults(userId, lower, upper, false);
    }

    JSONArray getTimelineResults(String userId, String lower, String upper, boolean sql) {
        if (userId.isBlank() || userId.matches(".*[\\s<>\"{}|\\\\^`].*")) {
            throw new IllegalArgumentException("Token subject cannot form a user IRI");
        }
        String person = "https://w3id.org/MON/person.owl#person_" + userId;
        java.net.URI.create(person);
        SelectQuery ownership = Queries.SELECT();
        Variable point = SparqlBuilder.var("point");
        Variable device = ownership.var();
        Variable sensor = ownership.var();
        ownership.select(point).distinct().where(
                Rdf.iri(person).has(Rdf.iri("https://www.theworldavatar.com/kg/sensorloggerapp/hasA"), device),
                device.has(Rdf.iri("https://saref.etsi.org/core/consistsOf"), sensor),
                sensor.has(Rdf.iri("https://www.theworldavatar.com/kg/ontodevice/hasGeoLocation"), point));
        JSONArray points = queryOutgoing(ownership.getQueryString());
        boolean needsTimeClass = isNonNumericBound(lower) || isNonNumericBound(upper);
        String timeClass = needsTimeClass && !points.isEmpty()
                ? getTimeClass(points.getJSONObject(0).getString("point"))
                : null;
        TimeBound lowerBound = TimeBound.parse(lower, timeClass);
        TimeBound upperBound = TimeBound.parse(upper, timeClass);
        validateBounds(lowerBound, upperBound);
        if (!sql || points.isEmpty()) {
            return assembleTimeline(points, lower, upper, lowerBound, upperBound, null);
        }
        try {
            RemoteRDBStoreClient database = PostGISClient.getInstance().getRemoteStoreClient(Config.DATABASE);
            try (Connection connection = database.getConnection()) {
                connection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
                connection.setAutoCommit(false);
                JSONArray results = assembleTimeline(points, lower, upper, lowerBound, upperBound, connection);
                connection.commit();
                return results;
            }
        } catch (SQLException e) {
            throw new TimelineQueryException(e);
        }
    }

    private JSONArray assembleTimeline(JSONArray points, String lower, String upper,
            TimeBound lowerBound, TimeBound upperBound, Connection connection) {
        boolean sql = connection != null;
        TimeBound suppliedBound = lowerBound != null ? lowerBound : upperBound;
        Boolean useNumericTime = suppliedBound == null ? null : suppliedBound.numeric;
        JSONArray observations = new JSONArray();
        String template = sql ? null : loadTimelineTripQuery();
        Boolean hasTrips = null;
        Map<String, String> sqlTimeClasses = new HashMap<>();
        TimeSeriesClient<Object> client = sql ? timelineTimeSeriesClient(points.getJSONObject(0).getString("point")) : null;
        for (int i = 0; i < points.length(); i++) {
            String pointIri = points.getJSONObject(i).getString("point");
            JSONObject measures = getTimelineMeasures(pointIri);
            boolean labelled = measures.has("trip");
            JSONArray rows;
            if (sql) {
                String pointTimeClass = getTimeClass(pointIri);
                sqlTimeClasses.put(pointIri, pointTimeClass);
                rows = readTimelineObservationsSql(connection, client, pointIri, measures, pointTimeClass,
                        TimeBound.parse(lower, pointTimeClass), TimeBound.parse(upper, pointTimeClass));
            } else {
                String query = labelled ? template.replace("[TRIP_IRI]", measures.getString("trip"))
                        .replace("[SESSION_IRI]", measures.getString("session"))
                        : "PREFIX xsd: <http://www.w3.org/2001/XMLSchema#> "
                        + "PREFIX time: <http://www.w3.org/2006/time#> "
                        + "PREFIX timeseries: <https://www.theworldavatar.com/kg/ontotimeseries/> "
                        + "SELECT DISTINCT ?timestamp ?time_number WHERE { "
                        + "?observation timeseries:observationOf " + Rdf.iri(pointIri).getQueryString() + " . "
                        + "OPTIONAL { ?observation time:hasTime/time:inXSDDateTime ?timestamp . } "
                        + "OPTIONAL { ?observation time:hasTime/time:inTimePosition/time:numericPosition ?time_number . } "
                        + "[FILTER] }";
                rows = fetchTimelineObservations(this::queryOutgoingRange, query, lowerBound, upperBound);
            }
            if (!rows.isEmpty()) {
                if (hasTrips != null && hasTrips != labelled) {
                    throw new IllegalArgumentException("Trajectory sources must either all have trip labels or all omit them");
                }
                hasTrips = labelled;
            }
            for (int j = 0; j < rows.length(); j++) {
                observations.put(rows.getJSONObject(j).put("point", pointIri));
            }
        }
        boolean labelled = Boolean.TRUE.equals(hasTrips);
        JSONArray groups = labelled ? groupTripObservations(observations, useNumericTime, true)
                : groupUnlabelledObservations(observations, useNumericTime);
        Map<String, List<String>> exposureIrisByPoint = new HashMap<>();
        for (int i = 0; i < groups.length(); i++) {
            JSONObject group = groups.getJSONObject(i);
            JSONObject results = new JSONObject();
            JSONObject samples = group.getJSONObject("samples");
            for (String pointIri : samples.keySet()) {
                NativeTime sampleTime = NativeTime.fromJson(samples.getJSONObject(pointIri));
                JSONObject trajectoryResults = sql
                        ? readTimelineExposureSql(connection, client,
                                pointIri, sampleTime, sqlTimeClasses.get(pointIri),
                                exposureIrisByPoint.computeIfAbsent(pointIri,
                                        iri -> getRegisteredTimelineExposureIris(iri, client, connection)))
                        : getResultsTrajectory(pointIri, labelled ? group.getInt("trip") : null, sampleTime, false);
                mergeTimelineResults(results, trajectoryResults);
            }
            group.remove("samples");
            group.remove("sample_time");
            group.put("results", results);
        }
        return groups;
    }

    private List<String> getTimelineExposureIris(String pointIri) {
        Variable result = SparqlBuilder.var("result");
        SelectQuery query = Queries.SELECT();
        Variable timeSeries = query.var();
        query.select(result).distinct().where(
                Rdf.iri(pointIri).has(HAS_TIME_SERIES, timeSeries),
                result.has(HAS_TIME_SERIES, timeSeries).andIsA(PREFIX_EXPOSURE.iri("ExposureResult")))
                .prefix(PREFIX_TIMESERIES, PREFIX_EXPOSURE);
        JSONArray rows = queryOutgoing(query.getQueryString());
        List<String> iris = new ArrayList<>();
        for (int i = 0; i < rows.length(); i++) {
            iris.add(rows.getJSONObject(i).getString("result"));
        }
        return iris;
    }

    private List<String> getRegisteredTimelineExposureIris(String pointIri, TimeSeriesClient<Object> client,
            Connection connection) {
        List<String> iris = getTimelineExposureIris(pointIri);
        try {
            // A result may be published before its time-series registration exists.
            return iris.stream().filter(iri -> client.checkDataHasTimeSeries(iri, connection)).toList();
        } catch (RuntimeException e) {
            throw new TimelineQueryException(e);
        }
    }

    private JSONObject readTimelineExposureSql(Connection connection, TimeSeriesClient<Object> client,
            String pointIri, NativeTime sampleTime, String timeClass, List<String> exposureIris) {
        if (exposureIris.isEmpty()) {
            return new JSONObject();
        }
        Map<String, Double> values = new HashMap<>();
        Object time = sqlTimelineBound(TimeBound.parse(sampleTime.lexical, timeClass),
                timeClass, RoundingMode.UNNECESSARY);
        try {
            for (String exposureIri : exposureIris) {
                TimeSeries<Object> series = client.getTimeSeriesWithinBounds(
                        List.of(exposureIri), time, time, connection);
                for (Double value : series.getValuesAsDouble(exposureIri)) {
                    if (value != null) {
                        values.put(exposureIri, value);
                    }
                }
            }
        } catch (RuntimeException e) {
            throw new TimelineQueryException(e);
        }
        return formatTrajectoryResults(pointIri, values, false);
    }

    @SuppressWarnings("unchecked")
    private synchronized TimeSeriesClient<Object> timelineTimeSeriesClient(String pointIri) {
        if (sqlTimelineClient != null) {
            return sqlTimelineClient;
        }
        try {
            sqlTimelineClient = (TimeSeriesClient<Object>) TimeSeriesClientFactory.getInstance(federateClient, List.of(pointIri));
            return sqlTimelineClient;
        } catch (ReflectiveOperationException | RuntimeException e) {
            throw new TimelineQueryException(e);
        }
    }

    private static String loadTimelineTripQuery() {
        try (InputStream is = QueryClient.class.getResourceAsStream("timeline_trip_groups_query.sparql")) {
            return IOUtils.toString(is, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to read timeline_trip_groups_query.sparql", e);
        }
    }

    private JSONArray readTimelineObservationsSql(Connection connection, TimeSeriesClient<Object> client,
            String pointIri, JSONObject measures, String timeClass, TimeBound lowerBound, TimeBound upperBound) {
        validateBounds(lowerBound, upperBound);
        Object start = sqlTimelineBound(lowerBound, timeClass, RoundingMode.CEILING);
        Object end = sqlTimelineBound(upperBound, timeClass, RoundingMode.FLOOR);
        if (start instanceof Instant && end instanceof Instant && ((Instant) start).isAfter((Instant) end)) {
            return new JSONArray();
        }
        String tripIri = measures.optString("trip", null);
        String sessionIri = measures.optString("session", null);
        try {
            String observationIri = tripIri == null ? pointIri : tripIri;
            TimeSeries<Object> observations = client.getTimeSeriesWithinBounds(
                    List.of(observationIri), start, end, connection);
            TimeSeries<Object> sessions = null;
            if (tripIri != null && !observations.getTimes().isEmpty()) {
                sessions = client.getTimeSeriesWithinBounds(List.of(sessionIri), start, end, connection);
            }
            return sqlTimelineRows(observations, tripIri, sessions, sessionIri);
        } catch (RuntimeException e) {
            throw new TimelineQueryException(e);
        }
    }

    static JSONArray sqlTimelineRows(TimeSeries<?> observations, String tripIri,
            TimeSeries<?> sessions, String sessionIri) {
        Map<Object, String> sessionsByTime = new HashMap<>();
        if (sessions != null) {
            List<String> sessionIds = sessions.getValuesAsString(sessionIri);
            for (int i = 0; i < sessions.getTimes().size(); i++) {
                String sessionId = sessionIds.get(i);
                if (sessionId == null || sessionId.isBlank()) {
                    continue;
                }
                String previous = sessionsByTime.putIfAbsent(sessions.getTimes().get(i), sessionId);
                if (previous != null && !previous.equals(sessionId)) {
                    throw new IllegalStateException("Conflicting session IDs for the same observation");
                }
            }
        }
        List<Integer> trips = tripIri == null ? List.of() : observations.getValuesAsInteger(tripIri);
        JSONArray rows = new JSONArray();
        for (int i = 0; i < observations.getTimes().size(); i++) {
            Object time = observations.getTimes().get(i);
            JSONObject row = sqlTimelineTime(time);
            if (tripIri != null) {
                String session = sessionsByTime.get(time);
                if (session == null || session.isBlank()) {
                    throw new IllegalStateException("Every timeline observation must have an aligned session ID");
                }
                row.put("trip", trips.get(i)).put("session", session);
            }
            rows.put(row);
        }
        return rows;
    }

    private static Object sqlTimelineBound(TimeBound bound, String timeClass, RoundingMode rounding) {
        if (bound == null || !bound.numeric) {
            return bound == null ? null : bound.timestamp;
        }
        try {
            if (Instant.class.getName().equals(timeClass)) {
                return Instant.ofEpochMilli(bound.number.movePointRight(3).setScale(0, rounding).longValueExact());
            }
            switch (timeClass) {
                case "java.lang.Double":
                    return bound.number.doubleValue();
                case "java.lang.Float":
                    return bound.number.floatValue();
                case "java.lang.Long":
                    return bound.number.setScale(0, rounding).longValueExact();
                case "java.lang.Integer":
                    return bound.number.setScale(0, rounding).intValueExact();
                case "java.math.BigDecimal":
                    return bound.number;
                default:
                    throw new IllegalArgumentException("Unsupported numeric time class " + timeClass);
            }
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("Numeric bound cannot be represented as " + timeClass, e);
        }
    }

    private static JSONObject sqlTimelineTime(Object time) {
        JSONObject row = new JSONObject();
        if (time instanceof Instant) {
            // Sensor Logger publishes numeric observation time in epoch seconds at millisecond precision.
            return row.put("time_number", BigDecimal.valueOf(((Instant) time).toEpochMilli(), 3))
                    .put("timestamp", time.toString());
        }
        if (time instanceof Number) {
            return row.put("time_number", time);
        }
        String timestamp = time instanceof TemporalAccessor
                ? DateTimeFormatter.ISO_DATE_TIME.format((TemporalAccessor) time) : time.toString();
        return row.put("timestamp", timestamp);
    }

    static JSONArray fetchTimelineObservations(Function<String, JSONArray> execute, String template,
            TimeBound lower, TimeBound upper) {
        String query = template.replace("[FILTER]", buildTimeFilter(lower, upper));
        try {
            return execute.apply(query);
        } catch (JPSRuntimeException | QueryExceptionHTTP error) {
            if (!isTimelineRangeFailure(error)) {
                throw new TimelineQueryException(error);
            }
            LOGGER.warn("Timeline observation query interrupted; recovering with smaller time ranges");
            try {
                if (lower != null && !lower.numeric) lower = rangeBound(lower.timestamp.toString(), false);
                if (upper != null && !upper.numeric) upper = rangeBound(upper.timestamp.toString(), false);
                if (lower == null || upper == null) {
                    String extremaQuery = query.replaceFirst("SELECT DISTINCT [^{]+WHERE",
                            "SELECT (MIN(?timestamp) AS ?minTimestamp) (MAX(?timestamp) AS ?maxTimestamp) "
                            + "(MIN(?time_number) AS ?minNumber) (MAX(?time_number) AS ?maxNumber) WHERE");
                    JSONObject extrema = retrySparqlQuery(execute, extremaQuery).optJSONObject(0);
                    TimeBound supplied = lower != null ? lower : upper;
                    boolean numeric = supplied != null ? supplied.numeric : extrema != null && extrema.has("minNumber");
                    String suffix = numeric ? "Number" : "Timestamp";
                    if (extrema == null || !extrema.has("min" + suffix) || !extrema.has("max" + suffix)) {
                        throw new IllegalStateException("Cannot split timeline query without usable time bounds", error);
                    }
                    if (lower == null) lower = rangeBound(extrema.getString("min" + suffix), numeric);
                    if (upper == null) upper = rangeBound(extrema.getString("max" + suffix), numeric);
                }
                JSONArray rows = new JSONArray();
                splitTimelineRange(execute, template, lower, upper, true, 0, rows, error);
                return rows;
            } catch (RuntimeException recoveryError) {
                throw new TimelineQueryException(recoveryError);
            }
        }
    }

    private static void splitTimelineRange(Function<String, JSONArray> execute, String template,
            TimeBound lower, TimeBound upper, boolean inclusiveUpper,
            int depth, JSONArray rows, RuntimeException failure) {
        if (depth >= 12) {
            throw new IllegalStateException("Timeline time-range recovery reached its depth limit", failure);
        }
        TimeBound midpoint = lower.midpoint(upper);
        if (lower.compareTo(midpoint) >= 0 || midpoint.compareTo(upper) >= 0) {
            throw new IllegalStateException("Timeline time range cannot be split further", failure);
        }
        fetchTimelineRange(execute, template, lower, midpoint, false, depth + 1, rows);
        fetchTimelineRange(execute, template, midpoint, upper, inclusiveUpper, depth + 1, rows);
    }

    private static void fetchTimelineRange(Function<String, JSONArray> execute, String template,
            TimeBound lower, TimeBound upper, boolean inclusiveUpper,
            int depth, JSONArray rows) {
        JSONArray batch;
        try {
            batch = execute.apply(template.replace("[FILTER]", buildTimeFilter(lower, upper, inclusiveUpper)));
        } catch (JPSRuntimeException | QueryExceptionHTTP error) {
            if (!isTimelineRangeFailure(error)) throw error;
            splitTimelineRange(execute, template, lower, upper, inclusiveUpper, depth, rows, error);
            return;
        }
        for (Object row : batch) rows.put(row);
    }

    private static boolean isTimelineRangeFailure(Throwable error) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (cause instanceof EOFException || cause instanceof SocketTimeoutException
                    || cause instanceof HttpTimeoutException) return true;
            String detail = cause instanceof QueryExceptionHTTP ? ((QueryExceptionHTTP) cause).getResponse() : null;
            String message = cause instanceof JPSRuntimeException ? "" : String.valueOf(cause.getMessage());
            String reason = (message + " " + detail).toLowerCase(Locale.ROOT);
            for (String marker : List.of("eofexception", "end of input", "timed out", "timeout", "connection reset",
                    "premature end", "incomplete read", "unterminated string")) {
                if (reason.contains(marker)) return true;
            }
        }
        return false;
    }

    private static TimeBound rangeBound(String value, boolean numeric) {
        if (numeric) return TimeBound.numeric(value);
        TemporalAccessor parsed = DateTimeFormatter.ISO_DATE_TIME.parse(value);
        return new TimeBound(null, parsed.isSupported(ChronoField.OFFSET_SECONDS)
                ? OffsetDateTime.from(parsed) : LocalDateTime.from(parsed));
    }

    static boolean missingMetadata(JSONArray results, Set<String> expected) {
        Set<String> absent = new HashSet<>(expected);
        for (int i = 0; i < results.length(); i++) {
            absent.remove(results.getJSONObject(i).getString("result"));
        }
        return !absent.isEmpty();
    }

    private static Long lastRefresh;

    private static synchronized void refreshOutgoing() {
        if (lastRefresh != null && System.nanoTime() - lastRefresh < 60_000_000_000L) return;
        LOGGER.warn("Refreshing RDF4J outgoing repository cache before retry");
        try {
            Rdf4jClient.getInstance().refreshRepositoryCache(Rdf4jService.OUT_STACK_REPO_ID);
        } catch (Exception failure) {
            LOGGER.warn("Outgoing cache refresh failed, continuing query recovery", failure);
        } finally {
            lastRefresh = System.nanoTime();
        }
    }

    private JSONArray queryOutgoing(String query) {
        return queryOutgoing(query, rows -> false);
    }

    private JSONArray queryOutgoing(String query, Predicate<JSONArray> missingRequiredData) {
        return retrySparqlQuery(federateClient::executeQuery, query, QueryClient::refreshOutgoing, missingRequiredData);
    }

    // Preserve the exception type expected by range splitting.
    private JSONArray queryOutgoingRange(String query) {
        try {
            return federateClient.executeQuery(query);
        } catch (RuntimeException failure) {
            if (!isRetryableSparqlFailure(failure)) throw failure;
            refreshOutgoing();
            return federateClient.executeQuery(query);
        }
    }
    static JSONArray executeSparqlQuery(RemoteStoreClient store, String query) {
        return retrySparqlQuery(store::executeQuery, query);
    }

    static JSONArray retrySparqlQuery(Function<String, JSONArray> execute, String query) {
        return retrySparqlQuery(execute, query, () -> {}, rows -> false);
    }

    static JSONArray retrySparqlQuery(Function<String, JSONArray> execute, String query,
            Runnable refresh, Predicate<JSONArray> missingRequiredData) {
        final int maxAttempts = 3;
        for (int attempt = 1; ; attempt++) {
            JSONArray rows;
            try {
                rows = execute.apply(query);
            } catch (RuntimeException error) {
                if (attempt == maxAttempts || !isRetryableSparqlFailure(error)) {
                    throw new SparqlQueryException(error);
                }
                if (attempt == 1) refresh.run();
                LOGGER.warn("SPARQL query failed on attempt {} of {}; retrying", attempt, maxAttempts);
                try {
                    Thread.sleep(250L * attempt);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new SparqlQueryException(interrupted);
                }
                continue;
            }
            if (attempt != 1 || !missingRequiredData.test(rows)) return rows;
            LOGGER.warn("Required metadata missing from outgoing query, retrying");
            refresh.run();
        }
    }

    private static boolean isRetryableSparqlFailure(Throwable error) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (cause instanceof QueryExceptionHTTP) {
                int status = ((QueryExceptionHTTP) cause).getStatusCode();
                if (status >= 400) {
                    return status == 500 || status == 502 || status == 503 || status == 504;
                }
            }
            if (cause instanceof EOFException || cause instanceof SocketException
                    || cause instanceof SocketTimeoutException || cause instanceof HttpTimeoutException) {
                return true;
            }
        }
        return isTimelineRangeFailure(error);
    }

    static class SparqlQueryException extends RuntimeException {
        SparqlQueryException(Throwable cause) {
            super(cause);
        }
    }

    static class TimelineQueryException extends SparqlQueryException {
        TimelineQueryException(Throwable cause) {
            super(cause);
        }
    }

    private JSONObject getTimelineMeasures(String pointIri) {
        JSONObject measures = timelineMeasuresByPoint.computeIfAbsent(pointIri, iri -> {
            JSONObject fetched = queryTimelineMeasures(iri);
            // Trip Agent can add a trip measure after a trajectory has been seen.
            return fetched.has("trip") ? fetched : null;
        });
        return measures == null ? new JSONObject() : measures;
    }

    private JSONObject queryTimelineMeasures(String pointIri) {
        String query = "SELECT DISTINCT ?trip ?session WHERE { "
                + Rdf.iri(pointIri).getQueryString()
                + " <https://www.theworldavatar.com/kg/ontotimeseries/hasTimeSeries> ?ts . "
                + "OPTIONAL { ?trip <https://www.theworldavatar.com/kg/ontotimeseries/hasTimeSeries> ?ts ; "
                + "a <https://www.theworldavatar.com/kg/ontoexposure/Trip> . "
                + "OPTIONAL { ?session <https://www.theworldavatar.com/kg/ontotimeseries/hasTimeSeries> ?ts ; "
                + "a <https://www.theworldavatar.com/kg/ontodevice/SessionID> . } } }";
        JSONArray result = queryOutgoing(query, JSONArray::isEmpty);
        if (result.length() != 1) {
            throw new IllegalStateException("Timeline trajectory has missing or ambiguous measures: " + pointIri);
        }
        JSONObject measures = result.getJSONObject(0);
        if (measures.has("trip") && (!measures.has("session") || measures.getString("session").isBlank())) {
            throw new IllegalStateException("Timeline trajectory with trips requires a session-ID measure: " + pointIri);
        }
        return measures;
    }

    static JSONArray groupUnlabelledObservations(JSONArray observations, Boolean useNumericTime) {
        JSONArray copies = new JSONArray();
        for (int i = 0; i < observations.length(); i++) {
            copies.put(new JSONObject(observations.getJSONObject(i).toString()).put("trip", 0));
        }
        JSONArray groups = groupTripObservations(copies, useNumericTime, false);
        if (!groups.isEmpty()) {
            groups.getJSONObject(0).put("key", "trajectory").put("trip", JSONObject.NULL);
        }
        return groups;
    }

    private static boolean isNonNumericBound(String value) {
        if (value == null) {
            return false;
        }
        try {
            new BigDecimal(value.strip());
            return false;
        } catch (NumberFormatException e) {
            return true;
        }
    }

    private String getTimeClass(String pointIri) {
        return timeClassesByPoint.computeIfAbsent(pointIri, this::queryTimeClass);
    }

    private String queryTimeClass(String pointIri) {
        SelectQuery query = Queries.SELECT();
        Variable timeClass = query.var();
        Variable timeSeries = query.var();
        query.select(timeClass).where(
                Rdf.iri(pointIri).has(HAS_TIME_SERIES, timeSeries),
                timeSeries.has(HAS_TIME_CLASS, timeClass)).prefix(PREFIX_TIMESERIES).distinct();
        JSONArray result = queryOutgoing(query.getQueryString(), JSONArray::isEmpty);
        if (result.length() != 1) {
            throw new IllegalStateException("Point IRI must declare exactly one time class: " + pointIri);
        }
        return result.getJSONObject(0).getString(timeClass.getVarName());
    }

    private static String buildTimeFilter(TimeBound lower, TimeBound upper) {
        return buildTimeFilter(lower, upper, true);
    }

    private static String buildTimeFilter(TimeBound lower, TimeBound upper, boolean inclusiveUpper) {
        if (lower == null && upper == null) {
            return "";
        }
        TimeBound representative = lower != null ? lower : upper;
        String variable = representative.numeric ? "?time_number" : "?timestamp";
        List<String> conditions = new ArrayList<>();
        if (lower != null) {
            conditions.add(variable + " >= " + lower.sparqlValue());
        }
        if (upper != null) {
            conditions.add(variable + (inclusiveUpper ? " <= " : " < ") + upper.sparqlValue());
        }
        return "FILTER (" + String.join(" && ", conditions) + ")";
    }

    private static void validateBounds(TimeBound lower, TimeBound upper) {
        if (lower == null || upper == null) {
            return;
        }
        if (lower.numeric != upper.numeric) {
            throw new IllegalArgumentException("lowerbound and upperbound must use the same time representation");
        }
        if (lower.compareTo(upper) > 0) {
            throw new IllegalArgumentException("lowerbound must not be greater than upperbound");
        }
    }

    static void putTrajectoryValue(JSONObject target, String distance, String bounds, String value) {
        JSONObject entry = new JSONObject();
        entry.put(distance, bounds == null ? value : new JSONObject().put("collapse", true).put(bounds, value));
        mergeTimelineResults(target, entry);
    }

    static void mergeTimelineResults(JSONObject target, JSONObject source) {
        mergeTimelineResults(target, source, "");
        addDisplayOrder(target);
    }

    private static void mergeTimelineResults(JSONObject target, JSONObject source, String path) {
        for (String key : source.keySet()) {
            Object value = source.get(key);
            String location = path.isEmpty() ? key : path + " / " + key;
            if (!target.has(key)) {
                target.put(key, value);
            } else if (value instanceof JSONObject && target.get(key) instanceof JSONObject) {
                mergeTimelineResults(target.getJSONObject(key), (JSONObject) value, location);
            } else if (key.equals("display_order") && value instanceof JSONArray) {
                Set<String> entries = new HashSet<>();
                target.getJSONArray(key).forEach(v -> entries.add(v.toString()));
                ((JSONArray) value).forEach(v -> entries.add(v.toString()));
                List<String> sorted = new ArrayList<>(entries);
                sorted.sort(QueryClient::compareDisplayKeys);
                target.put(key, sorted);
            } else if ((key.endsWith(" m") || key.equals("-"))
                    && (value instanceof JSONObject || target.get(key) instanceof JSONObject)) {
                JSONObject existing = target.get(key) instanceof JSONObject ? target.getJSONObject(key)
                        : new JSONObject().put("collapse", true).put("No bounds", target.get(key));
                JSONObject incoming = value instanceof JSONObject ? (JSONObject) value
                        : new JSONObject().put("No bounds", value);
                mergeTimelineResults(existing, incoming, location);
                target.put(key, existing);
            } else if (!target.get(key).equals(value)) {
                throw new IllegalStateException("Conflicting exposure results across point series for " + location);
            }
        }
    }

    JSONArray getResultsTrajectoryRange(String iri, double lower, double upper) {
        String tripIri = getTripIri(iri);
        if (tripIri == null) {
            throw new IllegalArgumentException("Trajectory must contain trip information");
        }
        String query;
        try (InputStream is = QueryClient.class.getResourceAsStream("trip_groups_query.sparql")) {
            query = IOUtils.toString(is, StandardCharsets.UTF_8).replace("[TRIP_IRI]", tripIri)
                    .replace("[FILTER]", buildTimeFilter(TimeBound.numeric(String.valueOf(lower)),
                            TimeBound.numeric(String.valueOf(upper))));
        } catch (IOException e) {
            throw new IllegalStateException("Failed to read trip_groups_query.sparql", e);
        }
        // The SPARQL filter is inclusive and uses the native numeric representation.
        JSONArray groups = groupTripObservations(queryOutgoing(query), true);
        for (int i = 0; i < groups.length(); i++) {
            JSONObject group = groups.getJSONObject(i);
            NativeTime sampleTime = NativeTime.fromJson(group.getJSONObject("sample_time"));
            group.remove("sample_time");
            group.put("results", getResultsTrajectory(iri, group.getInt("trip"), sampleTime));
        }
        // Preserve the chronological order established by groupTripObservations.
        return groups;
    }

    static JSONArray groupTripObservations(JSONArray observations) {
        return groupTripObservations(observations, null);
    }

    static JSONArray groupTripObservations(JSONArray observations, Boolean useNumericTime) {
        return groupTripObservations(observations, useNumericTime, false);
    }

    static JSONArray groupTripObservations(JSONArray observations, Boolean useNumericTime, boolean sessionAware) {
        List<JSONObject> rows = new ArrayList<>();
        java.util.Map<String, String> sessionsByObservation = new java.util.HashMap<>();
        for (int i = 0; i < observations.length(); i++) {
            JSONObject row = observations.getJSONObject(i);
            NativeTime time = NativeTime.fromQueryRow(row, useNumericTime);
            if (sessionAware) {
                if (row.isNull("session") || row.getString("session").isBlank()) {
                    throw new IllegalStateException("Every timeline observation must have an aligned session ID");
                }
                String observation = row.optString("point") + "|" + time.toJson().toString();
                String previousSession = sessionsByObservation.putIfAbsent(observation, row.getString("session"));
                if (previousSession != null && !previousSession.equals(row.getString("session"))) {
                    throw new IllegalStateException("Conflicting session IDs for the same observation");
                }
            }
            row.put("native_time", time.toJson());
            rows.add(row);
        }
        rows.sort((left, right) -> {
            int comparison = NativeTime.fromJson(left.getJSONObject("native_time"))
                    .compareTo(NativeTime.fromJson(right.getJSONObject("native_time")));
            return comparison != 0 || !sessionAware ? comparison
                    : left.optString("point").compareTo(right.optString("point"));
        });
        for (int i = 0; i < rows.size(); i++) {
            NativeTime time = NativeTime.fromJson(rows.get(i).getJSONObject("native_time"));
            if (i > 0 && time.compareTo(NativeTime.fromJson(
                    rows.get(i - 1).getJSONObject("native_time"))) == 0
                    && rows.get(i).getInt("trip") != rows.get(i - 1).getInt("trip")) {
                throw new IllegalStateException("Conflicting trip indices at time " + time);
            }
        }
        JSONArray groups = new JSONArray();
        int stay = 0;
        Set<String> keys = new HashSet<>();
        for (int first = 0; first < rows.size();) {
            int trip = rows.get(first).getInt("trip");
            int end = first + 1;
            while (end < rows.size() && rows.get(end).getInt("trip") == trip
                    && (!sessionAware || trip != 0 || rows.get(end).getString("session")
                            .equals(rows.get(first).getString("session")))) {
                end++;
            }
            String key = trip == 0 ? "stay-" + (++stay) : "trip-" + trip;
            if (!keys.add(key)) {
                throw new IllegalStateException("Nonzero trip index occurs in multiple separate groups: " + trip);
            }
            NativeTime startTime = NativeTime.fromJson(rows.get(first).getJSONObject("native_time"));
            NativeTime endTime = NativeTime.fromJson(rows.get(end - 1).getJSONObject("native_time"));
            JSONObject group = new JSONObject();
            group.put("key", key);
            group.put("trip", trip);
            group.put("sample_time", startTime.toJson());
            JSONObject samples = new JSONObject();
            for (int i = first; i < end; i++) {
                JSONObject row = rows.get(i);
                if (row.has("point") && !samples.has(row.getString("point"))) {
                    samples.put(row.getString("point"), row.getJSONObject("native_time"));
                }
            }
            if (!samples.isEmpty()) {
                group.put("samples", samples);
            }
            if (trip == 0) {
                group.put("lowerbound", startTime.outputValue());
                group.put("upperbound", endTime.outputValue());
            }
            groups.put(group);
            first = end;
        }
        return groups;
    }

    static final class TimeBound implements Comparable<TimeBound> {
        private final boolean numeric;
        private final BigDecimal number;
        private final Object timestamp;

        private TimeBound(BigDecimal number, Object timestamp) {
            this.numeric = number != null;
            this.number = number;
            this.timestamp = timestamp;
        }

        static TimeBound parse(String value, String timeClass) {
            if (value == null) {
                return null;
            }
            String candidate = value.strip();
            try {
                return numeric(candidate);
            } catch (NumberFormatException e) {
                if (timeClass == null) {
                    throw new IllegalArgumentException("A time class is required for non-numeric bounds", e);
                }
                try {
                    return new TimeBound(null, parseTimestamp(timeClass, candidate));
                } catch (RuntimeException factoryError) {
                    throw new IllegalArgumentException(
                            "Bound is neither numeric nor parseable as " + timeClass + ": " + value,
                            factoryError);
                }
            }
        }

        static TimeBound numeric(String value) {
            BigDecimal number = new BigDecimal(value);
            return new TimeBound(number, null);
        }

        String sparqlValue() {
            if (numeric) return "\"" + number.toPlainString() + "\"^^xsd:double";
            String lexical = timestamp instanceof LocalDateTime || timestamp instanceof OffsetDateTime
                    ? DateTimeFormatter.ISO_DATE_TIME.format((TemporalAccessor) timestamp) : timestamp.toString();
            return "\"" + escapeSparql(lexical) + "\"^^xsd:dateTime";
        }

        TimeBound midpoint(TimeBound upper) {
            if (numeric) {
                return new TimeBound(number.add(upper.number).divide(BigDecimal.valueOf(2)), null);
            }
            if (timestamp instanceof OffsetDateTime) {
                OffsetDateTime start = (OffsetDateTime) timestamp;
                return new TimeBound(null, start.plus(Duration.between(start, (OffsetDateTime) upper.timestamp).dividedBy(2)));
            }
            LocalDateTime start = (LocalDateTime) timestamp;
            return new TimeBound(null, start.plus(Duration.between(start, (LocalDateTime) upper.timestamp).dividedBy(2)));
        }

        @Override
        public int compareTo(TimeBound other) {
            if (numeric) {
                return number.compareTo(other.number);
            }
            return compareTimestamps(timestamp, other.timestamp);
        }
    }

    private static final class NativeTime implements Comparable<NativeTime> {
        private final boolean numeric;
        private final BigDecimal number;
        private final String lexical;

        private NativeTime(BigDecimal number, String lexical) {
            this.numeric = number != null;
            this.number = number;
            this.lexical = lexical;
        }

        static NativeTime numeric(String value) {
            try {
                BigDecimal number = new BigDecimal(value);
                return new NativeTime(number, number.toPlainString());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("time_as_number must be numeric", e);
            }
        }

        static NativeTime fromQueryRow(JSONObject row, Boolean useNumericTime) {
            boolean hasTimestamp = row.has("timestamp");
            boolean hasNumber = row.has("time_number");
            boolean selectNumber = Boolean.TRUE.equals(useNumericTime)
                    || (useNumericTime == null && hasNumber);
            if (selectNumber) {
                if (!hasNumber) {
                    throw new IllegalStateException("Numeric bounds require numeric trip observation times");
                }
                return numeric(row.get("time_number").toString());
            }
            if (!hasTimestamp) {
                throw new IllegalStateException("Timestamp bounds require timestamp trip observation times");
            }
            String lexical = row.get("timestamp").toString();
            try {
                DatatypeFactory.newInstance().newXMLGregorianCalendar(lexical);
                return new NativeTime(null, lexical);
            } catch (DatatypeConfigurationException | IllegalArgumentException e) {
                throw new IllegalStateException("RDF timestamp is not a valid xsd:dateTime value", e);
            }
        }

        static NativeTime fromJson(JSONObject json) {
            if (json.getBoolean("numeric")) {
                return numeric(json.getString("value"));
            }
            String lexical = json.getString("value");
            return new NativeTime(null, lexical);
        }

        JSONObject toJson() {
            return new JSONObject().put("numeric", numeric).put("value", lexical);
        }

        Object outputValue() {
            return numeric ? number : lexical;
        }

        String predicate() {
            return numeric
                    ? "time:hasTime/time:inTimePosition/time:numericPosition"
                    : "time:hasTime/time:inXSDDateTime";
        }

        String sparqlValue() {
            return numeric ? "\"" + number.toPlainString() + "\"^^xsd:double"
                    : "\"" + escapeSparql(lexical) + "\"^^xsd:dateTime";
        }

        @Override
        public int compareTo(NativeTime other) {
            if (numeric != other.numeric) {
                throw new IllegalStateException("Timeline mixes numeric and timestamp RDF time representations");
            }
            return numeric ? number.compareTo(other.number) : compareRdfTimestamps(lexical, other.lexical);
        }

        @Override
        public String toString() {
            return lexical;
        }
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    private static int compareTimestamps(Object left, Object right) {
        if (!left.getClass().equals(right.getClass()) || !(left instanceof Comparable)) {
            throw new IllegalStateException("Time class must produce mutually comparable timestamp objects");
        }
        return ((Comparable) left).compareTo(right);
    }

    private static int compareRdfTimestamps(String left, String right) {
        try {
            DatatypeFactory factory = DatatypeFactory.newInstance();
            XMLGregorianCalendar leftTime = factory.newXMLGregorianCalendar(left);
            XMLGregorianCalendar rightTime = factory.newXMLGregorianCalendar(right);
            int comparison = leftTime.compare(rightTime);
            if (comparison == DatatypeConstants.INDETERMINATE) {
                throw new IllegalStateException("Timestamp values do not have a determinate chronological order");
            }
            return comparison;
        } catch (DatatypeConfigurationException | IllegalArgumentException e) {
            throw new IllegalStateException("RDF timestamp is not a valid xsd:dateTime value", e);
        }
    }

    private static Object parseTimestamp(String timeClass, String value) {
        Object result = TimeSeriesClientFactory.timestampFactory(timeClass, value);
        // jps-base-lib 1.49.0 returns the single-value overload as a one-item list.
        if (result instanceof List<?>) {
            List<?> values = (List<?>) result;
            if (values.size() != 1) {
                throw new IllegalStateException("Timestamp factory did not return exactly one value");
            }
            return values.get(0);
        }
        return result;
    }

    private static String escapeSparql(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"")
                .replace("\r", "\\r").replace("\n", "\\n");
    }

    /**
     * parse something like "1000"^^<http://www.w3.org/2001/XMLSchema#integer>
     */
    private double parseRdfLiteral(String literal) {
        try {
            return Double.parseDouble(literal);
        } catch (NumberFormatException e) {
            int start = literal.indexOf('"') + 1;
            int end = literal.indexOf('"', start);

            String value = literal.substring(start, end);
            return Double.parseDouble(value);
        }
    }
}
