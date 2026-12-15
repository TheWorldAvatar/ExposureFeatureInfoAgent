package cares.cam.ac.uk;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Map;
import java.util.concurrent.Semaphore;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.servlet.ServletException;
import javax.servlet.annotation.WebServlet;
import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import javax.ws.rs.core.Response;
import org.apache.http.entity.ContentType;

import org.json.JSONException;
import org.json.JSONArray;
import org.json.JSONObject;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

@WebServlet(urlPatterns = { ExposureFeatureInfoAgent.STANDARD_ROUTE, ExposureFeatureInfoAgent.TRAJECTORY_ROUTE,
        ExposureFeatureInfoAgent.SQL_ROUTE, ExposureFeatureInfoAgent.TIMELINE_ROUTE, ExposureFeatureInfoAgent.SQL_TIMELINE_ROUTE,
        ExposureFeatureInfoAgent.DATASETS_ROUTE, ExposureFeatureInfoAgent.GVI_ROUTE, ExposureFeatureInfoAgent.DICTIONARY_ROUTE })
public class ExposureFeatureInfoAgent extends HttpServlet {
    private static final Logger LOGGER = LogManager.getLogger(ExposureFeatureInfoAgent.class);
    static final String STANDARD_ROUTE = "/feature-info-agent/get";
    static final String SQL_ROUTE = "/sql/feature-info-agent/get";
    static final String TRAJECTORY_ROUTE = "/trajectory/feature-info-agent/get";
    static final String TIMELINE_ROUTE = "/timeline";
    static final String SQL_TIMELINE_ROUTE = "/sql/timeline";
    static final String DATASETS_ROUTE = "/timeline/getDatasets";
    static final String GVI_ROUTE = "/gvi/feature-info-agent/get";
    static final String DICTIONARY_ROUTE = "/dictionary/metadata";
    private static final Pattern GVI_PARAMETER = Pattern.compile("^(\\d{4})_(h[1-5])_ge$");
    QueryClient queryClient;
    private final TimelineAuthentication timelineAuthentication = new TimelineAuthentication();
    private final Semaphore getRequestSlots = new Semaphore(Config.MAX_CONCURRENT_GET_REQUESTS);

    @Override
    public void doPost(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        resp.setContentType("application/json");
        resp.setCharacterEncoding("UTF-8");
        if (!DICTIONARY_ROUTE.equals(req.getServletPath())) {
            resp.setStatus(HttpServletResponse.SC_METHOD_NOT_ALLOWED);
            resp.getWriter().write(new JSONObject().put("error", "POST is only supported for " + DICTIONARY_ROUTE).toString());
            return;
        }
        try {
            JSONObject request = new JSONObject(req.getReader().lines().collect(java.util.stream.Collectors.joining("\n")));
            resp.getWriter().write(queryClient.initialiseDictionary(request).toString());
        } catch (IllegalArgumentException | JSONException e) {
            resp.setStatus(HttpServletResponse.SC_BAD_REQUEST);
            resp.getWriter().write(new JSONObject().put("error", e.getMessage()).toString());
        } catch (RuntimeException e) {
            LOGGER.error("Dictionary metadata operation failed", e);
            resp.setStatus(HttpServletResponse.SC_INTERNAL_SERVER_ERROR);
            resp.getWriter().write(new JSONObject().put("error", "Dictionary metadata operation failed; check server logs").toString());
        }
    }

    @Override
    public void doGet(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        if (DICTIONARY_ROUTE.equals(req.getServletPath())) {
            resp.setStatus(HttpServletResponse.SC_METHOD_NOT_ALLOWED);
            resp.setHeader("Allow", "POST");
            return;
        }
        if (!getRequestSlots.tryAcquire()) {
            resp.setStatus(HttpServletResponse.SC_SERVICE_UNAVAILABLE);
            resp.setHeader("Retry-After", "1");
            resp.setContentType("application/json");
            resp.setCharacterEncoding("UTF-8");
            resp.getWriter().write(new JSONObject().put("error", "Agent is busy. Try again shortly.").toString());
            return;
        }
        try {
            handleGet(req, resp);
        } finally {
            getRequestSlots.release();
        }
    }

    private void handleGet(HttpServletRequest req, HttpServletResponse resp) {
        String iri = req.getParameter("iri");
        if (iri == null) {
            LOGGER.info("Received GET {}", req.getServletPath());
        } else {
            LOGGER.info("Received GET {} for iri = <{}>", req.getServletPath(), iri);
        }

        JSONObject response = new JSONObject();
        JSONArray arrayResponse = null;
        int status = Response.Status.OK.getStatusCode();
        boolean sqlTimeline = SQL_TIMELINE_ROUTE.equals(req.getServletPath());
        boolean timeline = sqlTimeline || TIMELINE_ROUTE.equals(req.getServletPath());
        if (timeline
                || req.getServletPath().equals(DATASETS_ROUTE)) {
            try {
                String userId = timelineAuthentication.authenticate(req.getHeader("Authorization"));
                if (req.getServletPath().equals(DATASETS_ROUTE)) {
                    arrayResponse = queryClient.getDatasets(req.getParameter("rdf_type"));
                } else {
                    arrayResponse = queryClient.getTimelineResults(userId,
                            req.getParameter("lowerbound"), req.getParameter("upperbound"), sqlTimeline);
                }
            } catch (TimelineAuthentication.AuthenticationException e) {
                status = Response.Status.UNAUTHORIZED.getStatusCode();
                resp.setHeader("WWW-Authenticate", "Bearer");
                response.put("error", e.getMessage());
            } catch (QueryClient.SparqlQueryException e) {
                LOGGER.error("Query failed for {}", req.getServletPath(), e);
                status = HttpServletResponse.SC_BAD_GATEWAY;
                if (timeline) {
                    response.put("error", "Timeline query failed before all data could be retrieved")
                            .put("incomplete", true);
                } else {
                    response.put("error", "Dataset query failed");
                }
            } catch (IllegalArgumentException e) {
                status = Response.Status.BAD_REQUEST.getStatusCode();
                response.put("error", e.getMessage());
            }
        } else if (req.getServletPath().equals(GVI_ROUTE)) {
            try {
                response.put("meta", formatGviParameters(req.getParameterMap()));
            } catch (IllegalArgumentException e) {
                status = Response.Status.BAD_REQUEST.getStatusCode();
                response.put("error", e.getMessage());
            }
        } else if (req.getServletPath().equals(STANDARD_ROUTE)) {
            response.put("meta", queryClient.getExposureResults(iri));
        } else if (req.getServletPath().equals(SQL_ROUTE)) {
            response.put("meta", queryClient.getExposureResultsSql(iri));
        } else if (req.getServletPath().equals(TRAJECTORY_ROUTE)) {
            String tripIndexString = req.getParameter("trip");
            String time = req.getParameter("time_as_number");

            if (tripIndexString != null) {
                // query result specific to the trip index
                int tripIndex = Integer.parseInt(req.getParameter("trip"));
                response.put("meta", queryClient.getResultsTrajectory(iri, tripIndex, time));
            } else {
                //
                response.put("meta", queryClient.getResultsTrajectory(iri, null, time));
            }
        }

        try {
            resp.setStatus(status);
            resp.setContentType(ContentType.APPLICATION_JSON.getMimeType());
            resp.setCharacterEncoding("UTF-8");
            resp.getOutputStream().write(
                    (arrayResponse != null ? arrayResponse.toString() : response.toString())
                            .getBytes(StandardCharsets.UTF_8));
        } catch (IOException e) {
            LOGGER.error(e.getMessage());
            LOGGER.error("Failed to write HTTP response");
        } catch (JSONException e) {
            LOGGER.error(e.getMessage());
            LOGGER.error("Failed to create JSON object for HTTP response");
        }
    }

    static JSONObject formatGviParameters(Map<String, String[]> parameters) {
        JSONObject result = new JSONObject();
        parameters.forEach((name, values) -> {
            Matcher matcher = GVI_PARAMETER.matcher(name);
            if (!matcher.matches()) {
                return;
            }
            if (values == null || values.length != 1 || values[0] == null) {
                throw new IllegalArgumentException("Expected one numeric value for " + name);
            }
            BigDecimal value;
            try {
                value = new BigDecimal(values[0].trim()).setScale(4, RoundingMode.HALF_UP);
            } catch (NumberFormatException | ArithmeticException e) {
                throw new IllegalArgumentException("Invalid numeric value for " + name);
            }
            String year = matcher.group(1);
            if (!result.has(year)) {
                result.put(year, new JSONObject().put("collapse", true));
            }
            result.getJSONObject(year).put(matcher.group(2), value);
        });
        return result;
    }

    @Override
    public void init() throws ServletException {
        queryClient = new QueryClient();
    }

}
