package com.eadx.bol.odptokafka.app.controller;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.mvc.method.RequestMappingInfo;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * The read credential may only read. Every handler mapping of the application's controllers is read from
 * the handler mapping, not from a hand-kept list: a state-changing route (any method but GET, or no method
 * restriction at all) answers 403 to the read credential and lets the operator through; a GET route lets the
 * read credential through. "Through" means the security chain answered neither 401 nor 403; what the handler
 * then answers with the doubles in place is not this test's concern.
 */
class UserRolesTest extends RestSliceTest {

    private static final String CONTROLLER_PACKAGE = "com.eadx.bol.odptokafka.app.controller";
    private static final Pattern PATH_VARIABLE = Pattern.compile("\\{([^}/]+)}");
    private static final Set<Integer> REFUSED = Set.of(
            HttpStatus.UNAUTHORIZED.value(), HttpStatus.FORBIDDEN.value());

    @Autowired
    @Qualifier("requestMappingHandlerMapping")
    private RequestMappingHandlerMapping handlerMapping;

    private record Route(HttpMethod method, String pattern) {

        boolean changesState() {
            return !HttpMethod.GET.equals(method);
        }

        String requestPath() {
            return PATH_VARIABLE.matcher(pattern).replaceAll(variable ->
                    "isMaster".equals(variable.group(1)) ? "true" : SAMPLE);
        }

        @Override
        public String toString() {
            return method.name() + " " + pattern;
        }
    }

    private List<Route> controllerRoutes() {
        List<Route> routes = new ArrayList<>();
        for (Map.Entry<RequestMappingInfo, HandlerMethod> entry : handlerMapping.getHandlerMethods().entrySet()) {
            if (!CONTROLLER_PACKAGE.equals(entry.getValue().getBeanType().getPackageName())) {
                continue;
            }
            Set<RequestMethod> methods = entry.getKey().getMethodsCondition().getMethods();
            Set<RequestMethod> sent = methods.isEmpty() ? Set.of(RequestMethod.POST) : methods;
            for (String pattern : entry.getKey().getPatternValues()) {
                for (RequestMethod method : sent) {
                    routes.add(new Route(method.asHttpMethod(), pattern));
                }
            }
        }
        routes.sort(Comparator.comparing(Route::pattern).thenComparing(route -> route.method().name()));
        return routes;
    }

    private int statusOf(Route route, UnaryOperator<MockHttpServletRequestBuilder> credential) throws Exception {
        return mvc.perform(credential.apply(request(route.method(), route.requestPath())))
                .andReturn().getResponse().getStatus();
    }

    @Test
    @DisplayName("the loop sees POST, PUT and GET routes")
    void theLoopSeesPostPutAndGetRoutes() {
        assertThat(controllerRoutes()).extracting(Route::method)
                .contains(HttpMethod.POST, HttpMethod.PUT, HttpMethod.GET);
    }

    @Test
    @DisplayName("each state-changing route refuses the read credential")
    void eachStateChangingRouteRefusesTheReadCredential() throws Exception {
        List<String> admitted = new ArrayList<>();
        for (Route route : controllerRoutes()) {
            if (!route.changesState()) {
                continue;
            }
            int status = statusOf(route, RestSliceTest::asReader);
            if (status != HttpStatus.FORBIDDEN.value()) {
                admitted.add(route + " answered " + status);
            }
        }

        assertThat(admitted).as("state-changing routes that did not answer 403 to the read credential").isEmpty();
    }

    @Test
    @DisplayName("each state-changing route admits the operator")
    void eachStateChangingRouteAdmitsTheOperator() throws Exception {
        List<String> refused = new ArrayList<>();
        for (Route route : controllerRoutes()) {
            if (!route.changesState()) {
                continue;
            }
            int status = statusOf(route, RestSliceTest::authorized);
            if (REFUSED.contains(status)) {
                refused.add(route + " answered " + status);
            }
        }

        assertThat(refused).as("state-changing routes that refused the operator").isEmpty();
    }

    @Test
    @DisplayName("each GET route admits the read credential")
    void eachGetRouteAdmitsTheReadCredential() throws Exception {
        List<String> refused = new ArrayList<>();
        for (Route route : controllerRoutes()) {
            if (route.changesState()) {
                continue;
            }
            int status = statusOf(route, RestSliceTest::asReader);
            if (REFUSED.contains(status)) {
                refused.add(route + " answered " + status);
            }
        }

        assertThat(refused).as("GET routes that refused the read credential").isEmpty();
    }

    @ParameterizedTest(name = "the read credential gets 403 on {0} {1}")
    @CsvSource({
            "POST, /api/odp/views/resetAll",
            "POST, /api/odp/tables/C_SALESORGANIZATIONDEX/full-loads",
            "PUT,  /api/odp/views/C_SALESORGANIZATIONDEX/fullLoad"})
    void theReadCredentialGets403(String method, String path) throws Exception {
        mvc.perform(asReader(request(HttpMethod.valueOf(method), path)))
                .andExpect(status().isForbidden());
    }
}
