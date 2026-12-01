package com.eadx.bol.odptokafka.common.security.basic;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpMethod;
import org.springframework.http.InvalidMediaTypeException;
import org.springframework.http.MediaType;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.provisioning.InMemoryUserDetailsManager;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.csrf.CsrfToken;
import org.springframework.security.web.csrf.CsrfTokenRepository;
import org.springframework.security.web.csrf.DefaultCsrfToken;
import org.springframework.security.web.util.matcher.RequestMatcher;
import org.springframework.util.StringUtils;
import org.springframework.web.cors.CorsConfiguration;
import org.springframework.web.cors.CorsConfigurationSource;
import org.springframework.web.cors.UrlBasedCorsConfigurationSource;

/**
 * The security filter chain of every BOL web application, deny by default.
 *
 * <ul>
 *   <li>Open without credentials: {@code /actuator/health}, {@code /actuator/health/**} (the probes) and
 *       {@code /error} (so a 401, 403 or 404 rendered through the error dispatch is not turned into a second
 *       401).</li>
 *   <li>{@code GET /api/**}: the read credential (role {@value #READ}) or the operator credential.</li>
 *   <li>{@code /api/**} with any other method (every state-changing route): the operator credential only
 *       (role {@value #OPERATOR}); the read credential gets 403.</li>
 *   <li>Every other path, including the remaining actuator endpoints, Swagger UI and the OpenAPI document:
 *       HTTP Basic credentials of either role. springdoc's own {@code springdoc.api-docs.enabled} and
 *       {@code springdoc.swagger-ui.enabled} switch the API description off.</li>
 *   <li>Every POST, PUT, DELETE or PATCH, on any path: refused with 403 before any handler unless it carries a
 *       marker a cross-site form cannot set, a non-blank {@value #MARKER_HEADER} header or a
 *       {@code Content-Type} of {@code application/json}.</li>
 *   <li>No request creates or uses an HTTP session: every call authenticates by its own Basic header.</li>
 * </ul>
 *
 * <p>The operator credential comes from {@code application.basic.auth.username|password}, the read credential
 * from {@code application.basic.auth.read.username|password}.
 */
@Configuration
@EnableWebSecurity
@EnableConfigurationProperties({BasicAuthProperties.class, CorsProperties.class})
@Import(BasicAuthEntryPoint.class)
public class BasicWebSecurityConfigurerAdapter {

    /** The role of the read credential: GET on {@code /api/**}. */
    public static final String READ = "READ";

    /** The role of the operator credential: every method on {@code /api/**}. */
    public static final String OPERATOR = "OPERATOR";

    /** The request header that marks a state-changing request as not sent by a cross-site form; any non-blank value. */
    public static final String MARKER_HEADER = "X-Requested-With";

    private static final Set<String> SAFE_METHODS = Set.of("GET", "HEAD", "OPTIONS", "TRACE");

    /**
     * True for a request a cross-site form could forge: a method outside GET, HEAD, OPTIONS and TRACE without a
     * non-blank {@value #MARKER_HEADER} header and without a {@code Content-Type} of {@code application/json}
     * (parameters such as charset allowed; an unparsable Content-Type is no marker). Spring's CSRF filter then
     * looks for a token such a request never has and answers 403 before any handler. The token is never stored
     * (see {@link UnstoredCsrfTokenRepository}), so the 403 needs no session.
     */
    private static final RequestMatcher FORGEABLE_WITHOUT_MARKER = request ->
            !SAFE_METHODS.contains(request.getMethod())
                    && !StringUtils.hasText(request.getHeader(MARKER_HEADER))
                    && !isJson(request.getContentType());

    private final String username;

    private final String password;

    private final String readUsername;

    private final String readPassword;

    private final String allowedOrigins;

    /**
     * Takes the credentials and the allowed origins from their settings records.
     *
     * @param basicAuth the operator and read credentials ({@code application.basic.auth.*})
     * @param cors      the allowed origins ({@code application.cors.*})
     */
    public BasicWebSecurityConfigurerAdapter(BasicAuthProperties basicAuth, CorsProperties cors) {
        this.username = basicAuth.username();
        this.password = basicAuth.password();
        this.readUsername = basicAuth.read().username();
        this.readPassword = basicAuth.read().password();
        this.allowedOrigins = cors.allowedOrigins();
    }

    /**
     * Builds the filter chain with the rules stated on the class.
     *
     * @param http the builder Spring Security provides
     * @param entryPoint the 401 answer of every refused call
     * @return the filter chain
     * @throws Exception when the builder refuses the configuration
     */
    @Bean
    public SecurityFilterChain filterChain(HttpSecurity http, BasicAuthEntryPoint entryPoint) throws Exception {
        http.csrf(csrf -> csrf.requireCsrfProtectionMatcher(FORGEABLE_WITHOUT_MARKER)
                        .csrfTokenRepository(new UnstoredCsrfTokenRepository()))
                .cors(cors -> cors.configurationSource(corsConfigurationSource()))
                .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .authorizeHttpRequests(auth -> auth
                        .requestMatchers("/actuator/health", "/actuator/health/**", "/error").permitAll()
                        .requestMatchers(HttpMethod.GET, "/api/**").hasAnyRole(READ, OPERATOR)
                        .requestMatchers("/api/**").hasRole(OPERATOR)
                        .anyRequest().authenticated())
                .httpBasic(basic -> basic.authenticationEntryPoint(entryPoint));

        return http.build();
    }

    private static boolean isJson(String contentType) {
        if (!StringUtils.hasText(contentType)) {
            return false;
        }
        try {
            return MediaType.APPLICATION_JSON.equalsTypeAndSubtype(MediaType.parseMediaType(contentType));
        } catch (InvalidMediaTypeException e) {
            return false;
        }
    }

    /**
     * Hashes the configured password for the in-memory user store.
     *
     * @return a BCrypt encoder
     */
    @Bean
    public PasswordEncoder passwordEncoder() {
        return new BCryptPasswordEncoder();
    }

    /**
     * Holds the operator ({@code application.basic.auth.username|password}, roles {@value #OPERATOR} and
     * {@value #READ}) and the reader ({@code application.basic.auth.read.username|password}, role
     * {@value #READ}). A blank (empty or whitespace-only) username or password of either pair stops context
     * start-up with an {@link IllegalStateException} that names the property and its environment variable, never
     * the value.
     *
     * @param passwordEncoder the encoder that hashes the configured passwords
     * @return the in-memory user store
     * @throws IllegalStateException if a username or a password is blank
     */
    @Bean
    public UserDetailsService userDetailsService(PasswordEncoder passwordEncoder) {
        UserDetails operator = User.builder()
                .username(requireSet(username, "application.basic.auth.username", "BOL_BASIC_AUTH_USERNAME"))
                .password(passwordEncoder.encode(
                        requireSet(password, "application.basic.auth.password", "BOL_BASIC_AUTH_PASSWORD")))
                .roles(OPERATOR, READ)
                .build();
        UserDetails reader = User.builder()
                .username(requireSet(readUsername, "application.basic.auth.read.username",
                        "BOL_BASIC_AUTH_READ_USERNAME"))
                .password(passwordEncoder.encode(requireSet(readPassword, "application.basic.auth.read.password",
                        "BOL_BASIC_AUTH_READ_PASSWORD")))
                .roles(READ)
                .build();

        return new InMemoryUserDetailsManager(operator, reader);
    }

    private static String requireSet(String value, String property, String variable) {
        if (!StringUtils.hasText(value)) {
            throw new IllegalStateException(property + " is blank: set the environment variable " + variable);
        }
        return value;
    }

    /**
     * Allows the origins of {@code application.cors.allowed-origins} on {@code /api/**}.
     *
     * @return the CORS configuration source
     */
    @Bean
    public CorsConfigurationSource corsConfigurationSource() {
        CorsConfiguration configuration = new CorsConfiguration();
        configuration.setAllowCredentials(true);
        configuration.setAllowedOrigins(List.of(StringUtils.tokenizeToStringArray(allowedOrigins, ",")));
        configuration.addAllowedHeader("*");
        configuration.addAllowedMethod("*");
        configuration.validateAllowCredentials();
        UrlBasedCorsConfigurationSource source = new UrlBasedCorsConfigurationSource();
        source.registerCorsConfiguration("/api/**", configuration);
        return source;
    }

    /**
     * Stores no CSRF token, so a request the marker rule selects never presents a matching token and gets 403, and
     * no HTTP session is created to hold one.
     */
    private static final class UnstoredCsrfTokenRepository implements CsrfTokenRepository {

        @Override
        public CsrfToken generateToken(HttpServletRequest request) {
            return new DefaultCsrfToken("X-CSRF-TOKEN", "_csrf", UUID.randomUUID().toString());
        }

        @Override
        public void saveToken(CsrfToken token, HttpServletRequest request, HttpServletResponse response) {
            // nothing is stored: no session, no cookie
        }

        @Override
        public CsrfToken loadToken(HttpServletRequest request) {
            return null;
        }
    }
}
