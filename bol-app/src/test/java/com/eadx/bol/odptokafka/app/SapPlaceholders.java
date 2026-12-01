package com.eadx.bol.odptokafka.app;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.util.Arrays;

import org.springframework.test.context.TestPropertySource;

/**
 * The SAP settings the start-up check requires with ODP services, as placeholder values for the tests that start a
 * bol-app context: no SAP system is contacted with them; deployed roles get the real values from the environment.
 * Tests that start the application through {@code RoleStartup} take {@link #with(String...)}, {@code @SpringBootTest}
 * classes take {@link Applied}.
 */
public final class SapPlaceholders {

    /** The SAP application server host; the {@code .invalid} top-level domain never resolves. */
    public static final String HOST = "jco.client.ashost=ashost.invalid";

    /** The SAP logon user. */
    public static final String USER = "jco.client.user=TESTUSER";

    /** The SAP logon password. */
    public static final String PASSWORD = "jco.client.passwd=test-secret";

    /** The SAP client. */
    public static final String CLIENT = "jco.client.client=001";

    /** The SAP system number. */
    public static final String SYSNR = "jco.client.sysnr=00";

    /** The host left empty, for contexts whose SAP connection must stay unconfigured. */
    public static final String NO_HOST = "jco.client.ashost=";

    private SapPlaceholders() {
    }

    /**
     * Returns the five SAP placeholders followed by the given properties.
     *
     * @param properties further {@code key=value} properties, for example the role flags
     * @return a new array holding the placeholders and then {@code properties}
     */
    public static String[] with(String... properties) {
        String[] placeholders = {HOST, USER, PASSWORD, CLIENT, SYSNR};
        String[] all = Arrays.copyOf(placeholders, placeholders.length + properties.length);
        System.arraycopy(properties, 0, all, placeholders.length, properties.length);
        return all;
    }

    /** Adds the five SAP placeholders to the test class's property sources. */
    @Retention(RetentionPolicy.RUNTIME)
    @Target(ElementType.TYPE)
    @Documented
    @TestPropertySource(properties = {HOST, USER, PASSWORD, CLIENT, SYSNR})
    public @interface Applied {
    }
}
