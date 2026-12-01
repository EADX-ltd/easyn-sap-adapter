package com.eadx.bol.odptokafka.common.util;

/**
 * The Spring bean names of the shared Jackson {@code ObjectMapper}s that {@code CommonComponentsConfig} registers, for
 * {@code @Qualifier} at the injection points; a mapper injected without a qualifier is the primary {@link #REST_MAPPER}.
 */
public final class BeanNames {
    private BeanNames() {}

    public static final String SAP_MAPPER = "sap_mapper";
    public static final String DEFAULT_MAPPER = "default_mapper";
    /** The primary mapper of the REST answers, built by Spring Boot's Jackson builder. */
    public static final String REST_MAPPER = "rest_mapper";
}
