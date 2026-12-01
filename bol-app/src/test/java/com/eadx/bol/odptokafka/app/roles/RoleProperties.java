package com.eadx.bol.odptokafka.app.roles;

import com.eadx.bol.odptokafka.app.SapPlaceholders;

/**
 * The role flags of the role tests, one constant per property for
 * {@code @TestPropertySource}, and the property sets of the web, s4 and idle s4 roles for {@link RoleStartup}
 * (bol/README.md "Configuration, roles and environment variables"). The SAP settings come from
 * {@link SapPlaceholders}, never from this class.
 */
final class RoleProperties {

    /** The S/4 scheduler on. */
    static final String S4_SCHEDULER_ON = "s4.scheduler.enabled=true";

    /** The S/4 scheduler off. */
    static final String S4_SCHEDULER_OFF = "s4.scheduler.enabled=false";

    /** The schedulers ticking. */
    static final String SCHEDULERS_ON = "schedulers.enabled=true";

    /** The schedulers not ticking. */
    static final String SCHEDULERS_OFF = "schedulers.enabled=false";

    /** The ODP table services on. */
    static final String ODP_SERVICES_ON = "odp.services.enabled=true";

    /** Monitoring on. */
    static final String MONITORING_ON = "monitoring.enabled=true";

    /** Monitoring off. */
    static final String MONITORING_OFF = "monitoring.enabled=false";

    private RoleProperties() {
    }

    /**
     * Returns the property set of the web role: ODP services only.
     *
     * @return a new array holding the SAP placeholders and then the web role's properties
     */
    static String[] web() {
        return SapPlaceholders.with(S4_SCHEDULER_OFF, SCHEDULERS_OFF, ODP_SERVICES_ON, MONITORING_OFF);
    }

    /**
     * Returns the property set of the s4 role: all four flags.
     *
     * @return a new array holding the SAP placeholders and then the s4 role's properties
     */
    static String[] s4() {
        return SapPlaceholders.with(S4_SCHEDULER_ON, SCHEDULERS_ON, ODP_SERVICES_ON, MONITORING_ON);
    }

    /**
     * Returns the property set of the idle s4 role: the S/4 scheduler and ODP services on, no scheduler ticking and
     * monitoring off.
     *
     * @return a new array holding the SAP placeholders and then the idle s4 role's properties
     */
    static String[] s4Idle() {
        return SapPlaceholders.with(S4_SCHEDULER_ON, SCHEDULERS_OFF, ODP_SERVICES_ON, MONITORING_OFF);
    }
}
