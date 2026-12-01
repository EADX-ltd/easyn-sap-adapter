package com.eadx.bol.odptokafka.app.smoke;

import org.testcontainers.utility.DockerImageName;

/**
 * The Confluent images the broker smoke tests start, pinned the way the stack pins them.
 *
 * <p>{@link #KAFKA} and {@link #SCHEMA_REGISTRY} hold the {@code image:} values of the
 * {@code kafka} and {@code schema-registry} services in {@code bol-app/docker-compose.yml},
 * {@code name:tag@sha256:digest}, character for character; an image upgrade changes both places
 * together. {@link #image(String)} turns such a value into the name Testcontainers pulls: it drops
 * the tag and keeps the digest, because {@link DockerImageName} reads everything before
 * {@code @sha256:} as the repository, so with the tag kept the Kafka image would read as the
 * repository {@code confluentinc/cp-kafka:<tag>}, not {@code confluentinc/cp-kafka}, and the Kafka
 * container would refuse it. The digest alone names
 * the same image; the tag stays in the constant for the reader.
 */
final class SmokeImages {

    /** The Kafka broker image, equal to the {@code kafka} service's {@code image:} in the compose file. */
    static final String KAFKA =
            "confluentinc/cp-kafka:7.6.1@sha256:620734d9fc0bb1f9886932e5baf33806074469f40e3fe246a3fdbb59309535fa";

    /** The Schema Registry image, equal to the {@code schema-registry} service's {@code image:} in the compose file. */
    static final String SCHEMA_REGISTRY =
            "confluentinc/cp-schema-registry:7.6.1@sha256:4813089d589a92d0c1b2e559caf557e4ce79b4ffa26fcd6c95372afba70149fc";

    private SmokeImages() {
    }

    /**
     * The digest-pinned image name for a {@code name:tag@sha256:digest} value, tag dropped.
     *
     * @param pinned one of this class's constants
     * @return the image name {@code name@sha256:digest}
     */
    static DockerImageName image(String pinned) {
        return DockerImageName.parse(pinned.replaceFirst(":[^:/@]+@sha256:", "@sha256:"));
    }
}
