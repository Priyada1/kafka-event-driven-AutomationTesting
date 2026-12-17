package com.kafka.automation.support;

import com.kafka.automation.config.KafkaConfig;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.Locale;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/**
 * Decides which Kafka broker the tests talk to, once per test run (JVM).
 *
 * <p>Choose with the {@code kafka.mode} system property (or {@code KAFKA_MODE} environment variable):
 * <ul>
 *   <li>{@code auto} (default): start a Kafka container if Docker is available, otherwise use the
 *       external broker.</li>
 *   <li>{@code container}: always start a Kafka container; fail if Docker is not available.
 *       Use this in CI so a missing Docker is an error, not a silent fallback.</li>
 *   <li>{@code external}: never start a container; use the external broker.</li>
 * </ul>
 *
 * <p>The external broker address comes from {@code kafka.bootstrap.servers} (or
 * {@code KAFKA_BOOTSTRAP_SERVERS}), defaulting to {@code localhost:9092}. Setting it explicitly
 * also implies {@code external} unless {@code kafka.mode} says otherwise.
 *
 * <p>The container is shared by every test in the run and removed automatically when the run ends.
 */
public final class KafkaTestEnvironment {

    private static final Logger log = LoggerFactory.getLogger(KafkaTestEnvironment.class);

    /** Same Kafka version as scripts/install-kafka.sh; the apache/kafka image runs in KRaft mode. */
    public static final String KAFKA_IMAGE = "apache/kafka:3.9.0";

    /** How long to wait for an external broker to answer before giving up. */
    private static final Duration REACHABLE_TIMEOUT = Duration.ofSeconds(5);

    private static KafkaContainer container;
    private static String bootstrapServers;
    private static String unreachableMessage;

    private KafkaTestEnvironment() {}

    /**
     * Address of the broker for this test run, starting a container first if needed.
     * An external broker is checked once; if it can't be reached, every test fails fast with a
     * clear message instead of each one waiting 60 seconds for a vague Kafka timeout.
     */
    public static synchronized String bootstrapServers() {
        if (unreachableMessage != null) {
            throw new IllegalStateException(unreachableMessage);
        }
        if (bootstrapServers == null) {
            String servers = resolve();
            if (container == null) {
                checkReachable(servers);
            }
            bootstrapServers = servers;
        }
        return bootstrapServers;
    }

    /** True when this run is using a Kafka container rather than an external broker. */
    public static synchronized boolean usingContainer() {
        return container != null;
    }

    private static String resolve() {
        String explicitServers = setting("kafka.bootstrap.servers", "KAFKA_BOOTSTRAP_SERVERS");
        String mode = setting("kafka.mode", "KAFKA_MODE");
        if (mode == null) {
            mode = explicitServers != null ? "external" : "auto";
        }
        String external = explicitServers != null ? explicitServers : KafkaConfig.DEFAULT_BOOTSTRAP_SERVERS;

        switch (mode.toLowerCase(Locale.ROOT)) {
            case "external":
                log.info("Kafka mode 'external': using broker at {}", external);
                return external;
            case "container":
                return startContainer();
            case "auto":
                if (DockerClientFactory.instance().isDockerAvailable()) {
                    return startContainer();
                }
                log.warn("Docker is not available, so no Kafka container was started. "
                        + "Using external broker at {}; start it with ./scripts/kafka.sh server-start", external);
                return external;
            default:
                throw new IllegalArgumentException(
                        "Unknown kafka.mode '" + mode + "'. Use auto, container or external.");
        }
    }

    private static void checkReachable(String servers) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, servers);
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) REACHABLE_TIMEOUT.toMillis());
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) REACHABLE_TIMEOUT.toMillis());
        try (Admin admin = Admin.create(props)) {
            int brokers = admin.describeCluster().nodes().get(REACHABLE_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).size();
            log.info("Kafka broker reachable at {} ({} node(s))", servers, brokers);
        } catch (Exception e) {
            unreachableMessage = "No Kafka broker is reachable at " + servers + " (checked for "
                    + REACHABLE_TIMEOUT.toSeconds() + " s). Start one with ./scripts/kafka.sh server-start, "
                    + "or start Docker so the tests can run Kafka in a container.";
            throw new IllegalStateException(unreachableMessage, e);
        }
    }

    private static String startContainer() {
        log.info("Starting Kafka container {} ...", KAFKA_IMAGE);
        container = new KafkaContainer(KAFKA_IMAGE);
        container.start();
        String servers = container.getBootstrapServers();
        log.info("Kafka container ready at {}", servers);
        return servers;
    }

    private static String setting(String property, String envVar) {
        String value = System.getProperty(property);
        if (value == null || value.isBlank()) {
            value = System.getenv(envVar);
        }
        return value == null || value.isBlank() ? null : value.trim();
    }
}
