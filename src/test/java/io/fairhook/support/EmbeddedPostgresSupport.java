package io.fairhook.support;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;

import java.io.IOException;
import java.io.UncheckedIOException;

/**
 * Shared Zonky EmbeddedPostgres instance for fast, Docker-free PostgreSQL integration tests.
 */
public final class EmbeddedPostgresSupport {

    private static volatile EmbeddedPostgres instance;

    private EmbeddedPostgresSupport() {
    }

    public static EmbeddedPostgres postgres() {
        if (instance == null) {
            synchronized (EmbeddedPostgresSupport.class) {
                if (instance == null) {
                    try {
                        instance = EmbeddedPostgres.builder()
                                .setConnectConfig("connectTimeout", "10")
                                .start();
                    } catch (IOException ex) {
                        throw new UncheckedIOException("Failed to start embedded PostgreSQL", ex);
                    }
                }
            }
        }
        return instance;
    }

    public static String jdbcUrl() {
        return postgres().getJdbcUrl("postgres", "postgres");
    }

    public static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", EmbeddedPostgresSupport::jdbcUrl);
        registry.add("spring.datasource.username", () -> "postgres");
        registry.add("spring.datasource.password", () -> "postgres");
    }

    /**
     * Spring caches test contexts, so claimers from earlier test classes may still be polling this
     * shared database. TRUNCATE takes exclusive table locks in sequence and can deadlock with such a
     * poll; Postgres aborts one side, so just retry.
     */
    public static void truncateAll(JdbcTemplate jdbcTemplate) {
        for (int attempt = 1; ; attempt++) {
            try {
                jdbcTemplate.execute("TRUNCATE TABLE delivery_attempts, deliveries, endpoints RESTART IDENTITY CASCADE");
                return;
            } catch (PessimisticLockingFailureException ex) {
                if (attempt >= 5) {
                    throw ex;
                }
                try {
                    Thread.sleep(50L * attempt);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw ex;
                }
            }
        }
    }
}
