package com.aghlmand.job_scheduler.adapter.out.persistence;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The decisive test for the {@code FOR UPDATE SKIP LOCKED} claim: two pollers running concurrently
 * must claim <em>disjoint</em> rows, never the same one twice. It drives two real DB connections
 * directly — poller A claims and holds its lock (transaction open); poller B then claims and must
 * skip A's locked rows rather than block on or steal them.
 *
 * <p>It opts out of the ambient {@code @DataJpaTest} transaction ({@code NOT_SUPPORTED}) because the
 * seed rows must be committed to be visible across both connections, and cleans up the table itself.
 */
@DataJpaTest
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class SkipLockedConcurrencyIntegrationTest extends AbstractPostgresIntegrationTest {

    private static final long LEASE_MS = 30_000L;

    /** Mirrors {@link JobJpaRepository#claimDueJobs}, returning just the claimed ids. */
    private static final String CLAIM_SQL = """
            UPDATE jobs
            SET    status = 'IN_FLIGHT',
                   claim_expires_at = now() + (? * interval '1 millisecond'),
                   updated_at = now()
            WHERE  id IN (
                SELECT id FROM jobs
                WHERE  status = 'ACTIVE' AND next_run_at <= now()
                ORDER  BY scheduled_for ASC
                LIMIT  ?
                FOR UPDATE SKIP LOCKED
            )
            RETURNING id
            """;

    @Autowired
    private DataSource dataSource;

    @AfterEach
    void cleanUp() throws Exception {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement("TRUNCATE TABLE jobs")) {
            ps.executeUpdate();
        }
    }

    private void seedDueActiveJob() throws Exception {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement("""
                     INSERT INTO jobs (id, name, job_type, payload, status,
                                       next_run_at, scheduled_for, created_at, updated_at)
                     VALUES (?, 'name', 'email.send', CAST('{}' AS jsonb), 'ACTIVE',
                             ?, ?, now(), now())
                     """)) {
            Instant past = Instant.now().minusSeconds(60);
            ps.setObject(1, UUID.randomUUID());
            ps.setObject(2, java.sql.Timestamp.from(past));
            ps.setObject(3, java.sql.Timestamp.from(past));
            ps.executeUpdate();
        }
    }

    private List<UUID> claim(Connection c, int batchSize) throws Exception {
        List<UUID> ids = new ArrayList<>();
        try (PreparedStatement ps = c.prepareStatement(CLAIM_SQL)) {
            ps.setLong(1, LEASE_MS);
            ps.setInt(2, batchSize);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    ids.add(rs.getObject(1, UUID.class));
                }
            }
        }
        return ids;
    }

    @Test
    void concurrentPollersClaimDisjointRows() throws Exception {
        seedDueActiveJob();
        seedDueActiveJob();
        seedDueActiveJob();

        Connection a = dataSource.getConnection();
        Connection b = dataSource.getConnection();
        try {
            a.setAutoCommit(false);
            b.setAutoCommit(false);

            // Poller A claims up to 2 rows and holds the lock (transaction stays open).
            List<UUID> claimedByA = claim(a, 2);
            assertThat(claimedByA).hasSize(2);

            // Poller B claims while A's rows are still locked: it must skip them and take the rest.
            List<UUID> claimedByB = claim(b, 10);
            assertThat(claimedByB).hasSize(1);

            // No row was claimed by both pollers, and together they cover all three.
            assertThat(claimedByA).doesNotContainAnyElementsOf(claimedByB);
            List<UUID> all = new ArrayList<>(claimedByA);
            all.addAll(claimedByB);
            assertThat(all).hasSize(3).doesNotHaveDuplicates();

            a.commit();
            b.commit();
        } finally {
            a.close();
            b.close();
        }
    }

    @Test
    void secondPollerClaimsNothingWhenAllRowsAreLocked() throws Exception {
        seedDueActiveJob();
        seedDueActiveJob();

        Connection a = dataSource.getConnection();
        Connection b = dataSource.getConnection();
        try {
            a.setAutoCommit(false);
            b.setAutoCommit(false);

            // A grabs every available row and holds the locks.
            assertThat(claim(a, 10)).hasSize(2);
            // B finds nothing claimable — it skips the locked rows instead of blocking.
            assertThat(claim(b, 10)).isEmpty();

            a.commit();
            b.commit();
        } finally {
            a.close();
            b.close();
        }
    }
}
