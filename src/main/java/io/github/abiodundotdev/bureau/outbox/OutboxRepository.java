package io.github.abiodundotdev.bureau.outbox;

import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;

public interface OutboxRepository extends JpaRepository<OutboxEvent, Long> {
    List<OutboxEvent> findTop100ByPublishedAtIsNullAndAttemptsLessThanOrderByIdAsc(int maxAttempts);
}
