package io.github.abiodundotdev.bureau.consent;

import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;

public interface Repositories {
    interface Consents extends JpaRepository<Consent, String> {}

    interface Pulls extends JpaRepository<BureauPull, Long> {
        List<BureauPull> findByCustomerIdOrderByPulledAtDesc(String customerId);

        boolean existsByCheckId(String checkId);
    }
}
