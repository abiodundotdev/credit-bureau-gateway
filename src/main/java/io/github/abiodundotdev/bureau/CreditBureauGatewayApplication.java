package io.github.abiodundotdev.bureau;

import java.time.Clock;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.context.annotation.Bean;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
@ConfigurationPropertiesScan
@EnableJpaRepositories(considerNestedRepositories = true)
public class CreditBureauGatewayApplication {
    public static void main(String[] args) {
        SpringApplication.run(CreditBureauGatewayApplication.class, args);
    }

    @Bean
    Clock clock() { return Clock.systemUTC(); }
}
