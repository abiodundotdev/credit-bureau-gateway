package io.github.abiodundotdev.bureau.bureaus;

import java.net.http.HttpClient;
import java.util.List;
import org.springframework.boot.web.client.RestClientCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

@Configuration
public class BureauConfig {
    /** Connect and read timeouts on every bureau call: a slow bureau must not hold request threads. */
    @Bean
    RestClientCustomizer bureauTimeouts(BureauProperties props) {
        return builder -> {
            var factory = new JdkClientHttpRequestFactory(HttpClient.newBuilder().connectTimeout(props.callTimeout()).build());
            factory.setReadTimeout(props.callTimeout());
            builder.requestFactory(factory);
        };
    }

    @Bean
    List<BureauClient> bureauClients(BureauProperties props, RestClient.Builder builder) {
        return props.endpoints().stream().<BureauClient>map(e -> new HttpBureauClient(e, builder.clone())).toList();
    }
}
