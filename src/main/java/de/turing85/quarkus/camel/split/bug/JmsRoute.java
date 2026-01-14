package de.turing85.quarkus.camel.split.bug;

import io.agroal.api.AgroalDataSource;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.jms.ConnectionFactory;
import lombok.RequiredArgsConstructor;
import org.apache.camel.AggregationStrategy;
import org.apache.camel.CamelContext;
import org.apache.camel.ExchangePattern;
import org.apache.camel.builder.RouteBuilder;
import org.springframework.transaction.PlatformTransactionManager;

import java.util.List;
import java.util.concurrent.ExecutorService;

import static org.apache.camel.builder.endpoint.StaticEndpointBuilders.*;

@ApplicationScoped
@RequiredArgsConstructor
public class JmsRoute extends RouteBuilder {
    private final ConnectionFactory connectionFactory;
    private final AgroalDataSource dataSource;
    private final PlatformTransactionManager platformTransactionManager;
    private final CamelContext camelContext;
    private final ExecutorService executorService;

    @Override
    public void configure() {
        from(
                jms("in::in")
                        .connectionFactory(connectionFactory)
                        .advanced()
                            .transactionManager(platformTransactionManager)
                            .synchronous(true))
                .routeId("jms-in")
                .onException(Exception.class)
                    .process(exchange ->
                            executorService.execute(camelContext::suspend))
                .end()
                .setBody().constant(List.of(1, 2, 3))
                .split(body())
                        .streaming(true)
                        .stopOnException()
                        .parallelProcessing()
                    .to(sql("INSERT INTO data(value) VALUES(:#${body})")
                            .dataSource(dataSource))
                    .to(jms("out::out")
                            .connectionFactory(connectionFactory)
                            .advanced()
                                .transactionManager(platformTransactionManager)
                                .synchronous(true))
                .end();
    }
}
