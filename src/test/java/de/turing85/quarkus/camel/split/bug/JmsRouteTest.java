package de.turing85.quarkus.camel.split.bug;

import io.agroal.api.AgroalDataSource;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import jakarta.jms.*;
import org.apache.activemq.artemis.jms.client.ActiveMQQueue;
import org.apache.camel.CamelContext;
import org.apache.camel.EndpointInject;
import org.apache.camel.component.mock.MockEndpoint;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;

import static org.apache.camel.builder.AdviceWith.adviceWith;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;

@QuarkusTest
class JmsRouteTest {
    @Inject
    CamelContext camelContext;

    @EndpointInject("mock:lastEndpoint")
    MockEndpoint mockLastEndpoint;

    @Inject
    @SuppressWarnings("CdiInjectionPointsInspection")
    ConnectionFactory connectionFactory;

    @Inject
    @SuppressWarnings("CdiInjectionPointsInspection")
    AgroalDataSource dataSource;

    @BeforeEach
    void setup() throws SQLException {
        try (final java.sql.Connection connection =  dataSource.getConnection();
             final Statement statement = connection.createStatement()) {
            statement.execute("DELETE FROM data;");
        }
    }

    @Test
    void okTest() throws Exception {
        // given
        adviceWith(camelContext, "jms-in", p ->
                p.weaveAddLast().to(mockLastEndpoint).id("mock"));
        mockLastEndpoint.expectedMessageCount(1);
        mockLastEndpoint.setResultWaitTime(Duration.ofSeconds(5).toMillis());
        mockLastEndpoint.reset();
        try (final JMSContext context = connectionFactory.createContext();
             final JMSConsumer inConsumer = context.createConsumer(new ActiveMQQueue("in::in"));
             final JMSConsumer outConsumer = context.createConsumer(new ActiveMQQueue("out::out"))) {
            final JMSProducer inProducer = context.createProducer();
            final TextMessage textMessageToSend = context.createTextMessage();
            textMessageToSend.setText("foo");

            // when
            inProducer.send(new ActiveMQQueue("in"), textMessageToSend);

            // then
            mockLastEndpoint.assertIsSatisfied();

            final Message inMessage = inConsumer.receive(Duration.ofSeconds(5).toMillis());
            assertThat(inMessage, is(nullValue()));

            for (int i = 0; i < 3; ++i) {
                final Message outMessage = outConsumer.receive(Duration.ofSeconds(5).toMillis());
                assertThat(outMessage, is(notNullValue()));
                outMessage.acknowledge();
            }
            final Message outMessage = outConsumer.receive(Duration.ofSeconds(5).toMillis());
            assertThat(outMessage, is(nullValue()));
            try (final java.sql.Connection connection =  dataSource.getConnection();
                 final Statement statement = connection.createStatement()) {
                for (int index : List.of(1, 2, 3)) {
                    try (ResultSet rs = statement.executeQuery("SELECT * FROM data WHERE value = %d".formatted(index))) {
                        assertThat(rs.next(), is(true));
                        assertThat(rs.next(), is(false));
                    }
                }
            }
        }
    }

    @Test
    void rollbackTest() throws Exception {
        // given
        adviceWith(camelContext, "jms-in", p -> {
            p.weaveAddLast().to(mockLastEndpoint).id("mock");
            p.weaveAddLast().throwException(new RuntimeException("Test rollback"));
        });
        mockLastEndpoint.expectedMessageCount(2);
        mockLastEndpoint.setResultWaitTime(Duration.ofSeconds(5).toMillis());
        mockLastEndpoint.reset();
        try(JMSContext context = connectionFactory.createContext();
            JMSConsumer inConsumer = context.createConsumer(new ActiveMQQueue("in::in"));
            JMSConsumer outConsumer = context.createConsumer(new ActiveMQQueue("out::out"))) {
            JMSProducer inProducer = context.createProducer();
            TextMessage textMessageToSend = context.createTextMessage();
            textMessageToSend.setText("foo");

            // when
            inProducer.send(new ActiveMQQueue("in"), textMessageToSend);

            // then
            mockLastEndpoint.assertIsSatisfied();

            final Message inMessage = inConsumer.receive(Duration.ofSeconds(5).toMillis());
            assertThat(inMessage, is(notNullValue()));

            final Message outMessage = outConsumer.receive(Duration.ofSeconds(5).toMillis());
            assertThat(outMessage, is(nullValue()));
            try (final java.sql.Connection connection =  dataSource.getConnection();
                 final Statement statement = connection.createStatement()) {
                for (int index : List.of(1, 2, 3)) {
                    try (ResultSet rs = statement.executeQuery("SELECT * FROM data WHERE value = %d".formatted(index))) {
                        assertThat(rs.next(), is(false));
                    }
                }
            }
        }
    }
}