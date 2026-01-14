package de.turing85.quarkus.camel.split.bug;

import jakarta.enterprise.inject.Produces;
import jakarta.transaction.UserTransaction;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.jta.JtaTransactionManager;

public class PlatformTransactionManangerProducer {
    @Produces
    public PlatformTransactionManager createTransactionManager(UserTransaction userTransaction) {
        return new JtaTransactionManager(userTransaction);
    }
}
