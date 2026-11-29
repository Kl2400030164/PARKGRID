package parkgrid.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** Real PostgreSQL concurrency check for the same transaction advisory lock used by BookingService. */
@SpringBootTest
@Testcontainers(disabledWithoutDocker = true)
class BookingConcurrencyTest {
    @Container static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>("postgres:16-alpine");
    @DynamicPropertySource static void database(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url",POSTGRES::getJdbcUrl);
        r.add("spring.datasource.username",POSTGRES::getUsername);
        r.add("spring.datasource.password",POSTGRES::getPassword);
        r.add("spring.jpa.hibernate.ddl-auto",()->"create-drop");
        r.add("eureka.client.enabled",()->"false");
    }
    @Autowired JdbcTemplate jdbc;
    @Autowired PlatformTransactionManager transactionManager;
    @BeforeEach void prepareTable() {
        jdbc.execute("drop table if exists concurrency_probe");
        jdbc.execute("create table concurrency_probe(slot_id varchar not null, starts_at bigint not null, ends_at bigint not null)");
    }
    @Test void concurrentOverlappingRequestsAllowOnlyOneCommit() throws Exception {
        CountDownLatch start=new CountDownLatch(1);
        var pool=Executors.newFixedThreadPool(2);
        try {
            var one=pool.submit(()->reserveProbe(start));
            var two=pool.submit(()->reserveProbe(start));
            start.countDown();
            int successes=(one.get(15,TimeUnit.SECONDS)?1:0)+(two.get(15,TimeUnit.SECONDS)?1:0);
            assertEquals(1,successes);
            assertEquals(1,jdbc.queryForObject("select count(*) from concurrency_probe",Integer.class));
        } finally { pool.shutdownNow(); }
    }
    private boolean reserveProbe(CountDownLatch start) {
        assertTrue(await(start));
        return new TransactionTemplate(transactionManager).execute(status->{
            jdbc.execute((org.springframework.jdbc.core.ConnectionCallback<Void>) connection -> {
                try (var statement=connection.prepareStatement("select pg_advisory_xact_lock(hashtext(?))")) {
                    statement.setString(1,"same-slot");
                    statement.execute();
                }
                return null;
            });
            Integer conflicts=jdbc.queryForObject("select count(*) from concurrency_probe where slot_id=? and starts_at < ? and ends_at > ?",
                    Integer.class,"same-slot",200L,100L);
            if(conflicts!=null&&conflicts>0)return false;
            jdbc.update("insert into concurrency_probe(slot_id,starts_at,ends_at) values(?,?,?)","same-slot",100L,200L);
            return true;
        });
    }
    private static boolean await(CountDownLatch latch) {
        try{return latch.await(5,TimeUnit.SECONDS);}catch(InterruptedException e){Thread.currentThread().interrupt();return false;}
    }
}
