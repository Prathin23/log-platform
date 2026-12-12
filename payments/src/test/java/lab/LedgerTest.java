package lab;

import java.util.*;
import java.util.concurrent.*;
import java.util.stream.IntStream;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.*;
import org.springframework.web.server.ResponseStatusException;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;
import static lab.Ledger.*;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
@SpringBootTest(properties={"workers.enabled=false","spring.kafka.admin.auto-create=false"})
class LedgerTest {
    @Container static PostgreSQLContainer<?> pg = new PostgreSQLContainer<>("postgres:16-alpine");
    @DynamicPropertySource static void setup(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url",pg::getJdbcUrl);
        r.add("spring.datasource.username",pg::getUsername);
        r.add("spring.datasource.password",pg::getPassword);
    }
    @Autowired Ledger ledger;
    @Autowired JdbcTemplate db;
    @BeforeEach void clean() {
        db.execute("truncate transfers,settlements cascade");
        db.update("update accounts set balance=opening");
    }
    @AfterEach void balanced() {
        assertEquals(0L, db.queryForObject("select coalesce(sum(delta),0) from entries",Long.class));
        assertEquals(0L, db.queryForObject("""
            select count(*) from accounts a where balance<>opening+
            coalesce((select sum(delta) from entries e where e.account=a.name),0)
            """, Long.class));
    }

    List<Receipt> race(java.util.function.IntFunction<String> keys, Request request) throws Exception {
        try (var pool=Executors.newFixedThreadPool(12)) {
            var tasks=IntStream.range(0,24).mapToObj(i ->
                (Callable<Receipt>) () -> ledger.submit(keys.apply(i),request)).toList();
            var results=new ArrayList<Receipt>();
            for(var future:pool.invokeAll(tasks)) results.add(future.get());
            return results;
        }
    }

    @Test void replayAndConflict() throws Exception {
        var receipts=race(i -> "one",new Request(500,null,null));
        assertEquals(1,new HashSet<>(receipts).size());
        assertThrows(ResponseStatusException.class,() -> ledger.submit("one",new Request(501,null,null)));
        assertEquals(1L,db.queryForObject("select count(*) from outbox",Long.class));
    }

    @Test void concurrentRefunds() throws Exception {
        var id=ledger.submit("pay",new Request(500,null,null)).id();
        var results=race(i -> "refund"+i,new Request(200,id,null));
        assertEquals(2,results.stream().filter(r -> r.state().equals("POSTED")).count());
    }

    @Test void cannotOverspend() throws Exception {
        var results=race(i -> "pay"+i,new Request(60000000,null,null));
        assertEquals(1,results.stream().filter(r -> r.state().equals("POSTED")).count());
    }

    @Test void recoverAndCompare() {
        var req=new Request(200,null,Scenario.TIMEOUT);
        var id=ledger.submit("slow",req).id();
        db.update("update transfers set retry_at=now()");
        ledger.recover();
        ledger.recover();
        assertEquals(new Receipt(id,"POSTED"),ledger.submit("slow",req));
        db.update("update outbox set sent=now()-interval '11 seconds'");
        assertEquals("MISSING",result());
        db.update("insert into settlements(id,net) values(?,199)",id);
        assertEquals("MISMATCH",result());
        db.update("update settlements set net=200");
        assertEquals("MATCHED",result());
    }

    String result() { return db.queryForObject("select result from reconciliation",String.class); }
}
