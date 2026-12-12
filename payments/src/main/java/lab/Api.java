package lab;

import java.util.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.dao.DataAccessException;
import org.springframework.transaction.annotation.*;
import java.time.Duration;
import io.micrometer.core.instrument.MeterRegistry;

@RestController
@RequestMapping("/api")
public class Api {
    private final JdbcTemplate db;
    private final Ledger ledger;
    private final StringRedisTemplate cache;

    public Api(JdbcTemplate db, Ledger ledger, StringRedisTemplate cache, MeterRegistry metrics) {
        this.db = db;
        this.ledger = ledger;
        this.cache = cache;
        metrics.gauge("payments.backlog", db, d ->
            d.queryForObject("select count(*) from outbox where sent is null", Long.class));
        metrics.gauge("payments.exceptions", db, d ->
            d.queryForObject("select count(*) from reconciliation where result in ('MISSING','MISMATCH','UNEXPECTED')", Long.class));
    }

    @PostMapping("/transfers")
    public Ledger.Receipt submit(@RequestHeader("Idempotency-Key") String key,
                                 @RequestBody Ledger.Request request) {
        return ledger.submit(key, request);
    }

    // Replaying an identical settlement is safe. A corrected report replaces its prior value.
    @PutMapping("/settlements/{id}")
    public void statement(@PathVariable UUID id, @RequestBody long net) {
        db.update("""
            insert into settlements(id,net) values(?,?)
            on conflict(id) do update set net=excluded.net,received=now()
            """, id, net);
    }

    @GetMapping("/summary")
    @Transactional(readOnly=true, isolation=Isolation.REPEATABLE_READ)
    public Map<String,Object> summary() {
        var result = new LinkedHashMap<String,Object>();
        result.put("accounts", db.queryForList("select * from accounts order by name"));
        result.put("totals", db.queryForList("select result,count(*) as n from reconciliation group by result"));
        result.put("exceptions", db.queryForList("""
            select * from reconciliation where result in ('MISSING','MISMATCH','UNEXPECTED')
            order by id limit 100
            """));
        result.put("queue", db.queryForObject("select count(*) from outbox where sent is null",Long.class));
        return result;
    }

    @GetMapping("/history")
    public List<Map<String,Object>> history(@RequestParam(defaultValue="0") int offset) {
        return db.queryForList("""
            select t.*,r.result,r.expected,r.actual,t.cents-coalesce(refunds.total,0) as remaining
            from transfers t left join reconciliation r using(id)
            left join (select original,sum(cents) as total from transfers
                       where state='POSTED' group by original) refunds on refunds.original=t.id
            order by created desc,t.id limit 20 offset ?
            """, Math.max(0,offset));
    }

    @GetMapping("/entries/{id}")
    public String entries(@PathVariable UUID id) {
        String key = "journal:"+id;
        try {
            var value = cache.opsForValue().get(key);
            if (value != null) return value;
        } catch (DataAccessException ignored) { /* Redis is optional. */ }
        String value = db.queryForObject("""
            select json_agg(e order by account)::text from entries e where id=?
            """, String.class, id);
        if (value == null) return "[]";
        try {
            cache.opsForValue().set(key, value, Duration.ofMinutes(15));
        } catch (DataAccessException ignored) { /* Fall back to PostgreSQL. */ }
        return value;
    }
}
