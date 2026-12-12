package lab;

import java.util.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import static org.springframework.http.HttpStatus.*;

@Service
public class Ledger {
    public enum Scenario { NORMAL, SHORT, MISSING, TIMEOUT }
    public record Request(long cents, UUID original, Scenario scenario) {
        public Request {
            if (scenario == null) scenario = Scenario.NORMAL;
        }
    }
    public record Receipt(UUID id, String state) {}
    private final JdbcTemplate db;

    public Ledger(JdbcTemplate db) { this.db = db; }

    @Transactional
    public Receipt submit(String key, Request request) {
        if (!key.matches("[A-Za-z0-9_.:-]{1,120}") || request.cents < 1 || request.cents > 100000000)
            throw new ResponseStatusException(BAD_REQUEST, "Invalid key or amount in cents");

        // Lock only this key until commit, even before its first insert.
        db.queryForList("select pg_advisory_xact_lock(hashtextextended(?, 0))", key);
        var previous = db.queryForList("select * from transfers where request_key=?", key);
        if (!previous.isEmpty()) {
            var row = previous.getFirst();
            if (!request.equals(read(row)))
                throw new ResponseStatusException(CONFLICT, "Key already used for a different request");
            return new Receipt((UUID) row.get("id"), (String) row.get("state"));
        }
        if (request.original != null && db.queryForList(
            "select id from transfers where id=? and original is null and state='POSTED'", request.original).isEmpty())
            throw new ResponseStatusException(BAD_REQUEST, "Refund requires a posted payment");

        UUID id = UUID.randomUUID();
        db.update("""
            insert into transfers(id,request_key,original,cents,scenario,state,retry_at)
            values(?,?,?,?,?,'RETRY',now()+interval '5 seconds')
            """, id, key, request.original, request.cents, request.scenario.name());
        if (request.scenario == Scenario.TIMEOUT) return new Receipt(id, "RETRY");
        return post(id, request);
    }

    private Request read(Map<String,Object> row) {
        return new Request((long) row.get("cents"), (UUID) row.get("original"),
                Scenario.valueOf((String) row.get("scenario")));
    }

    @Transactional
    public void recover() {
        var rows = db.queryForList("""
            select * from transfers where state='RETRY' and retry_at<=now()
            order by retry_at limit 20 for update skip locked
            """);
        for (var row : rows) post((UUID) row.get("id"), read(row));
    }

    private Receipt post(UUID id, Request r) {
        // Always lock accounts in the same order, including on refunds.
        db.queryForList("select name from accounts order by name for update");
        boolean refund = r.original != null;
        if (refund) {
            long remaining = db.queryForObject("""
                select p.cents - coalesce((select sum(cents) from transfers
                where original=p.id and state='POSTED'),0) from transfers p where p.id=?
                """, Long.class, r.original);
            if (remaining < r.cents) return finish(id, "DECLINED");
        }
        String from = refund ? "merchant" : "wallet";
        String to = refund ? "wallet" : "merchant";
        if (db.update("update accounts set balance=balance-? where name=? and balance>=?",
                r.cents, from, r.cents) == 0) return finish(id, "DECLINED");
        db.update("update accounts set balance=balance+? where name=?", r.cents, to);
        db.update("insert into journal values(?,?,?,?)", id, from, to, r.cents);
        db.update("insert into outbox(id) values(?)", id);
        return finish(id, "POSTED");
    }

    private Receipt finish(UUID id, String state) {
        db.update("update transfers set state=?,retry_at=null where id=?", state, id);
        return new Receipt(id, state);
    }
}
