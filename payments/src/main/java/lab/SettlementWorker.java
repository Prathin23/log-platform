package lab;

import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
@ConditionalOnProperty(name="workers.enabled", matchIfMissing=true)
public class SettlementWorker {
    private final Ledger ledger;
    private final JdbcTemplate db;
    private final KafkaTemplate<String,String> kafka;

    public SettlementWorker(Ledger ledger, JdbcTemplate db, KafkaTemplate<String,String> kafka) {
        this.ledger = ledger;
        this.db = db;
        this.kafka = kafka;
    }

    @Bean NewTopic topic() { return new NewTopic("posted", 3, (short) 1); }

    @Scheduled(fixedDelay=1000)
    public void retry() { ledger.recover(); }

    // An acknowledgement followed by a crash can cause a second delivery.
    // The consumer's unique settlement ID absorbs it.
    @Scheduled(fixedDelay=250)
    @Transactional(rollbackFor=Exception.class)
    public void publish() throws Exception {
        var ids = db.queryForList("""
            select id from outbox where sent is null
            order by created limit 100 for update skip locked
            """, UUID.class);
        var sends = ids.stream().map(id -> kafka.send("posted", id.toString(), id.toString())).toList();
        for (var ack : sends) ack.get(12, TimeUnit.SECONDS);
        for (UUID id : ids) db.update("update outbox set sent=now() where id=?", id);
    }

    @KafkaListener(topics="posted")
    public void settle(String raw) {
        db.update("""
            insert into settlements(id,net)
            select t.id,case when t.original is null then 1 else -1 end *
                (t.cents - case when t.scenario='SHORT' then 1 else 0 end)
            from transfers t where t.id=? and t.state='POSTED' and t.scenario<>'MISSING'
            on conflict do nothing
            """, UUID.fromString(raw));
    }
}
