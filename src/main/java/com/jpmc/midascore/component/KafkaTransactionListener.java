package com.jpmc.midascore.component;

import com.jpmc.midascore.foundation.Transaction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

@Service
public class KafkaTransactionListener {

    private static final Logger log = LoggerFactory.getLogger(KafkaTransactionListener.class);

    private final DatabaseConduit db;                      // <-- inject conduit
    private final List<BigDecimal> firstFourAmounts = new ArrayList<>(4);
    private final AtomicInteger counter = new AtomicInteger(0);

    public KafkaTransactionListener(DatabaseConduit db) {  // <-- ctor injection
        this.db = db;
    }

    @KafkaListener(
            topics = "${general.kafka-topic}",
            groupId = "midas-core",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onMessage(Transaction tx) {
        // 1) Process in DB (validate + persist + update balances)
        db.process(tx);

        // 2) Keep Task 2 behavior: log first four amounts (unchanged)
        int idx = counter.incrementAndGet();
        log.info("Received transaction #{}: {}", idx, tx);

        if (tx != null && firstFourAmounts.size() < 4) {
            BigDecimal amt = extractAmount(tx);
            if (amt != null) {
                firstFourAmounts.add(amt);
            } else {
                log.warn("Could not extract amount from Transaction (no usable amount()/getAmount()).");
            }
        }

        if (firstFourAmounts.size() == 4) {
            log.info("=== FIRST FOUR AMOUNTS (in order) === {}", firstFourAmounts);
        }
    }

    /** Try getAmount() or amount(), then convert whatever we get to BigDecimal. */
    private BigDecimal extractAmount(Transaction tx) {
        Object raw = null;
        try {
            Method m = null;
            try { m = tx.getClass().getMethod("getAmount"); }
            catch (NoSuchMethodException ignored) {}

            if (m == null) {
                try { m = tx.getClass().getMethod("amount"); }
                catch (NoSuchMethodException ignored) {}
            }

            if (m != null) raw = m.invoke(tx);
        } catch (Exception e) {
            log.warn("Reflection error reading amount: {}", e.toString());
            return null;
        }
        return toBigDecimal(raw);
    }

    private BigDecimal toBigDecimal(Object v) {
        if (v == null) return null;
        if (v instanceof BigDecimal bd) return bd;
        if (v instanceof Integer i)   return BigDecimal.valueOf(i.longValue());
        if (v instanceof Long l)      return BigDecimal.valueOf(l);
        if (v instanceof Double d)    return BigDecimal.valueOf(d);
        if (v instanceof Float f)     return new BigDecimal(Float.toString(f));
        if (v instanceof String s && !s.isBlank()) {
            try { return new BigDecimal(s.trim()); } catch (NumberFormatException ignored) {}
        }
        log.warn("Unsupported amount type: {} ({})", v.getClass().getName(), v);
        return null;
    }
}
