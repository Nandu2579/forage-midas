package com.jpmc.midascore.component;

import com.jpmc.midascore.entity.TransactionRecord;
import com.jpmc.midascore.entity.UserRecord;
import com.jpmc.midascore.foundation.Transaction;
import com.jpmc.midascore.repository.TransactionRecordRepository;
import com.jpmc.midascore.repository.UserRepository;

import jakarta.transaction.Transactional;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Optional;

@Component
public class DatabaseConduit {

    private final UserRepository users;
    private final TransactionRecordRepository txs;

    public DatabaseConduit(UserRepository users, TransactionRecordRepository txs) {
        this.users = users;
        this.txs = txs;
    }

    /**
     * Validate and apply a transaction. If valid, persist a TransactionRecord and
     * update sender/recipient balances atomically.
     * Prints WALDORF's balance (rounded down) each time; the LAST print is the answer.
     */
    @Transactional
    public boolean process(Transaction t) {
        if (t == null) return false;

        // Lookup users (Transaction ids may be int; repository id is Long)
        Optional<UserRecord> sOpt = users.findById((long) t.getSenderId());
        Optional<UserRecord> rOpt = users.findById((long) t.getRecipientId());
        if (sOpt.isEmpty() || rOpt.isEmpty()) return false;

        // Validate amount (non-null, >= 0); incoming is Float in the foundation DTO
        Float raw = t.getAmount();
        if (raw == null) return false;

        BigDecimal amt = BigDecimal.valueOf(raw.doubleValue());
        if (amt.signum() < 0) return false;

        UserRecord sender = sOpt.get();
        UserRecord recipient = rOpt.get();

        // Sufficient funds?
        if (sender.getBalance().compareTo(amt) < 0) return false;

        // Apply balance changes
        sender.setBalance(sender.getBalance().subtract(amt));
        recipient.setBalance(recipient.getBalance().add(amt));

        // Persist the transaction record
        TransactionRecord rec = new TransactionRecord();
        rec.setSender(sender);
        rec.setRecipient(recipient);
        rec.setAmount(amt);
        txs.save(rec);

        // Persist updated users
        users.save(sender);
        users.save(recipient);

        // Ensure changes are in the DB before we read back Waldorf for the print
        users.flush();
        users.findByNameIgnoreCase("waldorf").ifPresent(u ->
            System.out.println("WALDORF_FINAL_BALANCE=" +
                u.getBalance().setScale(0, java.math.RoundingMode.FLOOR))
        );

        return true;
    }

    // still available if other parts of the app need it
    public void save(UserRecord userRecord) {
        users.save(userRecord);
    }
}
