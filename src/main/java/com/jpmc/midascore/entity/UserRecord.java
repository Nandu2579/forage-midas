package com.jpmc.midascore.entity;

import jakarta.persistence.*;
import java.math.BigDecimal;

@Entity
@Table(name = "users")
public class UserRecord {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, unique = true)
    private String name;

    // Money belongs in BigDecimal. Precision/scale safe for cents.
    @Column(nullable = false, precision = 19, scale = 2)
    private BigDecimal balance = BigDecimal.ZERO;

    protected UserRecord() { }

    /** Primary ctor used by app code */
    public UserRecord(String name, BigDecimal balance) {
        this.name = name;
        this.balance = (balance == null) ? BigDecimal.ZERO : balance;
    }

    /** Convenience ctor to satisfy tests that pass a float */
    public UserRecord(String name, float balance) {
        this(name, BigDecimal.valueOf((double) balance));
    }

    // getters / setters

    public Long getId() { return id; }

    public String getName() { return name; }

    public BigDecimal getBalance() { return balance; }

    public void setBalance(BigDecimal balance) {
        this.balance = (balance == null) ? BigDecimal.ZERO : balance;
    }

    @Override
    public String toString() {
        return String.format("User[id=%d, name='%s', balance=%s]", id, name, balance);
    }
}
