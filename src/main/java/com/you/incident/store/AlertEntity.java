package com.you.incident.store;

import com.you.incident.model.Alert;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

@Entity
@Table(name = "alerts")
public class AlertEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private String service;
    private Instant windowStart;
    private Instant windowEnd;
    private long total;
    private long errors;
    private double errorRate;

    @Column(length = 1000)
    private String summary;

    @Column(length = 1000)
    private String likelyCause;

    @Column(length = 1000)
    private String suggestedAction;

    private Instant storedAt;

    protected AlertEntity() {
        // Required by JPA
    }

    public static AlertEntity from(Alert a) {
        AlertEntity e = new AlertEntity();
        e.service = a.service();
        e.windowStart = a.windowStart();
        e.windowEnd = a.windowEnd();
        e.total = a.total();
        e.errors = a.errors();
        e.errorRate = a.errorRate();
        e.summary = a.summary();
        e.likelyCause = a.likelyCause();
        e.suggestedAction = a.suggestedAction();
        e.storedAt = Instant.now();
        return e;
    }

    public Long getId() { return id; }
    public String getService() { return service; }
    public Instant getWindowStart() { return windowStart; }
    public Instant getWindowEnd() { return windowEnd; }
    public long getTotal() { return total; }
    public long getErrors() { return errors; }
    public double getErrorRate() { return errorRate; }
    public String getSummary() { return summary; }
    public String getLikelyCause() { return likelyCause; }
    public String getSuggestedAction() { return suggestedAction; }
    public Instant getStoredAt() { return storedAt; }
}