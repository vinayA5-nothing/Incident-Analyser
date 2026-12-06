package com.you.incident.model;

import java.time.Instant;

public record Alert(String service, Instant windowStart, Instant windowEnd,
                    long total, long errors, double errorRate,
                    String summary, String likelyCause, String suggestedAction) {}