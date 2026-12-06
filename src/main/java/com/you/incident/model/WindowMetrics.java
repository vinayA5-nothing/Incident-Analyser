package com.you.incident.model;

import java.time.Instant;

public record WindowMetrics(String service, Instant windowStart, Instant windowEnd,
                            long total, long errors, double errorRate) {}