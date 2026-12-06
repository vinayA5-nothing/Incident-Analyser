package com.you.incident.model;

import java.time.Instant;

public record LogEvent(String service, String level, String message, long latencyMs, Instant timestamp) {}