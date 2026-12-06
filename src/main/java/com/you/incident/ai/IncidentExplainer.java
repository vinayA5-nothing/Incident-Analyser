package com.you.incident.ai;

import com.you.incident.model.WindowMetrics;

public interface IncidentExplainer {
    Explanation explain(WindowMetrics metrics);
}