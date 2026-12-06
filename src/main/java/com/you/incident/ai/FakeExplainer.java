package com.you.incident.ai;

import com.you.incident.model.WindowMetrics;
import org.springframework.stereotype.Component;

@Component
public class FakeExplainer implements IncidentExplainer {

    @Override
    public Explanation explain(WindowMetrics m) {
        double pct = m.errorRate() * 100;

        String summary = String.format("%s failed %.0f%% of requests this minute (%d of %d).",
                m.service(), pct, m.errors(), m.total());

        String cause = switch (m.service()) {
            case "payments" -> "Timeouts calling the payment provider or its database.";
            case "orders" -> "A downstream dependency is failing, possibly inventory or payments.";
            default -> "Unknown. Check recent deploys and dependency health for " + m.service() + ".";
        };

        String action = pct >= 50
                ? "Page the on-call engineer and check the status of the payment provider."
                : "Watch the next window and check for recent deploys.";

        return new Explanation(summary, cause, action);
    }
}