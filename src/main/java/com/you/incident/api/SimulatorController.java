package com.you.incident.api;

import com.you.incident.simulator.LogSimulator;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;


@ConditionalOnProperty(name = "simulator.enabled", havingValue = "true")
@RestController
public class SimulatorController {

    private final LogSimulator simulator;

    public SimulatorController(LogSimulator simulator) {
        this.simulator = simulator;
    }

    @PostMapping("/simulate/burst")
    public String burst(@RequestParam(defaultValue = "60000") long millis) {
        simulator.triggerBurst(millis);
        return "payments error burst for " + millis + " ms";
    }
}