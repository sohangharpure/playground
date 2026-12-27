package com.nsauto.kafkaleader.election;

import java.util.Map;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class LeaderStatusController {

    private final KafkaLeaderElector elector;
    private final LeaderElectionProperties properties;

    public LeaderStatusController(KafkaLeaderElector elector, LeaderElectionProperties properties) {
        this.elector = elector;
        this.properties = properties;
    }

    @GetMapping("/leader")
    public Map<String, Object> leader() {
        return Map.of("adapter", properties.adapter(), "instance", properties.instanceId(),
                "siteActive", properties.siteActive(), "leader", elector.isLeader());
    }
}
