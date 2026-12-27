package com.nsauto.kafkaleader.prices;

import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class LeaderStatusController {

    private final KafkaListenerEndpointRegistry registry;
    private final String instanceId;
    private final boolean siteActive;

    public LeaderStatusController(KafkaListenerEndpointRegistry registry,
            @Value("${adapter.instance-id}") String instanceId,
            @Value("${adapter.site-active}") boolean siteActive) {
        this.registry = registry;
        this.instanceId = instanceId;
        this.siteActive = siteActive;
    }

    @GetMapping("/leader")
    public Map<String, Object> leader() {
        var partitions = registry.getListenerContainer("price-adapter").getAssignedPartitions();
        return Map.of("adapter", "price-adapter", "instance", instanceId, "siteActive", siteActive,
                "leader", partitions != null && !partitions.isEmpty());
    }
}
